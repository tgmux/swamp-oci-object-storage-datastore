// Copyright (C) 2026 dodgy-cloud
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

// sanitizeResources: false throughout: fetch()'s pooled connections outlive
// the test body.

import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertStringIncludes,
} from "jsr:@std/assert@1.0.19";
import { createHash, generateKeyPairSync } from "node:crypto";
import {
  classifyOciCredentialError,
  clearNamespaceCache,
  NotFoundError,
  OciClient,
  OciOperationError,
  PreconditionFailedError,
} from "./oci_client.ts";
import type { OciCredentialSource } from "./oci_auth.ts";
import {
  createOciEmulatorHandler,
  EMULATOR_BUCKET,
  EMULATOR_NAMESPACE,
  emulatorEtag,
  type OciEmulatorOptions,
  type OciEmulatorState,
  withOciEmulator,
} from "./oci_emulator_test_util.ts";
import { createTestApiKey } from "./oci_signing_test_util.ts";

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array) => new TextDecoder().decode(b);

/** Serves `handler`, runs `fn` with the base URL, then shuts down. */
async function withServer(
  handler: (req: Request) => Response | Promise<Response>,
  fn: (base: string) => Promise<void>,
): Promise<void> {
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen() {} },
    handler,
  );
  try {
    await fn(`http://127.0.0.1:${(server.addr as Deno.NetAddr).port}`);
  } finally {
    await server.shutdown();
  }
}

/** A signed client on an emulator that checks every signature. */
async function withSignedClient(
  options: OciEmulatorOptions,
  fn: (oci: OciClient, state: OciEmulatorState) => Promise<void>,
  clientExtra: Record<string, unknown> = {},
): Promise<void> {
  const key = await createTestApiKey();
  const { handler, state } = createOciEmulatorHandler({
    ...options,
    publicKeyFor: key.publicKeyFor,
  });
  try {
    await withServer(handler, async (endpoint) => {
      const oci = new OciClient({
        bucket: EMULATOR_BUCKET,
        endpoint,
        auth: "api_key",
        configFile: key.configFile,
        ...clientExtra,
      });
      await fn(oci, state);
    });
  } finally {
    await key.cleanup();
  }
}

Deno.test({
  name: "signed requests: the namespace is read once from GET /n/",
  sanitizeResources: false,
  fn: async () => {
    await withSignedClient({}, async (oci, state) => {
      await oci.putObject("a", enc("1"));
      await oci.putObject("b", enc("2"));
      assertEquals(await oci.namespace(), EMULATOR_NAMESPACE);
      assertEquals(
        state.requests.filter((r) => r.kind === "namespace").length,
        1,
      );
      assert(state.requests.every((r) => r.keyId !== undefined));
    });
  },
});

Deno.test({
  name: "object round trip: put, head, get, delete with ETags and metadata",
  sanitizeResources: false,
  fn: async () => {
    await withSignedClient({}, async (oci, state) => {
      const put = await oci.putObjectConditional(
        "dir/with space/ü.json",
        enc("hello"),
        undefined,
        { metadata: { sha256: "abc" } },
      );
      assert(put);
      const stored = state.objects.get("pre/dir/with space/ü.json")!;
      assertEquals(put.etag, emulatorEtag(stored));

      const head = await oci.getMetadata("dir/with space/ü.json");
      assertEquals(head.exists, true);
      assertEquals(head.size, 5);
      assertEquals(head.etag, put.etag);
      assertEquals(head.metadata?.sha256, "abc");
      assertEquals(
        head.md5Hash,
        createHash("md5").update(enc("hello")).digest("base64"),
      );
      assert(head.updated instanceof Date);

      const got = await oci.getObject("dir/with space/ü.json");
      assertEquals(dec(got.data), "hello");
      assertEquals(got.etag, put.etag);

      await oci.deleteObject("dir/with space/ü.json");
      assertEquals(
        (await oci.getMetadata("dir/with space/ü.json")).exists,
        false,
      );
      // Deleting what is gone is fine.
      await oci.deleteObject("dir/with space/ü.json");
    }, { prefix: "pre" });
  },
});

Deno.test({
  name: "preconditions: if-none-match and if-match map to null, delete throws",
  sanitizeResources: false,
  fn: async () => {
    await withSignedClient({}, async (oci) => {
      const first = await oci.putObjectConditional("k", enc("a"));
      assert(first);
      assertEquals(await oci.putObjectConditional("k", enc("b")), null);
      const swapped = await oci.putObjectCas("k", enc("c"), first.etag);
      assert(swapped);
      assertEquals(await oci.putObjectCas("k", enc("d"), first.etag), null);
      assertEquals(await oci.putObjectCas("gone", enc("d"), first.etag), null);
      await assertRejects(
        () => oci.deleteObject("k", { ifMatch: first.etag }),
        PreconditionFailedError,
      );
      await oci.deleteObject("k", { ifMatch: swapped.etag });
      assertEquals((await oci.getMetadata("k")).exists, false);
    });
  },
});

Deno.test({
  name: "404 codes: ObjectNotFound is NotFoundError, others keep their code",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci) => {
      await assertRejects(() => oci.getObject("missing"), NotFoundError);
    });
    await withOciEmulator({ missingBucket: true }, async (oci) => {
      const err = await assertRejects(() => oci.getObject("x"));
      assertInstanceOf(err, OciOperationError);
      assertEquals(err.httpStatusCode, 404);
      assertEquals(err.code, "BucketNotFound");
      assertStringIncludes(err.message, "NotAuthorizedOrNotFound");
      const bucket = await assertRejects(() => oci.bucketExists());
      assertStringIncludes((bucket as Error).message, "was not found");
      // A delete must not read a missing bucket as an object already gone.
      await assertRejects(() => oci.deleteObject("x"), OciOperationError);
    });
  },
});

Deno.test({
  name:
    "409 ConcurrentObjectUpdate: an unconditional write retries, a conditional one is refused",
  sanitizeResources: false,
  fn: async () => {
    let conflicts = 2;
    await withOciEmulator({
      respondTo: (method) => {
        if (method !== "PUT" || conflicts === 0) return undefined;
        conflicts--;
        return new Response(
          JSON.stringify({ code: "ConcurrentObjectUpdate" }),
          { status: 409, headers: { "content-type": "application/json" } },
        );
      },
    }, async (oci, state) => {
      await oci.putObject("k", enc("v"));
      assertEquals(
        state.requests.filter((r) => r.kind === "upload").map((r) => r.status),
        [409, 409, 200],
      );
      conflicts = 1;
      state.requests.length = 0;
      assertEquals(await oci.putObjectConditional("j", enc("v")), null);
      assertEquals(state.requests.length, 1);
    });
  },
});

Deno.test({
  name: "401 refreshes the credential once, then fails with its hint",
  sanitizeResources: false,
  fn: async () => {
    let invalidated = 0;
    const credentials = new (class implements OciCredentialSource {
      readonly authType = "security_token" as const;
      identity() {
        return createTestApiKey().then((k) => {
          void k.cleanup();
          return { keyId: `ST$token-${invalidated}`, privateKey: k.privateKey };
        });
      }
      location() {
        return Promise.resolve({ region: "eu-frankfurt-1" });
      }
      invalidate() {
        invalidated++;
      }
      rejectedHint() {
        return "HINT: run oci session refresh";
      }
    })();
    let calls = 0;
    await withServer(() => {
      calls++;
      return new Response(JSON.stringify({ code: "NotAuthenticated" }), {
        status: 401,
        headers: { "content-type": "application/json" },
      });
    }, async (endpoint) => {
      const oci = new OciClient({
        bucket: "b",
        endpoint,
        namespace: "ns",
      }, credentials);
      const err = await assertRejects(() => oci.getObject("k"));
      assertInstanceOf(err, OciOperationError);
      assertStringIncludes(err.message, "HINT: run oci session refresh");
      assertEquals(calls, 2);
      assertEquals(invalidated, 1);
    });
  },
});

Deno.test({
  name: "listing pages through nextStartWith; prefixes list directories",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({ maxResults: 3 }, async (oci, state) => {
      for (const k of ["a/1", "a/2", "a/3", "a/4", "b/1", "c/x/1", "c/y/1"]) {
        state.objects.set(k, { body: enc(k), etag: 1, updated: new Date() });
      }
      const all = await oci.listAllObjects();
      assertEquals(all.map((e) => e.key), [
        "a/1",
        "a/2",
        "a/3",
        "a/4",
        "b/1",
        "c/x/1",
        "c/y/1",
      ]);
      assertEquals(all[0].size, 3);
      assertEquals(all[0].etag, "etag-1");
      const page = await oci.listObjects("a/");
      assertEquals(page.truncated, true);
      assertEquals(page.pageToken, "a/4");
      assertEquals(await oci.listCommonPrefixes("c/"), ["c/x/", "c/y/"]);
    });
  },
});

Deno.test({
  name: "listing strips the prefix and drops multipart MD5s",
  sanitizeResources: false,
  fn: async () => {
    await withServer((req) => {
      const url = new URL(req.url);
      assertEquals(url.searchParams.get("prefix"), "root/");
      return Response.json({
        objects: [
          { name: "root/one", size: 1, etag: "e1", md5: "q83vEjRWeJA=" },
          { name: "root/big", size: 9, etag: "e2", md5: "abc-12" },
        ],
      });
    }, async (endpoint) => {
      const oci = new OciClient({
        bucket: "b",
        prefix: "root",
        endpoint,
        namespace: "ns",
      }, null);
      const { entries } = await oci.listObjects();
      assertEquals(entries.map((e) => e.key), ["one", "big"]);
      assertEquals(entries[0].md5Hash, "q83vEjRWeJA=");
      assertEquals(entries[1].md5Hash, undefined);
    });
  },
});

Deno.test({
  name:
    "copyObject without a known region copies through the client, keeping metadata",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      await oci.putObjectConditional("src", enc("payload"), undefined, {
        metadata: { sha256: "abc" },
      });
      await oci.copyObject("src", "dst");
      assertEquals(dec(state.objects.get("dst")!.body), "payload");
      assertEquals(state.objects.get("dst")!.metadata, { sha256: "abc" });
      assert(!state.requests.some((r) => r.kind === "copy"));
      await assertRejects(() => oci.copyObject("absent", "x"), NotFoundError);
    });
  },
});

Deno.test({
  name:
    "copyObject with a region copies server side and waits for the work request",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({ copyPolls: 2 }, async (_oci, state, endpoint) => {
      const oci = new OciClient({
        bucket: EMULATOR_BUCKET,
        namespace: EMULATOR_NAMESPACE,
        endpoint,
        region: "eu-frankfurt-1",
        prefix: "pre",
      }, null);
      await oci.putObjectConditional("src", enc("payload"), undefined, {
        metadata: { sha256: "abc" },
      });
      await oci.copyObject("src", "dst");
      assertEquals(dec(state.objects.get("pre/dst")!.body), "payload");
      assertEquals(state.objects.get("pre/dst")!.metadata, { sha256: "abc" });
      assertEquals(state.requests.filter((r) => r.kind === "copy").length, 1);
      assertEquals(
        state.requests.filter((r) => r.kind === "workRequest").length,
        3,
      );
      // No bytes went through the client.
      assert(!state.requests.some((r) => r.kind === "media"));

      state.options.copyFails = "disk on fire";
      const err = await assertRejects(
        () => oci.copyObject("src", "dst2"),
        OciOperationError,
      );
      assertStringIncludes(err.message, "FAILED");
      assertStringIncludes(err.message, "disk on fire");
    });
  },
});

Deno.test({
  name:
    "one caller's abort does not fail another client waiting on the same namespace lookup",
  sanitizeResources: false,
  fn: async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => release = r);
    const { handler } = createOciEmulatorHandler();
    await withServer(async (req) => {
      if (new URL(req.url).pathname === "/n/") await gate;
      return handler(req);
    }, async (base) => {
      clearNamespaceCache();
      const config = { bucket: EMULATOR_BUCKET, endpoint: base };
      const a = new OciClient(config, null);
      const b = new OciClient(config, null);
      const controller = new AbortController();
      const first = a.namespace(controller.signal);
      const second = b.namespace();
      controller.abort(new DOMException("cancelled", "AbortError"));
      await assertRejects(() => first);
      release();
      assertEquals(await second, EMULATOR_NAMESPACE);
      clearNamespaceCache();
    });
    release();
  },
});

Deno.test({
  name:
    "a 409 other than ConcurrentObjectUpdate on a conditional write is an error, not a refusal",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      state.options.respondTo = (method) =>
        method === "PUT"
          ? Response.json({ code: "RetentionRuleViolation" }, { status: 409 })
          : undefined;
      const err = await assertRejects(
        () => oci.putObjectConditional("k", enc("v")),
        OciOperationError,
      );
      assertEquals(err.code, "RetentionRuleViolation");
      state.options.respondTo = (method) =>
        method === "PUT"
          ? Response.json({ code: "ConcurrentObjectUpdate" }, { status: 409 })
          : undefined;
      assertEquals(await oci.putObjectConditional("k", enc("v")), null);
    });
  },
});

Deno.test({
  name: "object names the URL parser would rewrite are refused",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state, endpoint) => {
      for (const name of ["", ".", ".."]) {
        await assertRejects(() => oci.getObject(name), OciOperationError);
        await assertRejects(() => oci.deleteObject(name), OciOperationError);
      }
      assertEquals(state.requests.length, 0);
      // Under a prefix the encoded "/" keeps ".." an ordinary object name.
      const prefixed = new OciClient({
        bucket: EMULATOR_BUCKET,
        namespace: EMULATOR_NAMESPACE,
        endpoint,
        prefix: "pre",
      }, null);
      await prefixed.putObject("..", enc("dots"));
      assertEquals(dec(state.objects.get("pre/..")!.body), "dots");
    });
  },
});

Deno.test({
  name: "a listing that repeats its page token stops with an error",
  sanitizeResources: false,
  fn: async () => {
    await withServer(
      () => Response.json({ objects: [{ name: "a" }], nextStartWith: "a" }),
      async (base) => {
        const oci = new OciClient({
          bucket: "b",
          namespace: "ns",
          endpoint: base,
        }, null);
        await assertRejects(
          () => oci.listAllObjects(),
          OciOperationError,
          "repeated the page token",
        );
      },
    );
  },
});

Deno.test({
  name:
    "regions outside oc1 get their realm's domain; short region codes are refused",
  sanitizeResources: false,
  fn: async () => {
    const urls: string[] = [];
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((input: string | URL | Request) => {
      urls.push(String(input instanceof Request ? input.url : input));
      return Promise.reject(new TypeError("offline"));
    }) as typeof fetch;
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const source = (region: string): OciCredentialSource => ({
      authType: "api_key",
      identity: () => Promise.resolve({ keyId: "t/u/f", privateKey }),
      location: () => Promise.resolve({ region }),
      invalidate: () => {},
      rejectedHint: () => "",
    });
    try {
      const gov = new OciClient(
        { bucket: "b", namespace: "ns" },
        source("us-gov-ashburn-1"),
      );
      const err = await assertRejects(() => gov.getObject("k"));
      assertEquals(
        urls.at(-1),
        "https://objectstorage.us-gov-ashburn-1.oraclegovcloud.com/n/ns/b/b/o/k",
      );
      assertStringIncludes((err as Error).message, "set endpoint");
      const short = new OciClient(
        { bucket: "b", namespace: "ns" },
        source("iad"),
      );
      await assertRejects(
        () => short.getObject("k"),
        OciOperationError,
        "not an OCI region identifier",
      );
    } finally {
      globalThis.fetch = originalFetch;
    }
  },
});

Deno.test({
  name: "the endpoint comes from the region; a missing region is explained",
  sanitizeResources: false,
  fn: async () => {
    const urls: string[] = [];
    const credentials: OciCredentialSource = {
      authType: "instance_principal",
      identity: () => Promise.reject(new Error("unused")),
      location: () =>
        Promise.resolve({ region: "us-langley-1", realmDomain: "example.gov" }),
      invalidate: () => {},
      rejectedHint: () => "",
    };
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((input: string | URL | Request) => {
      urls.push(String(input instanceof Request ? input.url : input));
      return Promise.reject(new TypeError("offline"));
    }) as typeof fetch;
    try {
      const signed = new OciClient({ bucket: "b", namespace: "ns" }, {
        ...credentials,
        identity: () =>
          createTestApiKey().then((k) => {
            void k.cleanup();
            return { keyId: "k", privateKey: k.privateKey };
          }),
      });
      await assertRejects(() => signed.getObject("k"));
      assertEquals(
        urls.at(-1),
        "https://objectstorage.us-langley-1.example.gov/n/ns/b/b/o/k",
      );

      const noRegion = new OciClient({ bucket: "b", namespace: "ns" }, {
        ...credentials,
        location: () => Promise.resolve({}),
      });
      const err = await assertRejects(() => noRegion.getObject("k"));
      assertStringIncludes((err as Error).message, "No OCI region");
    } finally {
      globalThis.fetch = originalFetch;
    }
  },
});

Deno.test("classifyOciCredentialError", () => {
  assertEquals(
    classifyOciCredentialError("CredentialsProviderError", 401),
    "session-expired",
  );
  assertEquals(
    classifyOciCredentialError(undefined, 401),
    "credentials-rejected",
  );
  assertEquals(classifyOciCredentialError(undefined, 404), "other");
});

Deno.test({
  name:
    "errors carry the opc-request-id and OCI code; status for swamp's retry",
  sanitizeResources: false,
  fn: async () => {
    await withServer(
      () =>
        new Response(JSON.stringify({ code: "TooManyRequests" }), {
          status: 429,
          headers: {
            "content-type": "application/json",
            "opc-request-id": "req-123",
          },
        }),
      async (endpoint) => {
        const oci = new OciClient(
          { bucket: "b", endpoint, namespace: "ns" },
          null,
        );
        const err = await assertRejects(() => oci.getObject("k"));
        assertInstanceOf(err, OciOperationError);
        assertEquals(err.code, "TooManyRequests");
        assertEquals(err.requestId, "req-123");
        assertEquals(err.status, 429);
        assertStringIncludes(err.message, "opc-request-id=req-123");
      },
    );
  },
});
