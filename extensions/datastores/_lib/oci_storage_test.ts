// Copyright (C) 2026 Elder Swamp Club, Inc.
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
//
// Modified by dodgy-cloud: ported from @swamp/gcs-datastore to OCI Object
// Storage.

// Contract cases the storage/1 conformance suite does not cover (swamp-club
// #3492): aborts mid-upload, request counts for has, malformed and
// failing responses, and input validation. All run against the in-process OCI
// emulator.
//
// sanitizeResources: false throughout: fetch()'s pooled connections outlive
// the test body.

import {
  assertEquals,
  assertRejects,
  assertStringIncludes,
} from "jsr:@std/assert@1.0.19";
import {
  LIST_THRESHOLD,
  MAX_CHUNK_BYTES,
  OciChunkStorage,
} from "./oci_storage.ts";
import { OciClient } from "./oci_client.ts";
import {
  type OciEmulatorState,
  startStallingRelay,
  startThrottlingRelay,
  within,
  withOciEmulator,
} from "./oci_emulator_test_util.ts";

const NS = "test-ns";
const never = () => new AbortController().signal;

/** A well-formed hash in the given shard, unique by `n`. */
function hashIn(shard: string, n: number): string {
  return shard + n.toString(16).padStart(62, "0");
}

/** `count` hashes spread evenly over all 256 shards. */
function sparseHashes(count: number): string[] {
  return Array.from(
    { length: count },
    (_, i) => hashIn((i % 256).toString(16).padStart(2, "0"), i),
  );
}

function chunkKey(sha256: string): string {
  return `_blobs/${NS}/sha256/${sha256.slice(0, 2)}/${sha256}`;
}

/** Stores chunks straight into the emulator, without a request. */
function seed(state: OciEmulatorState, hashes: readonly string[]): void {
  for (const sha256 of hashes) {
    state.objects.set(chunkKey(sha256), {
      body: new TextEncoder().encode(sha256),
      etag: 1,
      updated: new Date(),
    });
  }
}

function counts(state: OciEmulatorState) {
  const of = (kind: string) =>
    state.requests.filter((r) => r.kind === kind).length;
  return {
    head: of("metadata"),
    list: of("list"),
    upload: of("upload"),
    other: of("media") + of("delete") + of("bucket"),
  };
}

Deno.test({
  name: "capabilities: 16 MiB chunks, no touch",
  fn: async () => {
    await withOciEmulator({}, (oci) => {
      const storage = new OciChunkStorage(oci);
      assertEquals(storage.capabilities(), {
        maxChunkBytes: 16 * 1024 * 1024,
        touch: false,
      });
      assertEquals(MAX_CHUNK_BYTES, 16 * 1024 * 1024);
      assertEquals(LIST_THRESHOLD, 2);
      assertEquals("touch" in storage, false);
      return Promise.resolve();
    });
  },
  sanitizeResources: false,
});

Deno.test({
  name: "put: an abort mid-upload leaves no object and no multipart upload",
  sanitizeResources: false,
  fn: async () => {
    let recorded!: () => void;
    const answered = new Promise<void>((r) => recorded = r);
    await withOciEmulator({
      onRecorded: () => recorded(),
    }, async (_oci, state, endpoint) => {
      // The relay forwards only the start of the body, so the abort lands
      // mid-upload for certain: the emulator never receives the chunk whole,
      // however much of it the loopback had already buffered.
      const relay = startStallingRelay(endpoint);
      try {
        const storage = new OciChunkStorage(
          new OciClient({
            bucket: "test-bucket",
            namespace: "testns",
            endpoint: relay.endpoint,
          }, null),
        );
        const sha256 = hashIn("ab", 1);
        const controller = new AbortController();
        const put = storage.put(
          NS,
          sha256,
          new Uint8Array(MAX_CHUNK_BYTES),
          controller.signal,
        );
        await relay.stalled;
        controller.abort();
        await assertRejects(() => put);
        // The emulator answers once the relay closes the cut-short request.
        await within(
          answered,
          30_000,
          "the emulator never answered the cut-short upload",
        );
        assertEquals(state.objects.has(chunkKey(sha256)), false);
        // One PutObject was attempted, and nothing else: no multipart
        // upload was opened.
        assertEquals(
          state.requests.map((r) => `${r.kind} ${r.status}`),
          ["upload 499"],
        );
      } finally {
        await relay.close();
      }
    });
  },
});

Deno.test({
  name:
    "has: 10 sparse hashes cost 10 HEADs, plus one listing to confirm the bucket for the misses",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const hashes = sparseHashes(10);
      seed(state, hashes.slice(0, 5));
      state.requests.length = 0;
      const found = await new OciChunkStorage(oci).has(NS, hashes, never());
      assertEquals(found, new Set(hashes.slice(0, 5)));
      // Five misses also cost the one listing that confirms the bucket.
      assertEquals(counts(state), {
        head: 10,
        list: 1,
        upload: 0,
        other: 0,
      });
    });
  },
});

Deno.test({
  name: "has: 256 hashes, one per shard, cost 256 HEADs",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const hashes = sparseHashes(256);
      seed(state, hashes);
      state.requests.length = 0;
      const found = await new OciChunkStorage(oci).has(NS, hashes, never());
      assertEquals(found.size, 256);
      assertEquals(counts(state), {
        head: 256,
        list: 0,
        upload: 0,
        other: 0,
      });
    });
  },
});

Deno.test({
  name: "has: 1,000 hashes in 2 shards cost 2 listings and no HEAD",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const hashes = [
        ...Array.from({ length: 500 }, (_, i) => hashIn("0a", i)),
        ...Array.from({ length: 500 }, (_, i) => hashIn("0b", i)),
      ];
      seed(state, hashes.filter((_, i) => i % 2 === 0));
      state.requests.length = 0;
      const found = await new OciChunkStorage(oci).has(NS, hashes, never());
      assertEquals(found, new Set(hashes.filter((_, i) => i % 2 === 0)));
      assertEquals(counts(state), {
        head: 0,
        list: 2,
        upload: 0,
        other: 0,
      });
    });
  },
});

Deno.test({
  name: "has: a shard is listed from 2 hashes in it, HEADed at 1",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const storage = new OciChunkStorage(oci);
      const two = Array.from({ length: 2 }, (_, i) => hashIn("cd", i));
      seed(state, two);

      state.requests.length = 0;
      await storage.has(NS, two.slice(0, 1), never());
      assertEquals(counts(state).head, 1);
      assertEquals(counts(state).list, 0);

      state.requests.length = 0;
      await storage.has(NS, two, never());
      assertEquals(counts(state).head, 0);
      assertEquals(counts(state).list, 1);
    });
  },
});

Deno.test({
  name: "has: a listed shard is read page by page",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({ maxResults: 5 }, async (oci, state) => {
      const hashes = Array.from({ length: 13 }, (_, i) => hashIn("ef", i));
      seed(state, hashes);
      state.requests.length = 0;
      const found = await new OciChunkStorage(oci).has(NS, hashes, never());
      assertEquals(found.size, 13);
      assertEquals(counts(state).list, 3);
    });
  },
});

Deno.test({
  name: "get: a 404 with a non-JSON body is null once the bucket is confirmed",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({
      respondTo: (method, name) =>
        method === "GET" && name.startsWith("_blobs/")
          ? new Response("not found", {
            status: 404,
            headers: { "content-type": "text/plain" },
          })
          : undefined,
    }, async (oci) => {
      assertEquals(
        await new OciChunkStorage(oci).get(NS, hashIn("01", 1), never()),
        null,
      );
    });
  },
});

Deno.test({
  name: "get and has reject, not report missing, without a bucket",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({ missingBucket: true }, async (oci) => {
      const storage = new OciChunkStorage(oci);
      const sha256 = hashIn("02", 1);
      await assertRejects(() => storage.get(NS, sha256, never()));
      await assertRejects(() => storage.has(NS, [sha256], never()));
    });
  },
});

Deno.test({
  name: "get and has reject on a 403 with an HTML body",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({
      respondTo: () =>
        new Response("<html><body>Forbidden</body></html>", {
          status: 403,
          headers: { "content-type": "text/html" },
        }),
    }, async (oci) => {
      const storage = new OciChunkStorage(oci);
      const sha256 = hashIn("03", 1);
      const error = await assertRejects(() => storage.get(NS, sha256, never()));
      assertStringIncludes((error as Error).message, "HTTP 403");
      await assertRejects(() => storage.has(NS, [sha256], never()));
    });
  },
});

Deno.test({
  name: "has rejects on a 500, after retrying",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({
      respondTo: (method) =>
        method === "HEAD" ? new Response(null, { status: 500 }) : undefined,
    }, async (oci) => {
      await assertRejects(() =>
        new OciChunkStorage(oci).has(NS, [hashIn("04", 1)], never())
      );
    });
  },
});

Deno.test({
  name: "every method rejects a bad namespace or hash without a request",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const storage = new OciChunkStorage(oci);
      const good = hashIn("af", 0xabcdef);
      for (const ns of ["", ".", "..", "a/b", "a\\b"]) {
        await assertRejects(() => storage.get(ns, good, never()));
        await assertRejects(() => storage.has(ns, [good], never()));
      }
      for (
        const sha256 of [good.toUpperCase(), good.slice(1), "x".repeat(64)]
      ) {
        await assertRejects(() => storage.get(NS, sha256, never()));
        await assertRejects(() =>
          storage.put(NS, sha256, new Uint8Array(), never())
        );
        await assertRejects(() => storage.delete(NS, sha256, never()));
      }
      assertEquals(state.requests.length, 0);
    });
  },
});

Deno.test({
  name: "list skips keys that are not a chunk in its own shard",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (oci, state) => {
      const good = hashIn("06", 1);
      seed(state, [good]);
      const body = {
        body: new Uint8Array(),
        etag: 1,
        updated: new Date(),
      };
      state.objects.set(`_blobs/${NS}/sha256/07/${good}`, body);
      state.objects.set(`_blobs/${NS}/sha256/06/not-a-hash`, body);
      state.objects.set(`_blobs/${NS}/sha256/stray`, body);
      const listed = await Array.fromAsync(
        new OciChunkStorage(oci).list(NS, never()),
      );
      assertEquals(listed.map((c) => c.sha256), [good]);
    });
  },
});

/** A full-size chunk whose bytes differ along its length. */
function patternedChunk(): Uint8Array {
  const bytes = new Uint8Array(MAX_CHUNK_BYTES);
  for (let i = 0; i < bytes.length; i++) bytes[i] = (i * 31 + 7) & 0xff;
  return bytes;
}

// Over a link of 8 MiB/s a 16 MiB chunk takes about 2 s: twice the 1 s flat
// timeout set here, and far inside the scaled 1 s + 64 s (swamp-club#4557).
const SLOW_LINK_BYTES_PER_SEC = 8 * 1024 * 1024;
const FLAT_TIMEOUT_MS = 1000;

Deno.test({
  name: "put: a 16 MiB chunk over a link slower than the flat timeout lands " +
    "in one attempt",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (_oci, state, endpoint) => {
      const relay = startThrottlingRelay(endpoint, SLOW_LINK_BYTES_PER_SEC);
      try {
        const storage = new OciChunkStorage(
          new OciClient({
            bucket: "test-bucket",
            namespace: "testns",
            endpoint: relay.endpoint,
            defaultRequestTimeoutMs: FLAT_TIMEOUT_MS,
          }, null),
        );
        const sha256 = hashIn("cd", 1);
        const bytes = patternedChunk();
        await storage.put(NS, sha256, bytes, never());
        assertEquals(state.objects.get(chunkKey(sha256))?.body, bytes);
        assertEquals(counts(state).upload, 1);
      } finally {
        await relay.close();
      }
    });
  },
});

Deno.test({
  name: "putObject: without timeoutScalesWithBody the same upload keeps the " +
    "flat timeout",
  sanitizeResources: false,
  fn: async () => {
    await withOciEmulator({}, async (_oci, _state, endpoint) => {
      const relay = startThrottlingRelay(endpoint, SLOW_LINK_BYTES_PER_SEC);
      try {
        const oci = new OciClient({
          bucket: "test-bucket",
          namespace: "testns",
          endpoint: relay.endpoint,
          defaultRequestTimeoutMs: FLAT_TIMEOUT_MS,
        }, null);
        const err = await assertRejects(() =>
          oci.putObject(chunkKey(hashIn("cd", 2)), patternedChunk(), never())
        );
        assertStringIncludes(
          (err as Error).message,
          `timed out after ${FLAT_TIMEOUT_MS}ms`,
        );
      } finally {
        await relay.close();
      }
    });
  },
});
