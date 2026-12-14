// Copyright (C) 2026 Elder Swamp Club, Inc.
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
//
// Modified by dodgy-cloud: provider tests for OCI Object Storage.

// Every emulator-backed test here signs its requests with a throwaway API
// key through the provider's own credential path, and the emulator checks
// each signature: an unsigned or mis-signed request is answered 401.
//
// sanitizeResources: false throughout the emulator-backed tests: fetch()'s
// pooled connections outlive the test body.

import { join } from "jsr:@std/path@1";
import {
  assert,
  assertEquals,
  assertRejects,
  assertStringIncludes,
  assertThrows,
} from "jsr:@std/assert@1.0.19";
import {
  assertDatastoreExportConformance,
  assertLockConformance,
  assertStorageConformance,
  assertSyncServiceRoundTripConformance,
  assertV3HostingConformance,
  assertVerifierConformance,
  assertWritableDatastoreControlPlaneStoreConformance,
  type DatastoreProvider as ConformanceProvider,
  type DatastoreStorage as ConformanceDatastoreStorage,
  type DatastoreSyncService as ConformanceDatastoreSyncService,
  type DistributedLock as ConformanceLock,
  type WritableDatastoreControlPlaneStore as ConformanceWritableStore,
} from "@swamp-club/swamp-testing";
import type { DatastoreHealthResult } from "./_lib/interfaces.ts";
import { OciClient, type OciClientConfig } from "./_lib/oci_client.ts";
import {
  createOciEmulatorHandler,
  EMULATOR_BUCKET,
  EMULATOR_NAMESPACE,
  type OciEmulatorOptions,
  type OciEmulatorState,
  withOciEmulator,
} from "./_lib/oci_emulator_test_util.ts";
import {
  createTestApiKey,
  type TestApiKey,
} from "./_lib/oci_signing_test_util.ts";
import { datastore } from "./oci.ts";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

type Provider = ReturnType<typeof datastore.createProvider>;

/** A provider on the emulator at `endpoint`, signing with `key`. */
function signedProvider(
  key: TestApiKey,
  endpoint: string,
  extra: Record<string, unknown> = {},
): Provider {
  return datastore.createProvider({
    bucket: EMULATOR_BUCKET,
    endpoint,
    namespaceName: EMULATOR_NAMESPACE,
    auth: "api_key",
    configFile: key.configFile,
    ...extra,
  });
}

/** Runs `fn` against a fresh emulator that accepts only a fresh test key. */
async function withSignedEmulator(
  options: OciEmulatorOptions,
  fn: (
    key: TestApiKey,
    state: OciEmulatorState,
    endpoint: string,
  ) => Promise<void>,
): Promise<void> {
  const key = await createTestApiKey();
  try {
    await withOciEmulator(
      { ...options, publicKeyFor: key.publicKeyFor },
      async (_oci, state, endpoint) => {
        await fn(key, state, endpoint);
      },
    );
  } finally {
    await key.cleanup();
  }
}

/** An empty legacy (v1) index: what marks a namespace upgraded from solo. */
function legacyIndex(): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({
    version: 1,
    lastPulled: new Date().toISOString(),
    entries: {},
  }));
}

function chunkObjectKey(namespace: string, sha256: string): string {
  return `_blobs/${namespace}/sha256/${sha256.slice(0, 2)}/${sha256}`;
}

function backdate(state: OciEmulatorState) {
  return (namespace: string, sha256: string, date: Date) => {
    const object = state.objects.get(chunkObjectKey(namespace, sha256));
    if (!object) {
      return Promise.reject(new Error(`no chunk ${namespace}/${sha256}`));
    }
    object.updated = date;
    return Promise.resolve();
  };
}

function markUpgraded(state: OciEmulatorState) {
  return (namespace: string) => {
    state.objects.set(`${namespace}/.datastore-index.json`, {
      body: legacyIndex(),
      etag: 1,
      updated: new Date(),
    });
    return Promise.resolve();
  };
}

function openSyncFixtures(provider: Provider) {
  const caches: string[] = [];
  const open = async () => {
    const cacheDir = await Deno.makeTempDir({ prefix: "oci-conformance-" });
    caches.push(cacheDir);
    return {
      service: provider.createSyncService!(
        cacheDir,
        cacheDir,
      ) as unknown as ConformanceDatastoreSyncService,
      cacheDir,
    };
  };
  const cleanup = async () => {
    for (const dir of caches) {
      await Deno.remove(dir, { recursive: true }).catch(() => {});
    }
  };
  return { open, cleanup };
}

// ---------------------------------------------------------------------------
// Export, config and provider shape
// ---------------------------------------------------------------------------

Deno.test("datastore export conforms to DatastoreProvider contract", () => {
  assertDatastoreExportConformance(datastore, {
    validConfigs: [
      { bucket: "my-test-bucket" },
      { bucket: "Swamp_State.v2", prefix: "team/swamp" },
      {
        bucket: "b",
        namespaceName: "axaxnpcrorw5",
        region: "eu-frankfurt-1",
        auth: "instance_principal",
      },
      {
        bucket: "b",
        endpoint: "https://objectstorage.us-langley-1.oraclegovcloud.com",
        auth: "security_token",
        profile: "SESSION",
        configFile: "~/.oci/config",
        requestTimeoutMs: 60_000,
      },
      {
        bucket: "b",
        endpoint: "http://127.0.0.1:9000",
        region: "us-gov-ashburn-1",
      },
    ],
    invalidConfigs: [
      {},
      { bucket: "has space" },
      { bucket: "x".repeat(257) },
      { bucket: "b", prefix: "/leading" },
      { bucket: "b", prefix: "trailing/" },
      { bucket: "b", prefix: "a//b" },
      { bucket: "b", prefix: "" },
      { bucket: "b", auth: "password" },
      { bucket: "b", endpoint: "not-a-url" },
      { bucket: "b", namespaceName: "Upper" },
      { bucket: ".." },
      { bucket: "b", region: "iad" },
      { bucket: "b", endpoint: "http://objectstorage.example.com" },
      { bucket: "b", endpoint: "https://objectstorage.example.com/?x=1" },
      { bucket: "b", endpoint: "https://user:pw@objectstorage.example.com" },
    ],
  });
});

Deno.test("createProvider throws on invalid config", () => {
  assertThrows(() => datastore.createProvider({}));
  assertThrows(() => datastore.createProvider({ bucket: "b", prefix: "../x" }));
});

Deno.test("provider.resolveDatastorePath returns .swamp under repoDir", () => {
  const provider = datastore.createProvider({ bucket: "my-test-bucket" });
  assertEquals(
    provider.resolveDatastorePath("/home/user/my-repo"),
    join("/home/user/my-repo", ".swamp"),
  );
});

Deno.test("provider defines resolveCachePath and returns undefined", () => {
  const provider = datastore.createProvider({ bucket: "my-test-bucket" });
  assertEquals(typeof provider.resolveCachePath, "function");
  assertEquals(provider.resolveCachePath!("/home/user/my-repo"), undefined);
});

Deno.test(
  "provider hosts v3 bridged: lease flag, control plane and storage, no replica target",
  () => {
    const provider = datastore.createProvider({ bucket: "my-test-bucket" });
    assertEquals(provider.datastoreWideLease, true);
    assertEquals(typeof provider.datastoreControlPlaneStore, "function");
    assertEquals(typeof provider.listNamespaces, "function");
    assertEquals(typeof provider.registerNamespace, "function");
    const storage = provider.storage!();
    assertEquals(storage.contract, "storage/1");
    assertEquals(storage.capabilities(), {
      maxChunkBytes: 16 * 1024 * 1024,
      touch: false,
    });
    // Swamp refuses a provider with only one of these; this one has neither.
    assertEquals("replicaTarget" in provider, false);
    assertEquals("replicaPaths" in provider, false);
  },
);

// ---------------------------------------------------------------------------
// Verifier
// ---------------------------------------------------------------------------

Deno.test({
  name: "oci verifier: healthy with signed requests on an accessible bucket",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const verifier = signedProvider(key, endpoint, {
        prefix: "verifier-ok",
      }).createVerifier();
      await assertVerifierConformance(verifier);
      const result = await verifier.verify();
      assertEquals(result.healthy, true, result.message);
      assertEquals(
        result.datastoreType,
        "@dodgy-cloud/oci-object-storage-datastore",
      );
      assertEquals(result.details?.conditionalWrites, "supported");
      assert(state.requests.length > 0);
      for (const request of state.requests) {
        assertEquals(request.keyId, key.keyId);
      }
      // The probe object is cleaned up.
      assertEquals(
        [...state.objects.keys()].filter((k) => k.includes("probe")),
        [],
      );
    });
  },
});

Deno.test({
  name: "oci verifier: a missing bucket is unhealthy and says why",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator(
      { missingBucket: true },
      async (key, _state, endpoint) => {
        const result = await signedProvider(key, endpoint, {
          prefix: "verifier-missing",
        }).createVerifier().verify();
        assertEquals(result.healthy, false);
        assertStringIncludes(result.message, "test-bucket");
        assertStringIncludes(result.message, "NotAuthorizedOrNotFound");
      },
    );
  },
});

Deno.test({
  name:
    "oci verifier: a key OCI does not know is unhealthy with the profile hint",
  sanitizeResources: false,
  fn: async () => {
    const other = await createTestApiKey();
    try {
      await withSignedEmulator({}, async (key, _state, endpoint) => {
        // Sign with `other`, which the emulator does not accept.
        void key;
        const result = await datastore.createProvider({
          bucket: EMULATOR_BUCKET,
          endpoint,
          namespaceName: EMULATOR_NAMESPACE,
          auth: "api_key",
          configFile: other.configFile,
          prefix: "verifier-401",
        }).createVerifier().verify();
        assertEquals(result.healthy, false);
        assertStringIncludes(result.message, "HTTP 401");
        assertStringIncludes(result.message, "profile [DEFAULT]");
      });
    } finally {
      await other.cleanup();
    }
  },
});

Deno.test({
  name: "oci verifier: missing OCI credentials are unhealthy with setup hint",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, _state, endpoint) => {
      const result = await signedProvider(key, endpoint, {
        configFile: join(key.dir, "does-not-exist"),
        prefix: "verifier-nocreds",
      }).createVerifier().verify();
      assertEquals(result.healthy, false);
      assertStringIncludes(result.message, "does not exist");
      assertStringIncludes(result.message, "oci setup config");
    });
  },
});

Deno.test({
  name: "oci verifier: an endpoint ignoring if-none-match is unhealthy",
  sanitizeResources: false,
  fn: async () => {
    let n = 0;
    await withSignedEmulator({
      // Every PUT "succeeds", whatever its precondition.
      respondTo: (method) =>
        method === "PUT"
          ? new Response(null, {
            status: 200,
            headers: { etag: `forged-${n++}` },
          })
          : undefined,
    }, async (key, _state, endpoint) => {
      const result = await signedProvider(key, endpoint, {
        prefix: "verifier-ignored",
      }).createVerifier().verify();
      assertEquals(result.healthy, false);
      assertEquals(result.details?.conditionalWrites, "ignored");
      assertStringIncludes(result.message, "if-none-match");
    });
  },
});

Deno.test({
  name:
    "oci verifier: a write the policy denies (404 NotAuthorizedOrNotFound) reads as write-denied",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({
      respondTo: (method) =>
        method === "PUT"
          ? new Response(
            JSON.stringify({
              code: "NotAuthorizedOrNotFound",
              message: "Authorization failed or requested resource not found",
            }),
            { status: 404, headers: { "content-type": "application/json" } },
          )
          : undefined,
    }, async (key, _state, endpoint) => {
      const result = await signedProvider(key, endpoint, {
        prefix: "verifier-denied",
      }).createVerifier().verify();
      assertEquals(result.healthy, false);
      assertEquals(result.details?.conditionalWrites, "write-denied");
      assertStringIncludes(result.message, "manage objects");
    });
  },
});

Deno.test({
  name: "oci verifier: result shape on failure",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator(
      { missingBucket: true },
      async (key, _state, endpoint) => {
        const result: DatastoreHealthResult = await signedProvider(
          key,
          endpoint,
          { prefix: "verifier-shape" },
        ).createVerifier().verify();
        assertEquals(typeof result.latencyMs, "number");
        assertEquals(result.details?.bucket, EMULATOR_BUCKET);
      },
    );
  },
});

// ---------------------------------------------------------------------------
// Namespaces
// ---------------------------------------------------------------------------

Deno.test({
  name: "registerNamespace writes .namespace.json to bucket",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      await provider.registerNamespace!("/tmp/ds", "infra", "repo-aaa");
      const raw = state.objects.get("infra/.namespace.json");
      assert(raw !== undefined);
      const manifest = JSON.parse(new TextDecoder().decode(raw.body));
      assertEquals(manifest.namespace, "infra");
      assertEquals(manifest.repoId, "repo-aaa");
      assertEquals(typeof manifest.registeredAt, "string");
    });
  },
});

Deno.test({
  name: "registerNamespace re-registration with same repoId succeeds",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, _state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      await provider.registerNamespace!("/tmp/ds", "infra", "repo-aaa");
      await provider.registerNamespace!("/tmp/ds", "infra", "repo-aaa");
    });
  },
});

Deno.test({
  name: "registerNamespace throws conflict when different repoId",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, _state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      await provider.registerNamespace!("/tmp/ds", "infra", "repo-aaa");
      await assertRejects(
        () => provider.registerNamespace!("/tmp/ds", "infra", "repo-bbb"),
        Error,
        "already registered by repo repo-aaa",
      );
    });
  },
});

Deno.test({
  name: "registerNamespace refuses a namespace with a path separator",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, _state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      await assertRejects(
        () => provider.registerNamespace!("/tmp/ds", "a/b", "repo-aaa"),
        Error,
        "Invalid namespace",
      );
    });
  },
});

Deno.test({
  name: "listNamespaces returns registered slugs, under a prefix too",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      for (const prefix of [undefined, "team/swamp"]) {
        const provider = signedProvider(
          key,
          endpoint,
          prefix ? { prefix } : {},
        );
        assertEquals(await provider.listNamespaces!("/tmp/ds"), []);
        await provider.registerNamespace!("/tmp/ds", "infra", "repo-a");
        await provider.registerNamespace!("/tmp/ds", "apps", "repo-b");
        assertEquals(
          (await provider.listNamespaces!("/tmp/ds")).sort(),
          ["apps", "infra"],
        );
        if (prefix) {
          assert(state.objects.has(`${prefix}/infra/.namespace.json`));
        }
        state.objects.clear();
      }
    });
  },
});

// ---------------------------------------------------------------------------
// Conformance suites, through the provider and signed requests
// ---------------------------------------------------------------------------

Deno.test({
  name: "lock conformance (provider.createLock, signed)",
  sanitizeResources: false,
  sanitizeOps: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, _state, endpoint) => {
      const lock = signedProvider(key, endpoint).createLock("/tmp/ds", {
        ttlMs: 5_000,
        retryIntervalMs: 50,
        maxWaitMs: 2_000,
      });
      await assertLockConformance(lock as unknown as ConformanceLock);
    });
  },
});

Deno.test({
  name: "sync service round-trip conformance (provider, signed)",
  sanitizeResources: false,
  sanitizeOps: false,
  fn: async () => {
    const result = await assertSyncServiceRoundTripConformance(async () => {
      const key = await createTestApiKey();
      const { handler, state } = createOciEmulatorHandler({
        publicKeyFor: key.publicKeyFor,
      });
      // 403 is not retried, so one denial fails the whole call.
      let failPut = false;
      let failGet = false;
      const denied = () =>
        new Response(JSON.stringify({ code: "Forbidden" }), {
          status: 403,
          headers: { "content-type": "application/json" },
        });
      state.options.respondTo = (method) => {
        if (method === "PUT" && failPut) {
          failPut = false;
          return denied();
        }
        if (method === "GET" && failGet) {
          failGet = false;
          return denied();
        }
        return undefined;
      };
      const server = Deno.serve(
        { port: 0, hostname: "127.0.0.1", onListen() {} },
        handler,
      );
      const endpoint = `http://127.0.0.1:${(server.addr as Deno.NetAddr).port}`;
      const provider = signedProvider(key, endpoint);
      const client = new OciClient({
        bucket: EMULATOR_BUCKET,
        endpoint,
        namespace: EMULATOR_NAMESPACE,
        auth: "api_key",
        configFile: key.configFile,
      });
      const firstCache = await Deno.makeTempDir({ prefix: "oci-rt-a-" });
      const secondCache = await Deno.makeTempDir({ prefix: "oci-rt-b-" });
      const open = (cacheDir: string) =>
        provider.createSyncService!(
          cacheDir,
          cacheDir,
        ) as unknown as ConformanceDatastoreSyncService;
      // A first pull of an empty bucket leaves no sidecar, so the next push
      // walks the whole cache. The repair cases need a cache that has synced
      // and is clean, which takes one pull more than the suite's warm-up. A
      // separate service, because a pull binds the namespace.
      await open(firstCache).pullChanged();
      const writesBefore = () =>
        state.requests.filter((r) => r.kind === "upload" || r.kind === "delete")
          .length;
      const baseline = writesBefore();
      const first = { service: open(firstCache), cacheDir: firstCache };
      return {
        first,
        second: { service: open(secondCache), cacheDir: secondCache },
        failNextPush: () => {
          failPut = true;
        },
        failNextFetch: () => {
          failGet = true;
        },
        namespace: "conf-ns",
        remoteWrites: () => writesBefore() - baseline,
        removeRemoteObject: (k: string) => {
          state.objects.delete(k);
        },
        replaceRemoteObject: async (k: string, bytes: Uint8Array) => {
          await client.putObject(k, bytes);
        },
        putRootKeyObject: async (
          ns: string,
          relPath: string,
          bytes: Uint8Array,
        ) => {
          const cacheFile = join(firstCache, ns, ...relPath.split("/"));
          await Deno.mkdir(join(cacheFile, ".."), { recursive: true });
          await Deno.writeFile(cacheFile, bytes);
          await first.service.markDirty({ namespace: ns });
          await first.service.pushChanged({ namespace: ns });
          const moved = state.objects.get(`${ns}/${relPath}`);
          if (!moved) throw new Error(`push stored no ${ns}/${relPath}`);
          state.objects.delete(`${ns}/${relPath}`);
          await client.putObject(relPath, moved.body);
        },
        md5: "content-digest" as const,
        reconnectSecond: () => open(secondCache),
        putControlPlaneObject: async (
          ns: string | undefined,
          k: string,
          bytes: Uint8Array,
        ) => {
          await client.putObject(
            ns ? `${ns}/_control/${k}` : `_control/${k}`,
            bytes,
          );
        },
        putFormatMarker: async (bytes: Uint8Array) => {
          await client.putObject("_control/datastore-format", bytes);
        },
        cleanup: async () => {
          await server.shutdown();
          await key.cleanup();
          await Deno.remove(firstCache, { recursive: true });
          await Deno.remove(secondCache, { recursive: true });
        },
      };
    });
    for (
      const name of [
        "round-trip",
        "push-deletes",
        "bulk-mark",
        "failed-push-retry",
        "two-phase",
        "pull-nothing-new",
        "forward-slash-paths",
        "fetch-content",
        "fetch-content-error",
        "fetch-content-namespace",
        "repair-unpushed",
        "repair-unpushed-classifies",
      ]
    ) {
      assert(result.passed.includes(name), `${name} did not run`);
    }
    for (const { name, reason } of result.skipped) {
      console.log(`skipped ${name}: ${reason}`);
    }
  },
});

Deno.test({
  name:
    "writable datastore-wide control plane conformance, namespaced push included (signed)",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      const fixtures = openSyncFixtures(provider);
      try {
        const result =
          await assertWritableDatastoreControlPlaneStoreConformance({
            openDatastoreStore: () =>
              provider
                .datastoreControlPlaneStore!() as unknown as ConformanceWritableStore,
            openSyncService: async () => (await fixtures.open()).service,
            openNamespacedSyncFixture: fixtures.open,
            markNamespaceUpgradedFromSolo: markUpgraded(state),
          });
        // The case that proves the lease never moves must not silently skip.
        assertEquals(result.namespacedPushSkipped, undefined);
      } finally {
        await fixtures.cleanup();
      }
    });
  },
});

Deno.test({
  name: "storage/1 conformance (signed)",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      await assertStorageConformance(
        () => provider.storage!() as unknown as ConformanceDatastoreStorage,
        { setLastModified: backdate(state) },
      );
    });
  },
});

Deno.test({
  name: "v3 hosting conformance: bridged branch (signed)",
  sanitizeResources: false,
  sanitizeOps: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const provider = signedProvider(key, endpoint, { prefix: "swamp" });
      const fixtures = openSyncFixtures(provider);
      try {
        const result = await assertV3HostingConformance({
          provider: provider as unknown as ConformanceProvider,
          datastorePath: provider.resolveDatastorePath("/tmp/v3-repo"),
          openSyncService: async () => (await fixtures.open()).service,
          openNamespacedSyncFixture: fixtures.open,
          markNamespaceUpgradedFromSolo: (namespace) => {
            state.objects.set(`swamp/${namespace}/.datastore-index.json`, {
              body: legacyIndex(),
              etag: 1,
              updated: new Date(),
            });
            return Promise.resolve();
          },
          setLastModified: (namespace, sha256, date) => {
            const object = state.objects.get(
              `swamp/${chunkObjectKey(namespace, sha256)}`,
            );
            if (!object) {
              return Promise.reject(
                new Error(`no chunk ${namespace}/${sha256}`),
              );
            }
            object.updated = date;
            return Promise.resolve();
          },
        });
        assertEquals(result.branch, "bridged: replica target not declared");
        assertEquals(result.namespacedPushSkipped, undefined);
      } finally {
        await fixtures.cleanup();
      }
    });
  },
});

Deno.test({
  name:
    "a namespaced push into an upgraded namespace leaves writer/ and lineage/ records at the root",
  sanitizeResources: false,
  fn: async () => {
    await withSignedEmulator({}, async (key, state, endpoint) => {
      const provider = signedProvider(key, endpoint);
      const store = provider
        .datastoreControlPlaneStore!() as unknown as ConformanceWritableStore;
      const keys = [
        "writer/lease",
        "lineage/7/started.json",
        "lineage/7/head-3.json",
      ];
      for (const k of keys) {
        await store.put(k, new TextEncoder().encode(k));
      }
      const namespace = "upgraded-ns";
      await markUpgraded(state)(namespace);
      const cacheDir = await Deno.makeTempDir({ prefix: "lineage-push-" });
      try {
        const service = provider.createSyncService!(
          cacheDir,
          cacheDir,
        ) as unknown as ConformanceDatastoreSyncService;
        const relPath = `${namespace}/data/lineage/file`;
        await service.pullChanged({ namespace });
        await service.markDirty({ relPath, namespace });
        await Deno.mkdir(`${cacheDir}/${namespace}/data/lineage`, {
          recursive: true,
        });
        await Deno.writeTextFile(`${cacheDir}/${relPath}`, "x");
        await service.pushChanged({ namespace });
        for (const k of keys) {
          assertEquals(
            new TextDecoder().decode((await store.get(k))!),
            k,
            `${k} must stay at the datastore root`,
          );
          assertEquals(
            state.objects.has(`${namespace}/_control/${k}`),
            false,
            `${k} must never be copied into the namespace`,
          );
        }
      } finally {
        await Deno.remove(cacheDir, { recursive: true });
      }
    });
  },
});

// ---------------------------------------------------------------------------
// Against a real bucket
// ---------------------------------------------------------------------------
//
// Set SWAMP_TEST_OCI_BUCKET (an existing, empty-or-scratch bucket) to run
// the hosting suite against OCI itself, with the credentials the OCI CLI
// would use (OCI_CLI_AUTH, OCI_CLI_PROFILE, ~/.oci/config). Optional:
// SWAMP_TEST_OCI_REGION, SWAMP_TEST_OCI_NAMESPACE. Each run uses a fresh
// prefix; it writes and deletes objects under it, and leaves the namespace
// registrations the suite makes.

const realBucket = Deno.env.get("SWAMP_TEST_OCI_BUCKET");

Deno.test({
  name: "v3 hosting conformance against a real bucket (SWAMP_TEST_OCI_BUCKET)",
  ignore: !realBucket,
  sanitizeResources: false,
  sanitizeOps: false,
  fn: async () => {
    const config: Record<string, unknown> = {
      bucket: realBucket!,
      prefix: `swamp-conformance-${crypto.randomUUID().slice(0, 8)}`,
    };
    const region = Deno.env.get("SWAMP_TEST_OCI_REGION");
    const namespace = Deno.env.get("SWAMP_TEST_OCI_NAMESPACE");
    if (region) config.region = region;
    if (namespace) config.namespaceName = namespace;
    const provider = datastore.createProvider(config);
    const health = await provider.createVerifier().verify();
    assertEquals(health.healthy, true, health.message);
    const fixtures = openSyncFixtures(provider);
    try {
      const result = await assertV3HostingConformance({
        provider: provider as unknown as ConformanceProvider,
        datastorePath: provider.resolveDatastorePath("/tmp/v3-real"),
        openSyncService: async () => (await fixtures.open()).service,
        openNamespacedSyncFixture: fixtures.open,
        markNamespaceUpgradedFromSolo: async (ns) => {
          await new OciClient({
            ...config,
            namespace: config.namespaceName,
          } as unknown as OciClientConfig).putObject(
            `${ns}/.datastore-index.json`,
            legacyIndex(),
          );
        },
      });
      assertEquals(result.branch, "bridged: replica target not declared");
    } finally {
      await fixtures.cleanup();
    }
  },
});
