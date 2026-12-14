// Copyright (C) 2026 System Initiative, Inc.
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

import {
  assert,
  assertEquals,
  assertExists,
  assertRejects,
} from "jsr:@std/assert@1.0.19";
import { dirname, join } from "jsr:@std/path@1";
import { createHash } from "node:crypto";
import {
  IndexAbsentError,
  IndexMovedDuringReadError,
  IndexShardMissingError,
  OciCacheSyncService,
  ociMd5Candidate,
  RootCandidateRejectedError,
  VersionsUnavailableError,
} from "./oci_cache_sync.ts";
import { OciClient } from "./oci_client.ts";
import {
  createOciEmulatorHandler,
  emulatorEtag,
  type OciEmulatorState,
} from "./oci_emulator_test_util.ts";
import type { RemoteIndexEntry } from "./interfaces.ts";

const NS = "mig-ns";
const encode = (text: string) => new TextEncoder().encode(text);

interface World extends AsyncDisposable {
  state: OciEmulatorState;
  service(cacheDir?: string): OciCacheSyncService;
  cache(): Promise<string>;
  push(rel: string, text: string, ns?: string): Promise<string>;
  monolith(ns: string, files: Record<string, string>): void;
  put(key: string, body: Uint8Array): void;
  writes(): number;
}

async function world(): Promise<World> {
  const { handler, state } = createOciEmulatorHandler();
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen() {} },
    handler,
  );
  const { port } = server.addr as Deno.NetAddr;
  const oci = new OciClient({
    bucket: "test-bucket",
    namespace: "testns",
    endpoint: `http://127.0.0.1:${port}`,
  }, null);
  const dirs: string[] = [];
  const cache = async () => {
    const dir = await Deno.makeTempDir({ prefix: "ocimig-" });
    dirs.push(dir);
    return dir;
  };
  let etag = 1;
  const put = (key: string, body: Uint8Array) =>
    state.objects.set(key, {
      body,
      etag: etag++,
      updated: new Date(),
    });
  const pushCache = await cache();
  return {
    state,
    service: (cacheDir = pushCache) => new OciCacheSyncService(oci, cacheDir),
    cache,
    push: async (rel, text, ns = NS) => {
      const file = join(pushCache, ns, ...rel.split("/"));
      await Deno.mkdir(dirname(file), { recursive: true });
      await Deno.writeTextFile(file, text);
      const service = new OciCacheSyncService(oci, pushCache);
      await service.markDirty({ namespace: ns });
      await service.pushChanged({ namespace: ns });
      return pushCache;
    },
    monolith: (ns, files) => {
      const entries = Object.fromEntries(
        Object.entries(files).map(([rel, text]) => [rel, {
          key: rel,
          size: encode(text).length,
          lastModified: new Date(0).toISOString(),
        }]),
      );
      put(
        ns ? `${ns}/.datastore-index.json` : ".datastore-index.json",
        encode(JSON.stringify({ version: 1, lastPulled: "", entries })),
      );
    },
    put,
    writes: () =>
      state.requests.filter((r) => r.method !== "GET" && r.method !== "HEAD")
        .length,
    [Symbol.asyncDispose]: async () => {
      await server.shutdown();
      for (const dir of dirs) await Deno.remove(dir, { recursive: true });
    },
  };
}

async function readAll(
  service: OciCacheSyncService,
  namespace?: string,
): Promise<{ fingerprint: string; entries: Map<string, RemoteIndexEntry> }> {
  const snapshot = await service.readRemoteIndex(
    namespace === undefined ? undefined : { namespace },
  );
  const entries = new Map<string, RemoteIndexEntry>();
  for await (const entry of snapshot.entries) entries.set(entry.relPath, entry);
  return { fingerprint: snapshot.fingerprint, entries };
}

function shardKeys(state: OciEmulatorState, ns: string): string[] {
  return [...state.objects.keys()].filter((key) =>
    key.startsWith(`${ns}/_index/`) && !key.endsWith("_meta.json")
  );
}

Deno.test("readRemoteIndex: a listed shard that is missing throws index_shard_missing and writes nothing", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  for (const key of shardKeys(w.state, NS)) w.state.objects.delete(key);
  const before = w.writes();
  const cacheDir = await w.cache();
  const err = await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    IndexShardMissingError,
  );
  assertEquals(err.code, "index_shard_missing");
  assertEquals(w.writes(), before, "the read wrote nothing");
});

Deno.test("readRemoteIndex: a shard rewritten during every read refuses with index_moved_during_read", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const [shard] = shardKeys(w.state, NS);
  // Written after the read took it, as a commit's shard lands before its meta.
  w.state.options.respondTo = (method, name) => {
    if (method === "GET" && name === shard) {
      queueMicrotask(() => {
        w.state.objects.get(shard)!.etag += 1000;
      });
    }
    return undefined;
  };
  const cacheDir = await w.cache();
  const err = await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    IndexMovedDuringReadError,
  );
  assertEquals(err.code, "index_moved_during_read");
});

Deno.test("readRemoteIndex: offers each object's md5Hash as lowercase hex and lists etags", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const { entries, fingerprint } = await readAll(
    w.service(await w.cache()),
    NS,
  );
  const entry = entries.get("data/m/1/raw");
  assertEquals(
    entry?.object?.md5,
    createHash("md5").update("one").digest("hex"),
  );
  assertEquals(
    entry?.object?.version,
    emulatorEtag(w.state.objects.get(`${NS}/data/m/1/raw`)!),
  );
  assertEquals(fingerprint.startsWith("seq:"), true);
});

Deno.test("readRemoteIndex: a root object inside another namespace's directory refuses with root_candidate_rejected", async () => {
  await using w = await world();
  w.monolith(NS, { "foreign/m/raw": "x" });
  w.put("foreign/m/raw", encode("x"));
  w.put("foreign/.namespace.json", encode("{}"));
  const cacheDir = await w.cache();
  const err = await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    RootCandidateRejectedError,
  );
  assertEquals(err.code, "root_candidate_rejected");
  assertEquals(err.rejected[0].namespaceDir, "foreign");
});

Deno.test("readRemoteIndex: a namespace named like a layout subdirectory accepts its own root objects", async () => {
  await using w = await world();
  w.monolith("data", { "data/m/1/raw": "own" });
  w.put("data/m/1/raw", encode("own"));
  w.put("data/.namespace.json", encode("{}"));
  const { entries } = await readAll(w.service(await w.cache()), "data");
  assertEquals(entries.get("data/m/1/raw")?.objectKey, "data/m/1/raw");
});

Deno.test("readRemoteIndex: a service bound to another namespace refuses rather than read its own index", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const service = w.service();
  await service.pullChanged({ namespace: "other" });
  await assertRejects(
    () => service.readRemoteIndex({ namespace: NS }),
    Error,
    "bound to namespace",
  );
});

Deno.test("readRemoteIndex: shards without a meta refuse with index_absent rather than read the monolith", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  w.state.objects.delete(`${NS}/_index/_meta.json`);
  w.monolith(NS, {});
  const cacheDir = await w.cache();
  await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    IndexAbsentError,
  );
});

Deno.test("pullFile: records the etag a download read, and readRemoteIndex lists the same one", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const cacheDir = await w.cache();
  const reader = w.service(cacheDir);
  await reader.pullChanged({ namespace: NS });
  const state = await reader.localSyncState({ namespace: NS });
  const { entries, fingerprint } = await readAll(
    w.service(await w.cache()),
    NS,
  );
  assertEquals(
    state.fileRecord("data/m/1/raw")?.readVersion,
    entries.get("data/m/1/raw")?.object?.version,
  );
  assertEquals(state.fingerprint, fingerprint);
});

Deno.test("pullFile: a download with no content length, as a transcoded one has, records no etag", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const object = w.state.objects.get(`${NS}/data/m/1/raw`)!;
  w.state.options.respondTo = (method, name) => {
    if (method !== "GET" || name !== `${NS}/data/m/1/raw`) return undefined;
    const body = new ReadableStream<Uint8Array>({
      start(c) {
        c.enqueue(object.body);
        c.close();
      },
    });
    return new Response(body, {
      status: 200,
      headers: { etag: emulatorEtag(object) },
    });
  };
  const cacheDir = await w.cache();
  const reader = w.service(cacheDir);
  await reader.pullChanged({ namespace: NS });
  const record = (await reader.localSyncState({ namespace: NS })).fileRecord(
    "data/m/1/raw",
  );
  assertExists(record);
  assertEquals(record.readVersion, undefined);
});

Deno.test("pullFile: a gzip download whose length is the compressed size records no etag", async () => {
  await using w = await world();
  const text = "x".repeat(4096);
  await w.push("data/m/1/raw", text);
  const object = w.state.objects.get(`${NS}/data/m/1/raw`)!;
  const gzipped = new Uint8Array(
    await new Response(
      new Blob([object.body.slice()]).stream().pipeThrough(
        new CompressionStream("gzip"),
      ),
    ).arrayBuffer(),
  );
  w.state.options.respondTo = (method, name) =>
    method === "GET" && name === `${NS}/data/m/1/raw`
      ? new Response(gzipped, {
        status: 200,
        headers: {
          "content-encoding": "gzip",
          etag: emulatorEtag(object),
        },
      })
      : undefined;
  const cacheDir = await w.cache();
  const reader = w.service(cacheDir);
  await reader.pullChanged({ namespace: NS });
  assertEquals(
    await Deno.readTextFile(join(cacheDir, NS, "data", "m", "1", "raw")),
    text,
    "the client decoded the body",
  );
  const record = (await reader.localSyncState({ namespace: NS })).fileRecord(
    "data/m/1/raw",
  );
  assertExists(record);
  assertEquals(record.readVersion, undefined);
});

Deno.test("readRemoteIndex: a shard rewritten during one read is read again and the snapshot is consistent", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const [shard] = shardKeys(w.state, NS);
  let moved = false;
  w.state.options.respondTo = (method, name) => {
    if (method === "GET" && name === shard && !moved) {
      moved = true;
      queueMicrotask(() => {
        w.state.objects.get(shard)!.etag += 1000;
      });
    }
    return undefined;
  };
  const { entries } = await readAll(w.service(await w.cache()), NS);
  assertExists(entries.get("data/m/1/raw")?.object);
});

Deno.test("readRemoteIndex: a v1 meta that changes during a monolith read retries, then refuses", async () => {
  await using w = await world();
  w.monolith(NS, { "data/m/1/raw": "one" });
  w.put(`${NS}/data/m/1/raw`, encode("one"));
  w.put(
    `${NS}/_index/_meta.json`,
    encode(JSON.stringify({ version: 1, partitions: [] })),
  );
  // As an upgrade to v2 rewrites the meta after the read took the monolith.
  w.state.options.respondTo = (method, name) => {
    if (method === "GET" && name === `${NS}/.datastore-index.json`) {
      queueMicrotask(() => {
        w.state.objects.get(`${NS}/_index/_meta.json`)!.etag += 1000;
      });
    }
    return undefined;
  };
  const cacheDir = await w.cache();
  await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    IndexMovedDuringReadError,
  );
});

Deno.test("readRemoteIndex: an index object read with no etag refuses with versions_unavailable rather than retry", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  let metaReads = 0;
  w.state.options.respondTo = (method, name) => {
    if (method !== "GET" || name !== `${NS}/_index/_meta.json`) {
      return undefined;
    }
    metaReads++;
    return new Response(w.state.objects.get(name)!.body.slice().buffer, {
      status: 200,
    });
  };
  const cacheDir = await w.cache();
  const err = await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    VersionsUnavailableError,
  );
  assertEquals(err.code, "versions_unavailable");
  assertEquals(metaReads, 1, "it refused at once, with no retries");
});

Deno.test("readRemoteIndex: a format marker that cannot be read refuses rather than failing open", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  w.state.options.respondTo = (method, name) =>
    method === "GET" && name === "_control/datastore-format"
      ? new Response(JSON.stringify({ error: { code: 403, message: "no" } }), {
        status: 403,
        headers: { "content-type": "application/json" },
      })
      : undefined;
  await assertRejects(() => w.service().readRemoteIndex({ namespace: NS }));
});

Deno.test("readRemoteIndex: an unbound service reads the namespace's index, not the root's", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "namespaced");
  w.monolith("", { "data/root/1/raw": "root" });
  w.put("data/root/1/raw", encode("root"));
  const { entries } = await readAll(w.service(await w.cache()), NS);
  assertEquals([...entries.keys()], ["data/m/1/raw"]);
});

Deno.test("readRemoteIndex: an entry only at its root key is joined there, whatever the cache's dataKeyMigrated says", async () => {
  await using w = await world();
  const cacheDir = await w.push("secrets/vault/key", "secret");
  const sidecar = JSON.parse(
    await Deno.readTextFile(join(cacheDir, ".datastore-sync-state.json")),
  );
  assertEquals(sidecar.dataKeyMigrated, true);
  const object = w.state.objects.get(`${NS}/secrets/vault/key`)!;
  w.state.objects.delete(`${NS}/secrets/vault/key`);
  w.state.objects.set("secrets/vault/key", object);
  const { entries } = await readAll(w.service(cacheDir), NS);
  const entry = entries.get("secrets/vault/key");
  assertEquals(entry?.objectKey, "secrets/vault/key");
  assertEquals(entry?.object?.size, 6);
});

Deno.test("readRemoteIndex: past 1,000 unmatched entries the root is listed under their shared directory, not looked up one by one", async () => {
  await using w = await world();
  const files: Record<string, string> = {};
  for (let i = 0; i < 1001; i++) files[`data/m/${i}/raw`] = `v${i}`;
  w.monolith(NS, files);
  for (const [rel, text] of Object.entries(files)) w.put(rel, encode(text));
  w.state.requests.length = 0;
  const { entries } = await readAll(w.service(await w.cache()), NS);
  assertEquals(entries.size, 1001);
  assert([...entries.values()].every((e) => e.objectKey === e.relPath));
  assertEquals(
    w.state.requests.filter((r) =>
      r.kind === "metadata" && r.name.startsWith("data/")
    ).length,
    0,
  );
  assert(
    w.state.requests.some((r) => r.kind === "list" && r.name === "data/m/"),
  );
});

Deno.test("readRemoteIndex: a denied root lookup throws rather than read as a missing object", async () => {
  await using w = await world();
  w.monolith(NS, { "data/m/1/raw": "one" });
  w.state.options.respondTo = (method, name) =>
    (method === "GET" || method === "HEAD") && name === "data/m/1/raw"
      ? new Response(JSON.stringify({ error: { code: 403, message: "no" } }), {
        status: 403,
        headers: { "content-type": "application/json" },
      })
      : undefined;
  const cacheDir = await w.cache();
  await assertRejects(() =>
    w.service(cacheDir).readRemoteIndex({ namespace: NS })
  );
});

Deno.test("readRemoteIndex: data with no index refuses with index_absent; an empty remote is an empty snapshot", async () => {
  await using w = await world();
  const empty = await readAll(w.service(await w.cache()), NS);
  assertEquals(empty.fingerprint, "empty");
  assertEquals(empty.entries.size, 0);
  w.put(`${NS}/data/m/1/raw`, encode("orphan"));
  const cacheDir = await w.cache();
  const err = await assertRejects(
    () => w.service(cacheDir).readRemoteIndex({ namespace: NS }),
    IndexAbsentError,
  );
  assertEquals(err.code, "index_absent");
});

Deno.test("pushChanged: re-recording an edited file drops the etag a download read", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const cacheDir = await w.cache();
  const service = w.service(cacheDir);
  await service.pullChanged({ namespace: NS });
  assertExists(
    (await service.localSyncState({ namespace: NS })).fileRecord(
      "data/m/1/raw",
    )?.readVersion,
  );
  await Deno.writeTextFile(
    join(cacheDir, NS, "data", "m", "1", "raw"),
    "edited",
  );
  await service.markDirty({ namespace: NS });
  await service.pushChanged({ namespace: NS });
  const record = (await w.service(cacheDir).localSyncState({ namespace: NS }))
    .fileRecord("data/m/1/raw");
  assertExists(record);
  assertEquals(record.readVersion, undefined);
});

const sidecar = (cacheDir: string, dirtyPaths: string[]) =>
  Deno.writeTextFile(
    join(cacheDir, ".datastore-sync-state.json"),
    JSON.stringify({
      version: 2,
      remoteIndexEtag: "",
      lastVerifiedAt: "",
      localDirty: false,
      dirtyPaths,
      bulkInvalidated: false,
      lazyPullActive: false,
      commitSeq: 4,
    }),
  );

Deno.test("localSyncState: a mark on the namespace directory reads as overflowed, and marks are namespace-relative", async () => {
  await using w = await world();
  const cacheDir = await w.cache();
  await Deno.mkdir(join(cacheDir, NS));
  await sidecar(cacheDir, [`${NS}/data/m/1/raw`, "other/data/x"]);
  const scoped = await w.service(cacheDir).localSyncState({ namespace: NS });
  assertEquals(scoped.dirtyPaths, ["data/m/1/raw"]);
  assertEquals(scoped.dirtyPathsOverflowed, false);
  assertEquals(scoped.fingerprint, "seq:4");
  await sidecar(cacheDir, [NS]);
  const whole = await w.service(cacheDir).localSyncState({ namespace: NS });
  assertEquals(whole.dirtyPathsOverflowed, true);
  assertEquals(whole.dirty, true);
});

Deno.test("localSyncState: a missing sidecar, or a cache that holds no such namespace, is dirty with no fingerprint", async () => {
  await using w = await world();
  const cacheDir = await w.cache();
  const none = await w.service(cacheDir).localSyncState({ namespace: NS });
  assertEquals(none.dirty, true);
  assertEquals(none.fingerprint, undefined);
  await sidecar(cacheDir, []);
  const foreign = await w.service(cacheDir).localSyncState({ namespace: NS });
  assertEquals(foreign.dirty, true, "the cache has no mig-ns directory");
  assertEquals(foreign.fingerprint, undefined);
});

Deno.test("ociMd5Candidate: converts a 16-byte base64 md5Hash to hex and drops anything else", () => {
  const bytes = createHash("md5").update("x").digest();
  assertEquals(
    ociMd5Candidate(bytes.toString("base64")),
    bytes.toString("hex"),
  );
  assertEquals(ociMd5Candidate(undefined), undefined);
  assertEquals(ociMd5Candidate("not base64!!!!!!!!!!!=="), undefined);
  assertEquals(ociMd5Candidate(btoa("short")), undefined);
  assertEquals(ociMd5Candidate(bytes.toString("hex")), undefined);
});

async function controlPlaneOf(
  service: OciCacheSyncService,
  namespace?: string,
) {
  const snapshot = await service.readControlPlane(
    namespace === undefined ? undefined : { namespace },
  );
  const own = new Map<string, { version: string; bytes: string }>();
  for await (const entry of snapshot.own) {
    own.set(entry.key, {
      version: entry.version,
      bytes: new TextDecoder().decode(entry.bytes),
    });
  }
  return {
    own,
    candidates: new Map(
      snapshot.rootCandidates.map((c) => [c.key, {
        version: c.version,
        bytes: new TextDecoder().decode(c.bytes),
      }]),
    ),
  };
}

Deno.test("readControlPlane: root candidates are listed only while the namespace's monolith index exists, datastore-wide keys never", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  w.put("_control/schedules/a", encode("root"));
  w.put("_control/writer/lease", encode("lease"));
  w.put(`${NS}/_control/schedules/b`, encode("own"));
  const sharded = await controlPlaneOf(w.service(await w.cache()), NS);
  assertEquals([...sharded.own.keys()], ["schedules/b"]);
  assertEquals(sharded.candidates.size, 0, "a sharded namespace lists none");
  w.monolith(NS, {});
  const monolith = await controlPlaneOf(w.service(await w.cache()), NS);
  assertEquals([...monolith.candidates.keys()], ["schedules/a"]);
  assertEquals(monolith.candidates.get("schedules/a")?.bytes, "root");
});

Deno.test("readControlPlane: each key's etag comes from the read that returned its bytes", async () => {
  await using w = await world();
  w.put("_control/schedules/a", encode("before"));
  // As a writer replaces the key between the listing and the read.
  w.state.options.respondTo = (method, name) => {
    if (method === "GET" && name === "_control/schedules/a") {
      w.state.objects.set(name, {
        body: encode("after"),
        etag: 424242,
        updated: new Date(),
      });
    }
    return undefined;
  };
  const { own } = await controlPlaneOf(w.service(await w.cache()));
  assertEquals(own.get("schedules/a"), {
    version: "etag-424242",
    bytes: "after",
  });
});

Deno.test("readControlPlane: never binds, so the same service then syncs another namespace", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const scoped = w.service(await w.cache());
  await scoped.readControlPlane({ namespace: NS });
  await scoped.pullChanged();
  const solo = w.service(await w.cache());
  await solo.readControlPlane();
  await solo.pullChanged({ namespace: NS });
});

Deno.test("localSyncState: reports controlPlaneKeysMigrated only for the namespace the cache holds", async () => {
  await using w = await world();
  const cacheDir = await w.push("data/m/1/raw", "one");
  assertEquals(
    (await w.service(cacheDir).localSyncState({ namespace: NS }))
      .controlPlaneKeysMigrated,
    true,
  );
  assertEquals(
    (await w.service(cacheDir).localSyncState({ namespace: "elsewhere" }))
      .controlPlaneKeysMigrated,
    undefined,
  );
});

Deno.test("readRemoteIndex: indexVersions names the meta and listed shards", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  const snapshot = await w.service(await w.cache()).readRemoteIndex({
    namespace: NS,
  });
  const keys = Object.keys(snapshot.indexVersions ?? {});
  assert(keys.includes(`${NS}/_index/_meta.json`));
  assert(
    keys.some((k) =>
      k.startsWith(`${NS}/_index/`) && !k.endsWith("_meta.json")
    ),
  );
});

Deno.test("readControlPlane: a service bound to a namespace reads the plane asked for, never its own", async () => {
  await using w = await world();
  await w.push("data/m/1/raw", "one");
  w.put("_control/schedules/root", encode("root"));
  w.put(`${NS}/_control/schedules/own`, encode("own"));
  const service = w.service(await w.cache());
  await service.pullChanged({ namespace: NS });
  const solo = await controlPlaneOf(service);
  assertEquals([...solo.own.keys()].includes("schedules/root"), true);
  assertEquals([...solo.own.keys()].includes("schedules/own"), false);
});

Deno.test("readControlPlane: a guard check that fails throws rather than reading as no candidates", async () => {
  await using w = await world();
  w.monolith(NS, {});
  w.put("_control/schedules/a", encode("root"));
  w.state.options.respondTo = (method, name) =>
    (method === "GET" || method === "HEAD") &&
      name === `${NS}/.datastore-index.json`
      ? new Response(JSON.stringify({ error: { code: 403, message: "no" } }), {
        status: 403,
        headers: { "content-type": "application/json" },
      })
      : undefined;
  const cacheDir = await w.cache();
  await assertRejects(() =>
    w.service(cacheDir).readControlPlane({ namespace: NS })
  );
});

Deno.test("readRemoteIndex: indexVersions names the monolith for a monolith namespace", async () => {
  await using w = await world();
  w.monolith("solo-ns", { "data/m/2/raw": "two" });
  w.put("solo-ns/data/m/2/raw", encode("two"));
  const snapshot = await w.service(await w.cache()).readRemoteIndex({
    namespace: "solo-ns",
  });
  assertEquals(Object.keys(snapshot.indexVersions ?? {}), [
    "solo-ns/.datastore-index.json",
  ]);
});

async function unindexedOf(
  service: OciCacheSyncService,
  namespace?: string,
): Promise<{ relPath: string; objectKey: string; size: number }[]> {
  const snapshot = await service.readRemoteIndex(
    namespace === undefined ? undefined : { namespace },
  );
  const found: { relPath: string; objectKey: string; size: number }[] = [];
  for await (const o of snapshot.unindexed ?? []) found.push({ ...o });
  return found;
}

Deno.test({
  sanitizeResources: false,
  name:
    "readRemoteIndex: lists the namespace's objects the index does not name, without the sync's own files, and writes nothing (swamp-club #5566)",
  fn: async () => {
    await using w = await world();
    await w.push("data/m/1/raw", "one");
    w.put(`${NS}/data/m/2/raw`, encode("orphan"));
    w.put(`${NS}/_control/schedules/x`, encode("{}"));
    w.put(`${NS}/data/m/1/.lock`, encode("{}"));
    w.put(`${NS}/_litestream/0/x`, encode("l"));
    w.put("data/root-only/raw", encode("not this namespace's"));
    const before = w.writes();
    assertEquals(await unindexedOf(w.service(await w.cache()), NS), [
      { relPath: "data/m/2/raw", objectKey: `${NS}/data/m/2/raw`, size: 6 },
    ]);
    assertEquals(w.writes(), before, "the read wrote nothing");
  },
});

Deno.test({
  sanitizeResources: false,
  name:
    "readRemoteIndex: at the root, another namespace's directory is never reported as unindexed (swamp-club #5566)",
  fn: async () => {
    await using w = await world();
    w.put("data/m/1/raw", encode("one"));
    w.monolith("", { "data/m/1/raw": "one" });
    w.put("data/m/9/raw", encode("orphaned"));
    w.put("other/.namespace.json", encode("{}"));
    w.put("other/data/m/1/raw", encode("theirs"));
    assertEquals(await unindexedOf(w.service(await w.cache())), [
      { relPath: "data/m/9/raw", objectKey: "data/m/9/raw", size: 8 },
    ]);
  },
});
