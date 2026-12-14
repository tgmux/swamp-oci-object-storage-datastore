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

// Tests for OciCacheSyncService focusing on the swamp-club#29 fix:
// mirrors s3_cache_sync_test.ts behavior since the OCI sync service
// shares the identical internal-file exclusion pattern and scrub
// logic. See swamp-club#29 for the motivating bug.

import {
  assert,
  assertEquals,
  assertExists,
  assertRejects,
  assertStringIncludes,
} from "jsr:@std/assert@1.0.19";
import { dirname, join } from "jsr:@std/path@1";
import {
  IndexShardMissingError,
  isDatastoreWideControlKey,
  isInsideNamespaceDir,
  isInternalCacheFile,
  isLazySkippable,
  isRetryableError,
  isStrayNamespacePath,
  MIGRATION_READ_PASS_MS,
  OciCacheSyncService,
  retryWithBackoff,
} from "./oci_cache_sync.ts";
import {
  DATASTORE_FORMAT_MARKER_KEY,
  DatastoreFormatUnsupportedError,
} from "./oci_format_guard.ts";
import {
  NotFoundError,
  OciClient,
  OciOperationError,
  PreconditionFailedError,
} from "./oci_client.ts";
import type { OciObjectMetadata, OciWriteResult } from "./oci_client.ts";
import { assertSyncServiceRoundTripConformance } from "@swamp-club/swamp-testing";
import { createHash } from "node:crypto";
import {
  createOciEmulatorHandler,
  type OciEmulatorState,
} from "./oci_emulator_test_util.ts";

/** Captured putObject call for test assertions. */
interface PutCall {
  key: string;
  body: Uint8Array;
}

/**
 * In-memory mock of OciClient recording getObject/putObject/getMetadata
 * calls. `etagOverrides` lets a test pin a specific etag
 * string (for example `""` or `"0"` for the unusable-fingerprint case)
 * regardless of stored content. `putFailures` lets a test inject a
 * failure per key for retry / batch-error tests — cleaner than
 * monkey-patching the method and avoids `any`-typed reassignments.
 * Mock method bodies reject SYNCHRONOUSLY on a pre-aborted signal —
 * promise-based rejection would race the fast-path probe and leak a
 * real HEAD call.
 */
function createMockOciClient(): OciClient & {
  storage: Map<string, Uint8Array>;
  etagOverrides: Map<string, string>;
  putFailures: Map<string, Error>;
  deleteFailures: Map<string, Error>;
  puts: PutCall[];
  gets: string[];
  heads: string[];
  deletes: string[];
  bucketCheck: { checks: number; failure: Error | null };
  /** Reads of the format marker and their bucket checks (swamp-club#3549). */
  markerReads: string[];
} {
  const storage = new Map<string, Uint8Array>();
  const etags = new Map<string, number>();
  // As OCI reports it: the base64 MD5 of the bytes.
  const md5HashOf = (body: Uint8Array) =>
    createHash("md5").update(body).digest("base64");
  const etagOverrides = new Map<string, string>();
  const putFailures = new Map<string, Error>();
  const deleteFailures = new Map<string, Error>();
  const puts: PutCall[] = [];
  const gets: string[] = [];
  const heads: string[] = [];
  const deletes: string[] = [];
  const bucketCheck: { checks: number; failure: Error | null } = {
    checks: 0,
    failure: null,
  };
  // The sync service reads the format marker once before its first remote
  // data operation (swamp-club#3549). Its reads are kept out of `gets` and
  // `bucketCheck`, so those still show exactly what the code under test read.
  const markerReads: string[] = [];

  const nextGen = (key: string): string => {
    const g = (etags.get(key) ?? 0) + 1;
    etags.set(key, g);
    return String(g);
  };

  const genFor = (key: string): string =>
    etagOverrides.get(key) ?? String(etags.get(key) ?? 0);

  const throwIfAborted = (signal?: AbortSignal) => {
    if (signal?.aborted) {
      throw new DOMException("aborted", "AbortError");
    }
  };

  return {
    storage,
    etagOverrides,
    putFailures,
    deleteFailures,
    puts,
    gets,
    heads,
    deletes,
    bucketCheck,
    markerReads,

    listObjects(
      subPrefix?: string,
      _pageToken?: string,
      signal?: AbortSignal,
    ): Promise<{ entries: never[]; truncated: boolean }> {
      throwIfAborted(signal);
      if (subPrefix === DATASTORE_FORMAT_MARKER_KEY) {
        markerReads.push(`list ${subPrefix}`);
      } else {
        bucketCheck.checks++;
      }
      return bucketCheck.failure
        ? Promise.reject(bucketCheck.failure)
        : Promise.resolve({ entries: [], truncated: false });
    },

    putObject(
      key: string,
      body: Uint8Array,
      signal?: AbortSignal,
    ): Promise<OciWriteResult> {
      throwIfAborted(signal);
      const injected = putFailures.get(key);
      if (injected) return Promise.reject(injected);
      storage.set(key, body);
      puts.push({ key, body });
      return Promise.resolve({ etag: nextGen(key) });
    },

    putObjectConditional(
      key: string,
      body: Uint8Array,
      signal?: AbortSignal,
    ): Promise<OciWriteResult | null> {
      throwIfAborted(signal);
      if (storage.has(key)) {
        return Promise.resolve(null);
      }
      storage.set(key, body);
      puts.push({ key, body });
      return Promise.resolve({ etag: nextGen(key) });
    },

    putObjectCas(
      key: string,
      body: Uint8Array,
      expectedEtag: string,
      signal?: AbortSignal,
    ): Promise<OciWriteResult | null> {
      throwIfAborted(signal);
      if (!storage.has(key) || genFor(key) !== expectedEtag) {
        return Promise.resolve(null);
      }
      storage.set(key, body);
      puts.push({ key, body });
      return Promise.resolve({ etag: nextGen(key) });
    },

    getObject(
      key: string,
      signal?: AbortSignal,
    ): Promise<{ data: Uint8Array; etag?: string }> {
      throwIfAborted(signal);
      (key === DATASTORE_FORMAT_MARKER_KEY ? markerReads : gets).push(key);
      const data = storage.get(key);
      if (!data) {
        return Promise.reject(new NotFoundError(`Object not found: ${key}`));
      }
      return Promise.resolve({ data, etag: genFor(key) });
    },

    getObjectStream(
      key: string,
      signal?: AbortSignal,
    ): Promise<
      {
        body: ReadableStream<Uint8Array>;
        etag?: string;
        contentLength?: number;
      }
    > {
      throwIfAborted(signal);
      gets.push(key);
      const data = storage.get(key);
      if (!data) {
        return Promise.reject(new NotFoundError(`Object not found: ${key}`));
      }
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(data);
          controller.close();
        },
      });
      return Promise.resolve({
        body,
        etag: genFor(key),
        contentLength: data.length,
      });
    },

    getMetadata(
      key: string,
      signal?: AbortSignal,
    ): Promise<OciObjectMetadata> {
      throwIfAborted(signal);
      heads.push(key);
      const data = storage.get(key);
      if (!data) return Promise.resolve({ exists: false });
      return Promise.resolve({
        exists: true,
        size: data.length,
        updated: new Date(),
        etag: genFor(key),
        md5Hash: md5HashOf(data),
      });
    },

    deleteObject(
      key: string,
      _options?: { ifMatch?: string },
      signal?: AbortSignal,
    ): Promise<void> {
      throwIfAborted(signal);
      const injected = deleteFailures.get(key);
      if (injected) return Promise.reject(injected);
      deletes.push(key);
      storage.delete(key);
      return Promise.resolve();
    },

    listAllObjects(
      subPrefix?: string,
      signal?: AbortSignal,
    ): Promise<
      Array<{
        key: string;
        size: number;
        etag?: string;
        updated?: Date;
        md5Hash?: string;
      }>
    > {
      throwIfAborted(signal);
      const entries = [...storage.entries()]
        .filter(([key]) => !subPrefix || key.startsWith(subPrefix))
        .map(([key, body]) => ({
          key,
          size: body.length,
          etag: genFor(key),
          md5Hash: md5HashOf(body),
        }));
      return Promise.resolve(entries);
    },

    copyObject(
      sourceKey: string,
      destKey: string,
      signal?: AbortSignal,
    ): Promise<void> {
      throwIfAborted(signal);
      const data = storage.get(sourceKey);
      if (!data) {
        return Promise.reject(
          new NotFoundError(`Object not found: ${sourceKey}`),
        );
      }
      storage.set(destKey, new Uint8Array(data));
      nextGen(destKey);
      return Promise.resolve();
    },

    preflightCredentials(): Promise<void> {
      return Promise.resolve();
    },
  } as unknown as OciClient & {
    storage: Map<string, Uint8Array>;
    etagOverrides: Map<string, string>;
    putFailures: Map<string, Error>;
    deleteFailures: Map<string, Error>;
    puts: PutCall[];
    gets: string[];
    heads: string[];
    deletes: string[];
    bucketCheck: { checks: number; failure: Error | null };
    markerReads: string[];
  };
}

/** Seeds a file inside the cache directory, creating parent dirs. */
async function seedFile(
  cachePath: string,
  relPath: string,
  contents: string,
): Promise<void> {
  const full = join(cachePath, relPath);
  await Deno.mkdir(dirname(full), { recursive: true });
  await Deno.writeTextFile(full, contents);
}

/**
 * Records, in this copy's own mtime record, that each seeded file is
 * unchanged since this copy last synced it (swamp-club#3546). Stamps the
 * file's current mtime and size, so call it after any `Deno.utime`.
 */
async function seedOwnMtimes(
  cachePath: string,
  files: Record<string, { sha256?: string }>,
): Promise<void> {
  const out: Record<string, { mtime: string; size: number; sha256?: string }> =
    {};
  for (const [rel, { sha256 }] of Object.entries(files)) {
    const stat = await Deno.stat(join(cachePath, rel));
    out[rel] = { mtime: stat.mtime!.toISOString(), size: stat.size, sha256 };
  }
  await Deno.writeTextFile(
    join(cachePath, ".datastore-local-mtimes.json"),
    JSON.stringify({ version: 1, files: out }),
  );
}

/** Encodes an index object as a remote .datastore-index.json body. */
function encodeIndex(
  entries: Record<string, {
    key: string;
    size: number;
    lastModified: string;
    localMtime?: string;
    sha256?: string;
  }>,
): Uint8Array {
  return new TextEncoder().encode(
    JSON.stringify({
      version: 1,
      lastPulled: new Date().toISOString(),
      entries,
    }),
  );
}

/** Decodes a recorded putObject body as a parsed index object. */
function decodeIndex(body: Uint8Array): {
  entries: Record<string, unknown>;
} {
  return JSON.parse(new TextDecoder().decode(body));
}

/** Type assertion helper for reaching private instance state in tests. */
function privateState(service: OciCacheSyncService): {
  index: { entries: Record<string, unknown> } | null;
  indexMutated: boolean;
} {
  return service as unknown as {
    index: { entries: Record<string, unknown> } | null;
    indexMutated: boolean;
  };
}

// -- (a) push skips _catalog.db, _catalog.db-shm, _catalog.db-wal ----------

Deno.test("pushChanged: skips _catalog.db and its WAL/SHM sidecars", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-a-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/@my-model/payload.yaml", "name: x\n");
    await seedFile(cachePath, "data/_catalog.db", "SQLITE-MAIN");
    await seedFile(cachePath, "data/_catalog.db-shm", "SQLITE-SHM");
    await seedFile(cachePath, "data/_catalog.db-wal", "SQLITE-WAL");

    await service.pushChanged();

    const uploadedKeys = mock.puts.map((p) => p.key);
    assertEquals(
      uploadedKeys.includes("data/@my-model/payload.yaml"),
      true,
      "legitimate payload should be pushed",
    );
    for (const key of uploadedKeys) {
      assertEquals(
        key.includes("_catalog.db"),
        false,
        `catalog file leaked: ${key}`,
      );
    }
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (b) push still skips the pre-existing three internal files -----------

Deno.test("pushChanged: still skips .datastore-index.json/.push-queue.json/.datastore.lock", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-b-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/ok.yaml", "ok: true\n");
    await seedFile(
      cachePath,
      ".datastore-index.json",
      JSON.stringify({
        version: 1,
        lastPulled: new Date().toISOString(),
        entries: {},
      }),
    );
    await seedFile(cachePath, ".push-queue.json", "{}");
    await seedFile(cachePath, ".datastore.lock", "lock");

    await service.pushChanged();

    const uploadedKeys = mock.puts.map((p) => p.key);
    assertEquals(
      uploadedKeys.filter((k) => k === ".push-queue.json").length,
      0,
    );
    assertEquals(
      uploadedKeys.filter((k) => k === ".datastore.lock").length,
      0,
    );
    assertEquals(uploadedKeys.includes("data/ok.yaml"), true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (c) walker skip is a safety net beyond scrub -------------------------

Deno.test("pullChanged walker: skips zombies even if re-injected post-scrub", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-c-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/ok.yaml": {
          key: "data/@m/ok.yaml",
          size: 8,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    await seedFile(cachePath, "data/@m/ok.yaml", "ok: yes\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullIndex();

    const state = privateState(service);
    assertExists(state.index);
    state.index.entries["data/_catalog.db-wal"] = {
      key: "data/_catalog.db-wal",
      size: 1024,
      lastModified: new Date().toISOString(),
    };

    await service.pullChanged();

    assertEquals(
      mock.gets.includes("data/_catalog.db-wal"),
      false,
      "walker must skip zombies regardless of whether scrub caught them",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (d) pull skips zombies from the remote index -------------------------

Deno.test("pullChanged: skips zombie _catalog.db* entries from remote index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-d-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/payload.yaml": {
          key: "data/@m/payload.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
        },
        "data/_catalog.db-wal": {
          key: "data/_catalog.db-wal",
          size: 999,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    mock.storage.set(
      "data/@m/payload.yaml",
      new TextEncoder().encode("hi!\n\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();

    assertEquals(
      mock.gets.includes("data/@m/payload.yaml"),
      true,
      "legitimate payload must be fetched",
    );
    assertEquals(
      mock.gets.includes("data/_catalog.db-wal"),
      false,
      "zombie must not be fetched",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (e1) pullIndex OCI-fetch path scrubs in-memory AND rewrites local ----

Deno.test("pullIndex OCI-fetch path: scrubs in-memory and rewrites local cache file", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-e1-" });
  try {
    const mock = createMockOciClient();
    const polluted = {
      "data/@m/ok.yaml": {
        key: "data/@m/ok.yaml",
        size: 3,
        lastModified: new Date().toISOString(),
      },
      "data/_catalog.db": {
        key: "data/_catalog.db",
        size: 100,
        lastModified: new Date().toISOString(),
      },
      "data/_catalog.db-wal": {
        key: "data/_catalog.db-wal",
        size: 200,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(polluted));

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullIndex();

    const state = privateState(service);
    assertExists(state.index);
    assertEquals(
      Object.keys(state.index.entries).sort(),
      ["data/@m/ok.yaml"],
      "in-memory index should contain only the legitimate entry",
    );
    assertEquals(
      state.indexMutated,
      true,
      "indexMutated must be set after scrubbing zombies",
    );

    const localFile = await Deno.readTextFile(
      join(cachePath, ".datastore-index.json"),
    );
    const localParsed = JSON.parse(localFile) as {
      entries: Record<string, unknown>;
    };
    assertEquals(
      Object.keys(localParsed.entries).sort(),
      ["data/@m/ok.yaml"],
      "local cache file must match scrubbed in-memory view",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (e2) pullIndex cache-hit path scrubs in-memory only -----------------

// The cache-hit branch (local `.datastore-index.json` fresh under the
// TTL) must still scrub zombie entries from the in-memory view so the
// rest of the sync pipeline sees a clean index — but it must NOT
// rewrite the local file. Propagation of the scrub to the remote does
// not ride through this path anymore: since swamp-club#30 we
// force-remote on pushChanged, so remote zombies are scrubbed when
// they are actually fetched (covered by test (f)).

Deno.test("pullIndex cache-hit path: scrubs in-memory and leaves local file untouched", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-e2-" });
  try {
    const mock = createMockOciClient();

    const pollutedJson = JSON.stringify({
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/@m/ok.yaml": {
          key: "data/@m/ok.yaml",
          size: 3,
          lastModified: new Date().toISOString(),
        },
        "data/_catalog.db-wal": {
          key: "data/_catalog.db-wal",
          size: 42,
          lastModified: new Date().toISOString(),
        },
      },
    });
    await seedFile(cachePath, ".datastore-index.json", pollutedJson);

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullIndex();

    assertEquals(
      mock.gets.includes(".datastore-index.json"),
      false,
      "cache-hit branch must not fetch the index from OCI",
    );

    const state = privateState(service);
    assertExists(state.index);
    assertEquals(Object.keys(state.index.entries).sort(), ["data/@m/ok.yaml"]);
    assertEquals(state.indexMutated, true);

    const diskJson = await Deno.readTextFile(
      join(cachePath, ".datastore-index.json"),
    );
    assertEquals(
      diskJson,
      pollutedJson,
      "cache-hit branch must not rewrite the local index file",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (i) self-healing discovery for unindexed buckets (swamp-club #225) ---

// Test A — discovery from a populated bucket without an index.
Deno.test("pullIndex: discovers files when remote index is missing (swamp-club #225)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-225-A-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@org/m/payload-1.yaml",
      new TextEncoder().encode("hello\n"),
    );
    mock.storage.set(
      "data/@org/m/payload-2.yaml",
      new TextEncoder().encode("world!\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    const fingerprint = await (service as unknown as {
      pullIndex: (
        opts: { forceRemote: boolean },
      ) => Promise<string | null>;
    }).pullIndex({ forceRemote: true });

    const indexPut = mock.puts.find((p) => p.key === ".datastore-index.json");
    assertExists(indexPut, "discovery must publish a synthesized index");

    const synthesized = JSON.parse(new TextDecoder().decode(indexPut.body));
    assertEquals(
      Object.keys(synthesized.entries).sort(),
      ["data/@org/m/payload-1.yaml", "data/@org/m/payload-2.yaml"],
      "synthesized index keys must match the bucket listing exactly",
    );
    assertEquals(synthesized.entries["data/@org/m/payload-1.yaml"].size, 6);
    assertEquals(synthesized.entries["data/@org/m/payload-2.yaml"].size, 7);

    assertExists(fingerprint, "discovery must return a fingerprint etag");

    const state = privateState(service);
    assertExists(state.index);
    assertEquals(
      Object.keys(state.index.entries).sort(),
      ["data/@org/m/payload-1.yaml", "data/@org/m/payload-2.yaml"],
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test B — pullChanged hydrates everything after discovery.
Deno.test("pullChanged: hydrates an unindexed bucket via discovery (swamp-club #225)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-225-B-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@org/m/a.yaml",
      new TextEncoder().encode("alpha\n"),
    );
    mock.storage.set(
      "data/@org/m/b.yaml",
      new TextEncoder().encode("beta\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    const pulled = await service.pullChanged();
    assertEquals(pulled, 2, "both files must be downloaded");

    const aOnDisk = await Deno.readTextFile(
      join(cachePath, "data/@org/m/a.yaml"),
    );
    const bOnDisk = await Deno.readTextFile(
      join(cachePath, "data/@org/m/b.yaml"),
    );
    assertEquals(aOnDisk, "alpha\n");
    assertEquals(bOnDisk, "beta\n");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test C — discovery filters internal cache files.
Deno.test("pullIndex discovery: skips internal cache files (swamp-club #225)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-225-C-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@org/m/legit.yaml",
      new TextEncoder().encode("ok\n"),
    );
    mock.storage.set(
      ".datastore.lock",
      new TextEncoder().encode("lock-data"),
    );
    mock.storage.set(
      ".push-queue.json",
      new TextEncoder().encode("[]"),
    );
    mock.storage.set(
      "data/_catalog.db",
      new TextEncoder().encode("SQLITE-MAIN"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await (service as unknown as {
      pullIndex: (
        opts: { forceRemote: boolean },
      ) => Promise<string | null>;
    }).pullIndex({ forceRemote: true });

    const indexPut = mock.puts.find((p) => p.key === ".datastore-index.json");
    assertExists(indexPut);
    const synthesized = JSON.parse(new TextDecoder().decode(indexPut.body));
    assertEquals(
      Object.keys(synthesized.entries).sort(),
      ["data/@org/m/legit.yaml"],
      "synthesized index must contain only the legit file",
    );
    for (
      const internal of [
        ".datastore.lock",
        ".push-queue.json",
        "data/_catalog.db",
      ]
    ) {
      assertEquals(
        synthesized.entries[internal],
        undefined,
        `internal cache file must not appear in synthesized index: ${internal}`,
      );
    }
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test D — empty bucket: brand-new bucket initializes v2 _meta.json.
Deno.test("pullIndex discovery: empty bucket initializes v2 _meta.json (fresh datastore starts shard-first)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-225-D-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const fingerprint = await (service as unknown as {
      pullIndex: (
        opts: { forceRemote: boolean },
      ) => Promise<string | null>;
    }).pullIndex({ forceRemote: true });

    assertEquals(
      fingerprint,
      null,
      "empty-bucket fallthrough must return null fingerprint",
    );
    const indexPut = mock.puts.find((p) => p.key === ".datastore-index.json");
    assertEquals(
      indexPut,
      undefined,
      "no monolithic index PutObject must fire on a genuinely empty bucket",
    );
    const state = privateState(service);
    assertExists(state.index);
    assertEquals(
      Object.keys(state.index.entries).length,
      0,
      "in-memory entries must be empty for a brand-new bucket",
    );
    // Verify _meta.json v2 was written
    const metaPut = mock.puts.find((p) => p.key === "_index/_meta.json");
    assertExists(metaPut, "empty bucket must write _meta.json for v2 init");
    const meta = JSON.parse(new TextDecoder().decode(metaPut.body));
    assertEquals(meta.version, 2, "_meta.json must be version 2");
    assertEquals(meta.commitSeq, 0, "commitSeq must start at 0");
    assertEquals(meta.partitions, [], "partitions must be empty");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: fresh empty bucket uses shard-first v2 path (no monolithic index written)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fresh-v2-" });
  try {
    const mock = createMockOciClient();
    // Local cache has a file ready to push.
    await seedFile(cachePath, "data/@org/m/id/latest", "id");
    await seedFile(cachePath, "data/@org/m/id/metadata.yaml", "kind: test\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "data/@org/m/id" });
    const pushed = await service.pushChanged();
    assertEquals(pushed, 2, "two local files should push");

    // Verify v2 path was used: _meta.json should exist with commitSeq 1
    const metaData = mock.storage.get("_index/_meta.json");
    assertExists(metaData, "_meta.json must exist after push");
    const meta = JSON.parse(new TextDecoder().decode(metaData));
    assertEquals(meta.version, 2, "_meta.json must be version 2");
    assertEquals(meta.commitSeq, 1, "commitSeq must be 1 after first push");

    // Verify NO monolithic index was written — shard-first v2 skips it.
    const monolithPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertEquals(
      monolithPuts.length,
      0,
      "fresh v2 path must NOT write monolithic .datastore-index.json",
    );

    // Verify shard files were written.
    const shardPut = mock.puts.find((p) =>
      p.key.startsWith("_index/") && p.key !== "_index/_meta.json"
    );
    assertExists(shardPut, "shard index file must be written");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("commitPush: fresh empty bucket uses shard-first v2 path", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-fresh-v2-commit-",
  });
  try {
    const mock = createMockOciClient();
    // Local cache has a file ready to push.
    await seedFile(cachePath, "data/@org/m/id/latest", "id");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "data/@org/m/id" });
    const manifest = await service.preparePush!();
    const result = await service.commitPush!(manifest);
    assertEquals(result, 1, "one file should be committed");

    // Verify v2 meta was written
    const metaData = mock.storage.get("_index/_meta.json");
    assertExists(metaData, "_meta.json must exist after commitPush");
    const meta = JSON.parse(new TextDecoder().decode(metaData));
    assertEquals(meta.version, 2, "_meta.json must be version 2");
    assert(meta.commitSeq >= 1, "commitSeq must be >= 1");

    // Verify NO monolithic index was written
    const monolithPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertEquals(
      monolithPuts.length,
      0,
      "fresh v2 commitPush must NOT write monolithic .datastore-index.json",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test E — pushChanged side benefit on an unindexed populated bucket.
Deno.test("pushChanged: against unindexed populated bucket builds a complete index (swamp-club #225 side benefit)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-225-E-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@org/m/remote-only.yaml",
      new TextEncoder().encode("remote\n"),
    );
    await seedFile(cachePath, "data/@org/m/local-only.yaml", "local\n");

    const service = new OciCacheSyncService(mock, cachePath);
    const pushed = await service.pushChanged();
    assertEquals(pushed, 1, "exactly one local file should push");

    const indexPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertExists(indexPuts.at(-1), "pushChanged must publish an index");
    const finalIndex = JSON.parse(
      new TextDecoder().decode(indexPuts.at(-1)!.body),
    );
    assertEquals(
      Object.keys(finalIndex.entries).sort(),
      [
        "data/@org/m/local-only.yaml",
        "data/@org/m/remote-only.yaml",
      ],
      "merged index must contain both the remote-discovered and local-pushed entries",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (g) push merges remote index instead of clobbering it ----------------

// Regression test for swamp-club#30: without the fix, a client whose
// local cache has fewer files than the remote index will overwrite the
// remote `.datastore-index.json` with a subset of entries on push,
// orphaning the remote data objects. Exercised in production by
// `datastore setup` on a reader-side repo, which invokes pushChanged
// against a near-empty local cache before the reader has pulled.

Deno.test("pushChanged: preserves remote index entries for files absent from local cache", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-g-" });
  try {
    const mock = createMockOciClient();

    // Remote already has 5 entries from a prior writer. None of the
    // corresponding files are present on the reader's local disk.
    const remoteEntries = {
      "data/@writer/alpha.yaml": {
        key: "data/@writer/alpha.yaml",
        size: 10,
        lastModified: new Date().toISOString(),
      },
      "data/@writer/beta.yaml": {
        key: "data/@writer/beta.yaml",
        size: 20,
        lastModified: new Date().toISOString(),
      },
      "data/@writer/gamma.yaml": {
        key: "data/@writer/gamma.yaml",
        size: 30,
        lastModified: new Date().toISOString(),
      },
      "data/@writer/delta.yaml": {
        key: "data/@writer/delta.yaml",
        size: 40,
        lastModified: new Date().toISOString(),
      },
      "data/@writer/epsilon.yaml": {
        key: "data/@writer/epsilon.yaml",
        size: 50,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));

    // Reader's local cache has exactly one new file, the kind of
    // bootstrap artifact `datastore setup` produces.
    await seedFile(cachePath, "data/@reader/new.yaml", "reader: added\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged();

    const indexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assertEquals(
      indexPuts.length,
      1,
      "index must be written back exactly once",
    );
    const pushedIndex = decodeIndex(indexPuts[0].body);
    const keys = Object.keys(pushedIndex.entries).sort();
    assertEquals(
      keys.length,
      6,
      `expected 6 entries (5 remote + 1 new local), got ${keys.length}: ${
        keys.join(", ")
      }`,
    );
    assertEquals(
      keys.includes("data/@reader/new.yaml"),
      true,
      "new local file must be added to the index",
    );
    for (const remoteKey of Object.keys(remoteEntries)) {
      assertEquals(
        keys.includes(remoteKey),
        true,
        `remote entry must be preserved: ${remoteKey}`,
      );
    }

    // The writer's data objects themselves must NOT be re-uploaded —
    // pushChanged only walks local files.
    const uploadedDataKeys = mock.puts
      .map((p) => p.key)
      .filter((k) => k !== ".datastore-index.json");
    assertEquals(
      uploadedDataKeys,
      ["data/@reader/new.yaml"],
      "only the new local file should be uploaded",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (e2) pushChanged absence-on-disk deletion (markDirty contract rule #2) --
//
// When core calls markDirty(relPath) before removing a file, the next
// pushChanged should detect the absent dirty path, issue OCI DELETEs
// for matching index entries, and remove them from the index.

/**
 * Hooks the writeback's index-lock acquisition: the walk takes the lock
 * first, the writeback's local merge second (swamp-club#5606).
 */
function onWritebackLock5606(
  service: OciCacheSyncService,
  hook: (release: () => void) => () => void,
): { index: unknown } {
  const internals = service as unknown as {
    index: unknown;
    acquireIndexLock: (...a: unknown[]) => Promise<() => void>;
  };
  const acquire = internals.acquireIndexLock.bind(service);
  let acquisitions = 0;
  internals.acquireIndexLock = async (...a: unknown[]) => {
    const release = await acquire(...a);
    return ++acquisitions === 2 ? hook(release) : release;
  };
  return internals;
}

Deno.test("pushChanged: a v1 writeback refuses an index cleared while it waited for the lock (swamp-club#5606)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-5606-cleared-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@writer/alpha.yaml": {
          key: "data/@writer/alpha.yaml",
          size: 10,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    await seedFile(cachePath, "data/@reader/new.yaml", "reader: added\n");

    const service = new OciCacheSyncService(mock, cachePath);
    // A namespace prune clears the index while the merge waits for the lock.
    const internals = onWritebackLock5606(service, (release) => {
      internals.index = null;
      return release;
    });

    await assertRejects(
      () => service.pushChanged(),
      Error,
      "index was cleared",
    );
    assertEquals(
      mock.puts.filter((p) => p.key === ".datastore-index.json").length,
      0,
      "the remote monolith is left as it was",
    );
    assertEquals(
      Object.keys(
        decodeIndex(mock.storage.get(".datastore-index.json")!).entries,
      ),
      ["data/@writer/alpha.yaml"],
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: a v1 writeback sends the index it merged, not one a peer installs after (swamp-club#5606)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-5606-copy-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@writer/alpha.yaml": {
          key: "data/@writer/alpha.yaml",
          size: 10,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    await seedFile(cachePath, "data/@reader/new.yaml", "reader: added\n");

    const service = new OciCacheSyncService(mock, cachePath);
    // A concurrent prepare installs its own index as soon as the merge lets
    // go of the lock, before the monolith PUT.
    const internals = onWritebackLock5606(service, (release) => () => {
      release();
      internals.index = {
        version: 1,
        lastPulled: new Date().toISOString(),
        entries: {},
      };
    });

    await service.pushChanged();

    const expected = ["data/@reader/new.yaml", "data/@writer/alpha.yaml"];
    const indexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assertEquals(indexPuts.length, 1, "index written back once");
    assertEquals(
      Object.keys(decodeIndex(indexPuts[0].body).entries).sort(),
      expected,
      "the remote monolith holds the merged index",
    );
    const onDisk = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-index.json")),
    ) as { entries: Record<string, unknown> };
    assertEquals(
      Object.keys(onDisk.entries).sort(),
      expected,
      "the local index holds the merged index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: a v2 writeback does not arm on an index cleared while it waited for the lock (swamp-club#5606)", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-5606-v2cleared-",
  });
  try {
    const mock = createMockOciClient();
    // t1 is remote only, so nothing may vouch that this cache holds every
    // remote entry.
    seedV2Repo(mock, {
      "config/models/t1.yaml": indexEntry("config/models/t1.yaml"),
    }, 5);
    await seedFile(cachePath, "config/models/new.yaml", "new\n");

    const service = new OciCacheSyncService(mock, cachePath);
    // A namespace prune clears the index while the commit's local half waits
    // for the lock.
    const internals = onWritebackLock5606(service, (release) => {
      internals.index = null;
      return release;
    });

    await service.pushChanged();

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.commitSeq, 6, "the remote commit landed");
    const sidecar = await requireSidecar(cachePath);
    assertEquals(
      sidecar.commitSeq,
      undefined,
      "an index holding only this push's entries must not arm the fast path",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: scoped walk deletes absent dirty path from OCI and index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-del1-" });
  try {
    const mock = createMockOciClient();

    // Remote index has two files; both exist locally initially.
    await seedFile(cachePath, "data/model/alpha/v1/raw", "alpha-content");
    await seedFile(cachePath, "data/model/alpha/v1/metadata.yaml", "meta");
    const remoteEntries = {
      "data/model/alpha/v1/raw": {
        key: "data/model/alpha/v1/raw",
        size: 13,
        lastModified: new Date().toISOString(),
      },
      "data/model/alpha/v1/metadata.yaml": {
        key: "data/model/alpha/v1/metadata.yaml",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));
    // Seed the remote objects too so deleteObject has something to remove
    mock.storage.set(
      "data/model/alpha/v1/raw",
      new TextEncoder().encode("alpha-content"),
    );
    mock.storage.set(
      "data/model/alpha/v1/metadata.yaml",
      new TextEncoder().encode("meta"),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    // Mark the directory dirty (scoped), then delete the local files.
    await service.markDirty({ relPath: "data/model/alpha/v1" });
    await Deno.remove(join(cachePath, "data/model/alpha/v1"), {
      recursive: true,
    });

    const result = await service.pushChanged();

    // Both files should have been deleted from OCI.
    assertEquals(
      mock.deletes.sort(),
      [
        "data/model/alpha/v1/metadata.yaml",
        "data/model/alpha/v1/raw",
      ],
      "absent dirty entries must be deleted from OCI",
    );

    // Index writeback should not contain the deleted entries.
    const indexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assert(indexPuts.length >= 1, "index must be written back");
    const writtenIndex = decodeIndex(indexPuts[indexPuts.length - 1].body);
    assertEquals(
      Object.keys(writtenIndex.entries).length,
      0,
      "deleted entries must be removed from the index",
    );

    // Return value includes deleted count.
    assertEquals(result, 2, "should report 2 deletions");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: bulk markDirty (no relPath) does NOT delete orphaned index entries", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-del2-" });
  try {
    const mock = createMockOciClient();

    // Remote index has two entries.
    const remoteEntries = {
      "data/model/beta/v1/raw": {
        key: "data/model/beta/v1/raw",
        size: 12,
        lastModified: new Date().toISOString(),
      },
      "data/model/beta/v1/metadata.yaml": {
        key: "data/model/beta/v1/metadata.yaml",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));
    mock.storage.set(
      "data/model/beta/v1/raw",
      new TextEncoder().encode("beta-content"),
    );
    mock.storage.set(
      "data/model/beta/v1/metadata.yaml",
      new TextEncoder().encode("meta"),
    );

    // Only metadata.yaml exists locally; raw was deleted.
    await seedFile(cachePath, "data/model/beta/v1/metadata.yaml", "meta");
    // This copy synced metadata.yaml before (swamp-club#3546).
    await seedOwnMtimes(cachePath, { "data/model/beta/v1/metadata.yaml": {} });

    const service = new OciCacheSyncService(mock, cachePath);

    // Bulk markDirty (no relPath) sets bulkInvalidated but NOT
    // dirtyPathsOverflowed. A no-path markDirty is a modification
    // signal, not a deletion signal — matching S3's semantics.
    await service.markDirty();

    const result = await service.pushChanged();

    // No deletions — orphan detection only triggers on dirty-path
    // overflow, not on a bare bulkInvalidated.
    assertEquals(
      mock.deletes.length,
      0,
      "no-relPath markDirty must not trigger orphan deletion",
    );

    assertEquals(result, 0, "should report 0 changes");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: lazy hydration guard prevents deletion of un-hydrated files", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-del3-" });
  try {
    const mock = createMockOciClient();

    // Remote index has a data/*/raw file that was never hydrated locally.
    const remoteEntries = {
      "data/model/gamma/v1/raw": {
        key: "data/model/gamma/v1/raw",
        size: 14,
        lastModified: new Date().toISOString(),
      },
      "data/model/gamma/v1/metadata.yaml": {
        key: "data/model/gamma/v1/metadata.yaml",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));
    mock.storage.set(
      "data/model/gamma/v1/raw",
      new TextEncoder().encode("gamma-content"),
    );
    mock.storage.set(
      "data/model/gamma/v1/metadata.yaml",
      new TextEncoder().encode("meta"),
    );

    // Only metadata exists locally (lazy hydration: raw was never pulled).
    await seedFile(cachePath, "data/model/gamma/v1/metadata.yaml", "meta");

    const service = new OciCacheSyncService(mock, cachePath);

    // Do a metadata-only pull first to activate lazy hydration state.
    await service.pullChanged({ metadataOnly: true });

    // Bulk markDirty to trigger the orphan scan.
    await service.markDirty();

    mock.deletes.length = 0; // Reset deletes after pull
    await service.pushChanged();

    // The lazy-skippable raw file must NOT be deleted.
    assertEquals(
      mock.deletes.length,
      0,
      "un-hydrated raw files must not be deleted when lazy pull is active",
    );

    // The remote object must still exist.
    assert(
      mock.storage.has("data/model/gamma/v1/raw"),
      "remote raw object must be preserved",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: no markDirty means no deletion (reader-side safety)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-del4-" });
  try {
    const mock = createMockOciClient();

    // Remote has entries that don't exist locally — same scenario as the
    // existing "preserves remote index entries" test. Without markDirty,
    // no deletions should occur.
    const remoteEntries = {
      "data/@writer/file1.yaml": {
        key: "data/@writer/file1.yaml",
        size: 10,
        lastModified: new Date().toISOString(),
      },
      "data/@writer/file2.yaml": {
        key: "data/@writer/file2.yaml",
        size: 20,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));

    const service = new OciCacheSyncService(mock, cachePath);

    // No markDirty — simulates reader-side repo calling pushChanged.
    await service.pushChanged();

    assertEquals(
      mock.deletes.length,
      0,
      "without markDirty, no files should be deleted",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (del5) pushChanged: partial deletion inside surviving directory ------
//
// When a dirty path points at a directory that still exists, and one file
// inside it has been deleted while others survive, the scoped walk must
// detect the orphan via index comparison and schedule it for remote
// deletion. Regression coverage for the localFilesInDir pattern ported
// from s3_cache_sync.ts.

Deno.test("pushChanged: scoped walk detects partial deletion inside surviving directory", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-del5-" });
  try {
    const mock = createMockOciClient();

    // Remote index has three files under data/model/beta/.
    await seedFile(cachePath, "data/model/beta/a.yaml", "aaa");
    await seedFile(cachePath, "data/model/beta/b.yaml", "bbb");
    await seedFile(cachePath, "data/model/beta/c.yaml", "ccc");
    const remoteEntries = {
      "data/model/beta/a.yaml": {
        key: "data/model/beta/a.yaml",
        size: 3,
        lastModified: new Date().toISOString(),
      },
      "data/model/beta/b.yaml": {
        key: "data/model/beta/b.yaml",
        size: 3,
        lastModified: new Date().toISOString(),
      },
      "data/model/beta/c.yaml": {
        key: "data/model/beta/c.yaml",
        size: 3,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(".datastore-index.json", encodeIndex(remoteEntries));
    mock.storage.set(
      "data/model/beta/a.yaml",
      new TextEncoder().encode("aaa"),
    );
    mock.storage.set(
      "data/model/beta/b.yaml",
      new TextEncoder().encode("bbb"),
    );
    mock.storage.set(
      "data/model/beta/c.yaml",
      new TextEncoder().encode("ccc"),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    // Mark the parent directory dirty, then delete ONE file.
    // The directory still exists with a.yaml and c.yaml.
    await service.markDirty({ relPath: "data/model/beta" });
    await Deno.remove(join(cachePath, "data/model/beta/b.yaml"));

    const result = await service.pushChanged();

    // b.yaml should be deleted from OCI.
    assert(
      mock.deletes.includes("data/model/beta/b.yaml"),
      `expected b.yaml in deletes, got: ${JSON.stringify(mock.deletes)}`,
    );
    // a.yaml and c.yaml should NOT be deleted.
    assert(
      !mock.deletes.includes("data/model/beta/a.yaml"),
      "a.yaml should not be deleted",
    );
    assert(
      !mock.deletes.includes("data/model/beta/c.yaml"),
      "c.yaml should not be deleted",
    );

    // Index writeback should not contain b.yaml.
    const indexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assert(indexPuts.length >= 1, "index must be written back");
    const writtenIndex = decodeIndex(indexPuts[indexPuts.length - 1].body);
    assert(
      !("data/model/beta/b.yaml" in writtenIndex.entries),
      "b.yaml must be removed from the written index",
    );

    // The deletion should be reflected in the return value.
    assert(
      typeof result === "number" && result >= 1,
      `expected at least 1 change reported, got: ${result}`,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (f) pushChanged scrubs remote zombies and is idempotent --------------

// Migration path for swamp-club#29: when the remote `.datastore-index.json`
// contains zombie `_catalog.db*` entries from a pre-fix writer, the
// first fixed client to pushChanged must fetch, scrub, and write back
// a clean index — even on a no-op push (no local files to upload). A
// subsequent push against the now-clean remote must be a no-op with
// no redundant index writeback.

Deno.test("pushChanged: scrubs remote zombies and writes back clean, second call is quiet", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-f-" });
  try {
    const mock = createMockOciClient();

    // Seed remote with a zombie-only index (the pre-fix migration state).
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/_catalog.db-wal": {
          key: "data/_catalog.db-wal",
          size: 42,
          lastModified: new Date().toISOString(),
        },
      }),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    await service.pushChanged();

    const firstIndexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assertEquals(
      firstIndexPuts.length,
      1,
      "first pushChanged must write scrubbed index despite pushed=0",
    );
    const firstPushed = decodeIndex(firstIndexPuts[0].body);
    assertEquals(
      Object.keys(firstPushed.entries).length,
      0,
      "scrubbed index must contain no zombie entries",
    );

    await service.pushChanged();

    const secondIndexPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assertEquals(
      secondIndexPuts.length,
      1,
      "second pushChanged must NOT rewrite — remote already clean, flag reset",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (h) pushChanged aborts on transient remote fetch errors --------------

// Since swamp-club#30, pushChanged force-fetches the remote index on
// every call. That means any non-NotFound error from the fetch (5xx,
// auth failure, network timeout) must propagate — otherwise a
// transient blip would leave us with an empty in-memory index, which
// the subsequent writeback would push to the remote and silently wipe
// the real index.

Deno.test("pushChanged: propagates non-NotFound remote errors and skips writeback", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-h-" });
  try {
    const puts: PutCall[] = [];
    const mock = {
      putObject(
        key: string,
        body: Uint8Array,
      ): Promise<{ etag: string }> {
        puts.push({ key, body });
        return Promise.resolve({ etag: "1" });
      },
      getObject(
        _key: string,
      ): Promise<{ data: Uint8Array; etag?: string }> {
        // Simulate a transient 5xx: generic Error, NOT a NotFoundError.
        return Promise.reject(new Error("500 Internal Server Error"));
      },
      preflightCredentials(): Promise<void> {
        return Promise.resolve();
      },
    } as unknown as OciClient;

    await seedFile(cachePath, "data/@m/payload.yaml", "data\n");

    const service = new OciCacheSyncService(mock, cachePath);

    await assertRejects(
      () => service.pushChanged(),
      Error,
      "500",
      "pushChanged must propagate non-NotFound remote errors",
    );

    assertEquals(
      puts.length,
      0,
      "no putObject calls allowed — a failed remote fetch must not trigger a writeback that could wipe the real remote index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ============================================================================
// Fast-path test block (1)–(9) — ref lab/166.
//
// OCI fingerprint is the remote index's `etag` string instead of
// an S3-style ETag. Design differences from s3's (1)-(9) block:
//   - No `normalizeETag` helper equivalent — etag is a plain
//     int64 string with no wire quirks.
//   - Test (6) swaps s3's "multipart ETag bypasses fast path" case for
//     "empty-string etag bypasses fast path" — OCI never returns
//     multipart-style fingerprints because etag is unique per
//     write regardless of upload method.
// ============================================================================

// -- (1) sidecar walker-exclusion guardrail -------------------------------

Deno.test("isInternalCacheFile: excludes the sync-state sidecar", () => {
  assertEquals(isInternalCacheFile(".datastore-sync-state.json"), true);
  assertEquals(isInternalCacheFile("regular/file.yaml"), false);
});

Deno.test("isInternalCacheFile: excludes per-target FileLock files at any depth", () => {
  // Data tier writes per-target locks at `data/<kind>/<type>/<id>/.lock`.
  // Without this exclusion, `discoverIndexFromBucket` captures transient
  // `.lock` files into the synthesized index, the lock subsystem deletes
  // them on release, and a fresh reader 404s on the missing object during
  // setup hydration.
  assertEquals(
    isInternalCacheFile(
      "data/command/shell/c19f88eb-de4f-4227-ade7-8162aec3d6a6/.lock",
    ),
    true,
  );
  assertEquals(isInternalCacheFile("data/@m/.lock"), true);
  assertEquals(isInternalCacheFile(".datastore.lock"), true);
  assertEquals(isInternalCacheFile("data/@m/.locked.yaml"), false);
  assertEquals(isInternalCacheFile("data/@m/lock"), false);
});

Deno.test("isInternalCacheFile: excludes .namespace.json at any depth", () => {
  assertEquals(isInternalCacheFile(".namespace.json"), true);
  assertEquals(isInternalCacheFile("infra/.namespace.json"), true);
  assertEquals(isInternalCacheFile("namespace.json"), false);
});

// -- (2) post-verified pullChanged short-circuits with zero index GETs ----

Deno.test("pullChanged: post-verified second call hits fast path with zero index GETs", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast2-" });
  try {
    const mock = createMockOciClient();
    // Seed a remote index + local index so the first pull marks clean.
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    // Priming pull — slow-path, writes the sidecar.
    await service.pullChanged();

    // Reset call ledgers; second pull must fast-path.
    mock.gets.length = 0;
    mock.heads.length = 0;

    const result = await service.pullChanged();

    assertEquals(result, 0, "fast path should return 0 pulled");
    assertEquals(
      mock.gets.filter((k) => k === ".datastore-index.json").length,
      0,
      "no index GET on fast-path hit — only the sidecar HEAD fires",
    );
    assertEquals(
      mock.heads.length,
      1,
      "exactly one HEAD of the index during the fast-path probe",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (3) post-verified pushChanged short-circuits with zero walk ----------

Deno.test("pushChanged: post-verified second call hits fast path with zero index GETs", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast3-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    // Priming sync populates the sidecar (pull then push slow-path).
    await service.pullChanged();
    await service.pushChanged();

    mock.gets.length = 0;
    mock.heads.length = 0;
    mock.puts.length = 0;

    const result = await service.pushChanged();

    assertEquals(result, 0, "fast path should return 0 pushed");
    assertEquals(
      mock.gets.filter((k) => k === ".datastore-index.json").length,
      0,
      "no index GET on fast-path hit",
    );
    assertEquals(
      mock.puts.length,
      0,
      "no putObject calls on fast-path hit — nothing walked, nothing written",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (4) corrupt sidecar falls through, never throws ----------------------

Deno.test("pullChanged: corrupt sidecar (bad JSON / wrong version / missing fields) falls through to slow path", async () => {
  const corruptCases = [
    "not valid json{",
    JSON.stringify({
      version: 999,
      remoteIndexEtag: "1",
      lastVerifiedAt: "2026-01-01T00:00:00Z",
      localDirty: false,
    }),
    JSON.stringify({ version: 1 /* missing fields */ }),
  ];
  for (const [i, corrupt] of corruptCases.entries()) {
    const cachePath = await Deno.makeTempDir({ prefix: `ocisync-fast4-${i}-` });
    try {
      const mock = createMockOciClient();
      await mock.putObject(".datastore-index.json", encodeIndex({}));
      await Deno.mkdir(cachePath, { recursive: true });
      await Deno.writeTextFile(
        join(cachePath, ".datastore-sync-state.json"),
        corrupt,
      );

      const service = new OciCacheSyncService(mock, cachePath);

      // Must NOT throw. Must fall through to slow path — which GETs
      // the remote index (populating mock.gets).
      await service.pullChanged();

      assert(
        mock.gets.some((k) => k === ".datastore-index.json"),
        `corrupt sidecar case ${i} must fall through to slow-path index GET`,
      );
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  }
});

// -- (5) remote etag change bypasses short-circuit ------------------

Deno.test("pullChanged: remote index etag change bypasses fast path", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast5-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged();

    // Bump the remote etag — simulates another writer pushing
    // an updated index between our syncs.
    mock.etagOverrides.set(".datastore-index.json", "999");

    mock.gets.length = 0;
    mock.heads.length = 0;

    await service.pullChanged();

    // Fast-path probe HEADs (etag mismatch), then slow path
    // GETs the remote index.
    assert(
      mock.gets.some((k) => k === ".datastore-index.json"),
      "etag mismatch must bypass fast path and slow-path GET the index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// pullChanged's slow path must force a remote pullIndex, not trust the
// 60-second TTL local-mtime cache. The cache check only fires when the
// in-memory `this.index` is null (i.e. a fresh process), so the bug
// only manifests across process boundaries: process A pulls + writes
// the local index file (fresh mtime), exits; process B's fresh
// service starts, sees fast-path miss because remote etag has
// moved on, drops to slow path — and without `forceRemote` would walk
// the still-fresh-by-mtime local index file (process A's view) and
// find toPull=0. Result: "Pulled 0 files" while another writer's data
// sits unpulled on remote. swamp-club#1225 writer1↔writer2 path.
Deno.test("pullChanged: slow path force-fetches the remote index even when a previous process's local index is mtime-fresh", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-pull-force-",
  });
  try {
    const mock = createMockOciClient();

    // Seed initial remote: gen=1, one entry.
    mock.etagOverrides.set(".datastore-index.json", "1");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/a.yaml": {
          key: "data/@m/a.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
          localMtime: new Date(0).toISOString(),
        },
      }),
    );
    mock.storage.set("data/@m/a.yaml", new TextEncoder().encode("hello"));

    // Process A: pull and exit. Writes the local index file.
    const serviceA = new OciCacheSyncService(mock, cachePath);
    await serviceA.pullChanged();

    // Simulate another writer pushing in the meantime: bump etag,
    // add a new entry and its file. Process A would not see this; only
    // process B's pullChanged should.
    mock.etagOverrides.set(".datastore-index.json", "2");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/a.yaml": {
          key: "data/@m/a.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
          localMtime: new Date(0).toISOString(),
        },
        "data/@m/b.yaml": {
          key: "data/@m/b.yaml",
          size: 7,
          lastModified: new Date().toISOString(),
          localMtime: new Date(0).toISOString(),
        },
      }),
    );
    mock.storage.set("data/@m/b.yaml", new TextEncoder().encode("goodbye"));

    mock.gets.length = 0;
    mock.heads.length = 0;

    // Process B: fresh service instance, same cache dir. `this.index`
    // is null, the local index file is mtime-fresh — without
    // `forceRemote`, this would cache-hit and walk the stale view.
    const serviceB = new OciCacheSyncService(mock, cachePath);
    const pulled = await serviceB.pullChanged();
    assertEquals(
      pulled,
      1,
      "must download the new remote-only entry — pre-fix this returned 0 because slow path used a stale TTL-cached local index",
    );
    assert(
      mock.gets.includes(".datastore-index.json"),
      "slow path must force-fetch the remote index, not trust local TTL cache",
    );
    assert(
      mock.gets.includes("data/@m/b.yaml"),
      "the previously-missing remote file must be fetched",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (6) empty/zero etag bypasses fast path -------------------------
//
// OCI-specific: the S3 equivalent test checks multipart-shaped ETag
// bypass. OCI etag is always unique per write (no multipart
// variant), so the analogous unusable-fingerprint case is an
// empty-string or "0" etag — values `tryFastPull*` rejects
// explicitly. This pins the defensive check so a future implementer
// doesn't "simplify" it out.

Deno.test("pullChanged: empty-string etag bypasses fast path", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast6-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged();

    mock.etagOverrides.set(".datastore-index.json", "");

    mock.gets.length = 0;
    await service.pullChanged();

    assert(
      mock.gets.some((k) => k === ".datastore-index.json"),
      "empty etag must bypass fast path and slow-path GET the index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (7) local file mutation forces real push work -----------------------

Deno.test("pushChanged: local file mutation since last sync forces real push work", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast7-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged();
    await service.pushChanged();

    // pushFile marks localDirty. Call it directly to simulate a
    // cache-writer that goes through the proper path.
    mock.puts.length = 0;
    await seedFile(cachePath, "data/new/file.yaml", "fresh\n");
    await service.pushFile("data/new/file.yaml");

    // Next pushChanged — localDirty was set by pushFile, so fast path
    // must miss and slow-path walk.
    mock.gets.length = 0;
    await service.pushChanged();

    assert(
      mock.gets.some((k) => k === ".datastore-index.json"),
      "localDirty=true must force slow-path index fetch",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (8) AbortSignal cancellation propagates -----------------------------

Deno.test("pullChanged / pushChanged: AbortSignal cancellation propagates", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast8-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    // Reset ledgers so the seed putObject doesn't count against
    // "zero real calls leak after abort".
    mock.puts.length = 0;
    mock.gets.length = 0;
    mock.heads.length = 0;

    const controller = new AbortController();
    controller.abort();

    await assertRejects(
      () => service.pullChanged({ signal: controller.signal }),
      DOMException,
      undefined,
      "pullChanged must reject with AbortError when signal is pre-aborted",
    );
    await assertRejects(
      () => service.pushChanged({ signal: controller.signal }),
      DOMException,
      undefined,
      "pushChanged must reject with AbortError when signal is pre-aborted",
    );

    assertEquals(
      mock.gets.filter((k) => k === ".datastore-index.json").length,
      0,
      "no GETs after abort",
    );
    assertEquals(mock.puts.length, 0, "no PUTs after abort");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- (9) guardrail: direct cache writes without markDirty bypass tracking --
//
// CONTRACT: external writers into the cache directory (e.g.
// swamp-core's repository layer using atomicWriteFile) MUST call
// `markDirty()` on the sync service. Internal writes through
// `pushFile` flip `localDirty: true` automatically. A direct
// `Deno.writeFile` into the cache WITHOUT `markDirty` is a contract
// violation: the sidecar won't see it, and the next `pushChanged`
// fast-paths past the change. See the companion
// "markDirty: flips sidecar localDirty..." test for the recovery
// path.
//
// This test pins the failure mode when `markDirty` is forgotten so
// the footgun is explicit. Loosening it (e.g. walking on every push
// to re-confirm) would defeat the fast-path's whole purpose.

Deno.test("pushChanged: direct Deno.writeFile bypasses localDirty tracking (contract)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fast9-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    // Clean baseline.
    await service.pullChanged();
    await service.pushChanged();

    // Direct write — bypasses pushFile, so localDirty stays false.
    await seedFile(cachePath, "data/@m/sneaky.yaml", "sneaky\n");

    mock.puts.length = 0;
    mock.gets.length = 0;
    await service.pushChanged();

    // Fast path hit — sneaky.yaml never uploaded. This is the
    // documented contract (see S3 #105 precedent). If you broke
    // this test by adding a new cache writer, teach that writer to
    // flip the sidecar (or call markLocalDirty) instead of removing
    // the assertion.
    assertEquals(
      mock.puts.length,
      0,
      "fast path skipped the direct write — documented contract, not a bug",
    );
    assertEquals(
      mock.gets.filter((k) => k === ".datastore-index.json").length,
      0,
      "fast path also skipped the index force-fetch",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ============================================================================
// DEF-2 unit block — retry + classification + batch failure message.
// Ref lab/166 (S3 #102 mirror for OCI).
// ============================================================================

function makeOciErr(status: number | null): OciOperationError {
  return new OciOperationError(`simulated ${status ?? "transport"}`, {
    name: "OciOperationError",
    httpStatusCode: status,
    code: undefined,
    bodyPreview: undefined,
    requestId: undefined,
  });
}

Deno.test("isRetryableError: 5xx and 429 are retryable, 4xx is not", () => {
  assertEquals(isRetryableError(makeOciErr(500)), true);
  assertEquals(isRetryableError(makeOciErr(502)), true);
  assertEquals(isRetryableError(makeOciErr(503)), true);
  assertEquals(isRetryableError(makeOciErr(429)), true);
  // transport-level (no HTTP status) retryable
  assertEquals(isRetryableError(makeOciErr(null)), true);
  // 4xx non-429 → not retryable
  assertEquals(isRetryableError(makeOciErr(400)), false);
  assertEquals(isRetryableError(makeOciErr(401)), false);
  assertEquals(isRetryableError(makeOciErr(403)), false);
  assertEquals(isRetryableError(makeOciErr(404)), false);
});

Deno.test("isRetryableError: TimeoutError retryable, AbortError + narrow types not", () => {
  const timeout = new Error("t");
  timeout.name = "TimeoutError";
  const abort = new Error("a");
  abort.name = "AbortError";
  assertEquals(isRetryableError(timeout), true);
  assertEquals(isRetryableError(abort), false);
  assertEquals(isRetryableError(new NotFoundError("nf")), false);
  assertEquals(isRetryableError(new PreconditionFailedError("pf")), false);
});

Deno.test("retryWithBackoff: succeeds after transient 503", async () => {
  let calls = 0;
  const result = await retryWithBackoff(
    () => {
      calls++;
      if (calls === 1) return Promise.reject(makeOciErr(503));
      return Promise.resolve("ok");
    },
    { baseDelayMs: 5 },
  );
  assertEquals(result, "ok");
  assertEquals(calls, 2);
});

Deno.test("retryWithBackoff: does NOT retry non-retryable (403)", async () => {
  let calls = 0;
  await assertRejects(
    () =>
      retryWithBackoff(
        () => {
          calls++;
          return Promise.reject(makeOciErr(403));
        },
        { baseDelayMs: 5 },
      ),
    OciOperationError,
  );
  assertEquals(calls, 1, "403 is terminal, no retries");
});

Deno.test("retryWithBackoff: exhausts maxAttempts then rethrows", async () => {
  let calls = 0;
  await assertRejects(
    () =>
      retryWithBackoff(
        () => {
          calls++;
          return Promise.reject(makeOciErr(500));
        },
        { baseDelayMs: 5, maxAttempts: 3 },
      ),
    OciOperationError,
  );
  assertEquals(calls, 3);
});

Deno.test("retryWithBackoff: signal abort during backoff wakes sleep with AbortError", async () => {
  const controller = new AbortController();
  let calls = 0;
  const promise = retryWithBackoff(
    () => {
      calls++;
      return Promise.reject(makeOciErr(503));
    },
    { baseDelayMs: 5_000, signal: controller.signal },
  );
  // Let one call fire, then abort. The backoff sleep should wake.
  await new Promise((r) => setTimeout(r, 50));
  controller.abort();
  await assertRejects(() => promise, DOMException);
  assertEquals(calls, 1, "abort fires during backoff, not during next op");
});

// --- batch failure message includes underlying error details --------------

Deno.test("pushChanged: batch failure message includes underlying error details", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-def2-batch-",
  });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));

    // Inject per-key failures via the mock's putFailures hook so the
    // test exercises distinct error reasons (auth, server, transport)
    // in the batch-failure message without resorting to method
    // reassignment.
    mock.putFailures.set("data/a.yaml", makeOciErr(403)); // auth
    mock.putFailures.set("data/b.yaml", makeOciErr(500)); // server
    mock.putFailures.set("data/c.yaml", makeOciErr(null)); // transport
    mock.putFailures.set("data/d.yaml", makeOciErr(null)); // transport

    await seedFile(cachePath, "data/a.yaml", "a");
    await seedFile(cachePath, "data/b.yaml", "b");
    await seedFile(cachePath, "data/c.yaml", "c");
    await seedFile(cachePath, "data/d.yaml", "d");

    const service = new OciCacheSyncService(mock, cachePath);
    const err = await assertRejects(
      () => service.pushChanged(),
      Error,
    );

    assertStringIncludes(err.message, "Failed to push 4 file(s) to OCI");
    // First 3 of 4 failures are surfaced with underlying messages,
    // the 4th rolls up to "... and 1 more". Walk order isn't stable
    // across filesystems, so count inline failures rather than
    // asserting a specific subset.
    const inlineFailures = ["a", "b", "c", "d"].filter((n) =>
      err.message.includes(`data/${n}.yaml:`)
    );
    assertEquals(
      inlineFailures.length,
      3,
      `first 3 failures should appear inline, got ${inlineFailures.join(",")}`,
    );
    assertStringIncludes(err.message, "... and 1 more");
    // Distinct underlying reasons all represented across the message.
    assertStringIncludes(err.message, "simulated");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ============================================================================
// DEF-2 integration block — retry against a programmable HTTP server.
// Drives the real OciClient through Deno.serve so wire-level retry
// behavior (503/429/403/timeout) is exercised end-to-end. Ref lab/166,
// mirrors S3 #102 integration layout.
// ============================================================================

/**
 * Spin up a local HTTP server for integration tests and return its
 * base URL + shutdown handle. Same pattern as oci_client_test.ts.
 */
function startIntegrationServer(
  handler: (req: Request) => Response | Promise<Response>,
): { url: string; shutdown: () => Promise<void> } {
  const ac = new AbortController();
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", signal: ac.signal, onListen() {} },
    handler,
  );
  const addr = server.addr;
  const url = `http://127.0.0.1:${addr.port}`;
  return {
    url,
    shutdown: async () => {
      ac.abort();
      try {
        await server.finished;
      } catch {
        // expected on shutdown
      }
    },
  };
}

// The OCI client uses fetch() which keeps TCP connections alive in the
// global HTTP agent, which trips Deno's resource leak detection.
// sanitizeResources: false is safe here because those connections are
// reclaimed when the runtime tears down between test runs.

Deno.test({
  name: "DEF-2 integration: 503-then-200 pullFile retries and succeeds",
  sanitizeResources: false,
  fn: async () => {
    let calls = 0;
    const { url, shutdown } = startIntegrationServer(() => {
      calls++;
      if (calls === 1) return new Response("unavailable", { status: 503 });
      return new Response(new Uint8Array([1, 2, 3]), { status: 200 });
    });
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-int503-" });
    try {
      const client = new OciClient({
        bucket: "b",
        namespace: "testns",
        endpoint: url,
        defaultRequestTimeoutMs: 2000,
      }, null);
      // Bypass retryWithBackoff's production delays — 5ms base suffices.
      const originalRetry = retryWithBackoff;
      // pullFile invokes retryWithBackoff internally; force fast backoff
      // by monkey-patching the module-level default via a dedicated
      // assertion path — simpler: pullFile is `await retryWithBackoff(...)`
      // with no config override, so we instead verify behavior via
      // calling retryWithBackoff directly with fast delays.
      const { data } = await originalRetry(
        () => client.getObject("obj"),
        { baseDelayMs: 5 },
      );
      assertEquals(Array.from(data), [1, 2, 3]);
      assertEquals(calls, 2, "first attempt 503, second 200");
    } finally {
      await shutdown();
      await Deno.remove(cachePath, { recursive: true });
    }
  },
});

Deno.test({
  name:
    "DEF-2 integration: 429 retries (no Retry-After honored, matches S3 #102)",
  sanitizeResources: false,
  fn: async () => {
    let calls = 0;
    const { url, shutdown } = startIntegrationServer(() => {
      calls++;
      if (calls === 1) {
        return new Response("rate limited", {
          status: 429,
          headers: { "Retry-After": "60" }, // deliberately ignored
        });
      }
      return new Response(new Uint8Array([0]), { status: 200 });
    });
    try {
      const client = new OciClient({
        bucket: "b",
        namespace: "testns",
        endpoint: url,
      }, null);
      const { data } = await retryWithBackoff(
        () => client.getObject("obj"),
        { baseDelayMs: 5 },
      );
      assertEquals(data.length, 1);
      assertEquals(calls, 2, "429 retried to success despite Retry-After");
    } finally {
      await shutdown();
    }
  },
});

Deno.test({
  name:
    "DEF-2 integration: 403 throws immediately with credential hint, no retry",
  sanitizeResources: false,
  fn: async () => {
    let calls = 0;
    const { url, shutdown } = startIntegrationServer(() => {
      calls++;
      return new Response(
        JSON.stringify({
          error: {
            code: 403,
            errors: [{ reason: "authError", message: "forbidden" }],
          },
        }),
        { status: 403, headers: { "Content-Type": "application/json" } },
      );
    });
    try {
      const client = new OciClient({
        bucket: "b",
        namespace: "testns",
        endpoint: url,
      }, null);
      const err = await assertRejects(
        () =>
          retryWithBackoff(() => client.getObject("obj"), { baseDelayMs: 5 }),
        OciOperationError,
      );
      assertEquals(err.httpStatusCode, 403);
      // Issue #226: 403 now leads with the swamp-flavoured credentials-rejected
      // hint instead of the old generic "check OCI credentials" message.
      assertStringIncludes(
        err.message,
        "Datastore credentials rejected by OCI",
      );
      assertEquals(calls, 1, "403 is terminal — no retries");
    } finally {
      await shutdown();
    }
  },
});

Deno.test({
  name:
    "DEF-2 integration: TimeoutError retries, exhausts budget, surfaces timeout",
  sanitizeResources: false,
  fn: async () => {
    let calls = 0;
    const { url, shutdown } = startIntegrationServer(() => {
      calls++;
      // Never resolves — stalled socket simulation.
      return new Promise<Response>(() => {});
    });
    try {
      const client = new OciClient({
        bucket: "b",
        namespace: "testns",
        endpoint: url,
        defaultRequestTimeoutMs: 100,
      }, null);
      const err = await assertRejects(
        () =>
          retryWithBackoff(() => client.getObject("obj"), {
            baseDelayMs: 5,
            maxAttempts: 3,
          }),
        OciOperationError,
      );
      assertEquals(err.name, "TimeoutError");
      assertStringIncludes(err.message, "timed out after 100ms");
      assertEquals(calls, 3, "timeout retried until budget exhausted");
    } finally {
      await shutdown();
    }
  },
});

// ============================================================================
// markDirty() contract — ref lab/166 follow-up.
//
// The fast-path short-circuit depends on a `localDirty` flag in the
// sidecar. That flag is only flipped by `pushFile` internally OR by
// `markDirty()` from the outside. swamp-core writes directly to the
// cache via atomicWriteFile, bypassing `pushFile` — so it MUST call
// `markDirty()` before (or immediately after) each write, otherwise
// the next `pushChanged` fast-paths past the write and the data is
// silently missed on upload.
// ============================================================================

Deno.test("markDirty: flips sidecar localDirty and forces slow-path on next pushChanged", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-markdirty-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    // Priming sync populates the sidecar clean.
    await service.pullChanged();
    await service.pushChanged();

    // Simulate swamp-core writing directly to the cache AND
    // honoring the new contract by calling markDirty afterwards.
    await seedFile(cachePath, "data/external-writer.yaml", "external\n");
    await service.markDirty();

    // Reset call ledgers — next pushChanged must slow-path and
    // actually walk the cache, finding the new file.
    mock.puts.length = 0;
    mock.gets.length = 0;

    await service.pushChanged();

    assert(
      mock.puts.some((p) => p.key === "data/external-writer.yaml"),
      "markDirty must force the next pushChanged to walk and upload the externally-written file",
    );
    assert(
      mock.gets.some((k) => k === ".datastore-index.json"),
      "fast-path must not hit after markDirty — forceRemote index fetch expected",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("markDirty: is idempotent — repeated calls don't thrash the sidecar", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-markdirty-idem-",
  });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged();
    await service.pushChanged();
    await service.markDirty();

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const mtimeAfterFirst = (await Deno.stat(sidecarPath)).mtime;
    assertExists(mtimeAfterFirst);

    // Repeated markDirty should NOT rewrite the sidecar when it's
    // already dirty. The early-return in markDirty (no-op when
    // `localDirty: true` is already recorded) means no new mtime.
    await new Promise((r) => setTimeout(r, 20));
    await service.markDirty();
    await service.markDirty();

    const mtimeAfterRepeats = (await Deno.stat(sidecarPath)).mtime;
    assertExists(mtimeAfterRepeats);
    assertEquals(
      mtimeAfterRepeats.getTime(),
      mtimeAfterFirst.getTime(),
      "idempotent markDirty must not rewrite the sidecar",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// =========================================================================
// swamp-club #168: fast-path sidecar TOCTOU regression tests (OCI mirror)
//
// Same race shape as the S3 suite: concurrent writer B bumps the remote
// index etag between A's index GET and A's sidecar write. Before
// the fix, `markSynced` observed B's etag via a post-walk
// `getMetadata` and sidecar recorded B's value, causing A's next
// fast-path sync to mask B's file. After the fix, sidecar records the
// etag captured from A's GET response — the one A walked against.
//
// Microtask-bump ordering is the same as the S3 suite: the wrapped
// mock attaches `p.then(bump)` BEFORE the caller's `await`
// continuation, so bump runs first in the microtask queue. Any
// refactor that moves bump-attachment to a macrotask (setTimeout)
// loses the race simulation — keep this invariant when editing.
// =========================================================================

Deno.test("pullChanged: records etag from pullIndex GET, not post-walk getMetadata (swamp-club #168)", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-toctou-pull-",
  });
  try {
    const mock = createMockOciClient();
    mock.etagOverrides.set(".datastore-index.json", "5");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/ok.yaml": {
          key: "data/@m/ok.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    mock.storage.set("data/@m/ok.yaml", new TextEncoder().encode("hello"));
    await seedFile(cachePath, "data/@m/ok.yaml", "hello");

    // Race simulation: bump etag to 999 in a microtask scheduled
    // from the index GET's resolution — fires between pullIndex's
    // getObject resolving and the post-walk markSynced call.
    const origGet = mock.getObject.bind(mock);
    mock.getObject = ((key: string, signal?: AbortSignal) => {
      const p = origGet(key, signal);
      if (key === ".datastore-index.json") {
        p.then(() => {
          // B's push: new file, bumped etag.
          mock.etagOverrides.set(".datastore-index.json", "999");
          mock.storage.set(
            ".datastore-index.json",
            encodeIndex({
              "data/@m/ok.yaml": {
                key: "data/@m/ok.yaml",
                size: 5,
                lastModified: new Date().toISOString(),
              },
              "data/@m/new.yaml": {
                key: "data/@m/new.yaml",
                size: 3,
                lastModified: new Date().toISOString(),
              },
            }),
          );
          mock.storage.set("data/@m/new.yaml", new TextEncoder().encode("new"));
        });
      }
      return p;
    }) as typeof mock.getObject;

    const service = new OciCacheSyncService(mock, cachePath);
    const pulled = await service.pullChanged();
    assertEquals(pulled, 0, "walk should see zero diff against etag 5");

    // The fix records "5" (the etag we actually verified
    // against), not "999" (the post-walk getMetadata value the old
    // buggy code would have observed after B's push landed).
    const sidecarText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const sidecar = JSON.parse(sidecarText);
    assertEquals(
      sidecar.remoteIndexEtag,
      "5",
      "sidecar must record the etag from pullIndex GET, NOT a racy post-walk getMetadata",
    );

    // Invariant: the fix removes the post-walk getMetadata entirely.
    // On a first pullChanged (no pre-existing sidecar), the fast-path
    // probe returns null at the "no sidecar" check without
    // getMetadata'ing, so zero getMetadata calls on the index are
    // expected. If this assertion ever fails, a future maintainer
    // likely re-added the TOCTOU metadata call.
    assertEquals(
      mock.heads.filter((k) => k === ".datastore-index.json").length,
      0,
      "no post-walk getMetadata on index — TOCTOU fix removes it",
    );

    // On the second sync, the fast-path probe getMetadata's remote
    // (999), compares to sidecar (5), and correctly bails to the slow
    // path. The slow path walks and pulls B's new file. Without the
    // fix, sidecar would be 999 and this sync would return 0, masking
    // B's file.
    mock.gets.length = 0;
    mock.heads.length = 0;
    const secondResult = await service.pullChanged();
    assertEquals(
      secondResult,
      1,
      "second pullChanged must slow-path and pull B's file, not mask it",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club #1225: pushChanged's no-writeback branch must not mark the
// sidecar clean. The slow walk only checks each LOCAL file against the
// remote index — remote-only entries are never visited, so `pushed === 0`
// is consistent with "local is missing N files that remote has." Marking
// the sidecar clean here lets the next pullChanged fast-path past
// unfetched files (silent data loss for any reader running
// `datastore setup` against a non-empty bucket). The earlier swamp-club
// #168 TOCTOU concern is preserved: there is still no post-walk
// getMetadata on the index in this branch — the branch simply does no
// sidecar work at all now.
Deno.test("pushChanged no-writeback: does NOT mark the sidecar clean when nothing was pushed (swamp-club #1225)", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1225-push-",
  });
  try {
    const mock = createMockOciClient();
    // Remote has TWO files; local cache has only one of them. This is
    // the second-repo `datastore setup` scenario from production. The
    // walker sees zero LOCAL-only diffs (nothing to push), but the
    // local cache is missing `data/@m/remote-only.yaml` and must NOT
    // be recorded as in-sync.
    mock.etagOverrides.set(".datastore-index.json", "5");
    const existingMtime = new Date(0);
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/ok.yaml": {
          key: "data/@m/ok.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
          localMtime: existingMtime.toISOString(),
        },
        "data/@m/remote-only.yaml": {
          key: "data/@m/remote-only.yaml",
          size: 11,
          lastModified: new Date().toISOString(),
          localMtime: existingMtime.toISOString(),
        },
      }),
    );
    mock.storage.set("data/@m/ok.yaml", new TextEncoder().encode("hello"));
    mock.storage.set(
      "data/@m/remote-only.yaml",
      new TextEncoder().encode("remote-only"),
    );
    await seedFile(cachePath, "data/@m/ok.yaml", "hello");
    await Deno.utime(
      join(cachePath, "data/@m/ok.yaml"),
      existingMtime,
      existingMtime,
    );

    // This copy synced these before: only its own record, not the
    // index's localMtime, vouches that they are unchanged (swamp-club#3546).
    await seedOwnMtimes(cachePath, { "data/@m/ok.yaml": {} });

    const service = new OciCacheSyncService(mock, cachePath);
    const pushed = await service.pushChanged();
    assertEquals(
      pushed,
      0,
      "walker sees no local-only files, so nothing to push",
    );

    // Regression pin: the sidecar must NOT exist (or at minimum must
    // not record a clean baseline). A fast-path-eligible sidecar here
    // would let the next pullChanged skip downloading `remote-only.yaml`.
    let sidecarExists = true;
    try {
      await Deno.stat(join(cachePath, ".datastore-sync-state.json"));
    } catch (err) {
      if (err instanceof Deno.errors.NotFound) sidecarExists = false;
      else throw err;
    }
    assertEquals(
      sidecarExists,
      false,
      "no-writeback branch must not write the sidecar — `pushed === 0` does not prove local matches remote",
    );

    // The TOCTOU fix from swamp-club #168 is preserved: no post-walk
    // getMetadata on the index in the no-writeback path.
    assertEquals(
      mock.heads.filter((k) => k === ".datastore-index.json").length,
      0,
      "no post-walk getMetadata on index in no-writeback path",
    );

    // Symmetric positive: a subsequent pullChanged must do real work
    // and download the missing remote file rather than fast-pathing.
    const pulled = await service.pullChanged();
    assertEquals(
      pulled,
      1,
      "pullChanged must download remote-only.yaml — the sidecar wasn't falsely marked clean",
    );
    assert(
      mock.gets.includes("data/@m/remote-only.yaml"),
      "the previously-missing remote file must be fetched",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club #1225 recovery counterpart: when local cache fully matches
// the remote index and the sidecar was wiped (e.g. an upgrade migration
// removed it), the next pushChanged must re-establish the clean baseline
// so subsequent fast-path syncs work. The verify-and-mark gate in the
// no-writeback branch makes this safe — local-matches-remote is positive
// evidence, distinct from the data-loss case above where local was
// missing a remote entry.
Deno.test("pushChanged no-writeback: regenerates sidecar when local fully matches remote (swamp-club #1225 recovery)", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1225-recovery-",
  });
  try {
    const mock = createMockOciClient();
    mock.etagOverrides.set(".datastore-index.json", "7");
    const existingMtime = new Date(0);
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/a.yaml": {
          key: "data/@m/a.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
          localMtime: existingMtime.toISOString(),
        },
        "data/@m/b.yaml": {
          key: "data/@m/b.yaml",
          size: 7,
          lastModified: new Date().toISOString(),
          localMtime: existingMtime.toISOString(),
        },
      }),
    );
    mock.storage.set("data/@m/a.yaml", new TextEncoder().encode("hello"));
    mock.storage.set("data/@m/b.yaml", new TextEncoder().encode("goodbye"));
    // Local has BOTH files at matching size — the legitimate recovery
    // case. A prior pull populated the cache; the sidecar was wiped.
    await seedFile(cachePath, "data/@m/a.yaml", "hello");
    await seedFile(cachePath, "data/@m/b.yaml", "goodbye");
    await Deno.utime(
      join(cachePath, "data/@m/a.yaml"),
      existingMtime,
      existingMtime,
    );
    await Deno.utime(
      join(cachePath, "data/@m/b.yaml"),
      existingMtime,
      existingMtime,
    );

    // This copy synced these before: only its own record, not the
    // index's localMtime, vouches that they are unchanged (swamp-club#3546).
    await seedOwnMtimes(cachePath, {
      "data/@m/a.yaml": {},
      "data/@m/b.yaml": {},
    });

    const service = new OciCacheSyncService(mock, cachePath);
    const pushed = await service.pushChanged();
    assertEquals(pushed, 0, "no local-only files — nothing to push");

    // Sidecar must be regenerated because local cache provably matches
    // the remote index of etag 7.
    const sidecarText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const sidecar = JSON.parse(sidecarText);
    assertEquals(sidecar.localDirty, false);
    assertEquals(
      sidecar.remoteIndexEtag,
      "7",
      "sidecar must record the etag we walked against",
    );

    // No remote writeback — etag of the index must be untouched.
    assertEquals(
      mock.puts.filter((p) => p.key === ".datastore-index.json").length,
      0,
      "recovery push must not rewrite the remote index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club #1225 writeback variant: when pushChanged uploads at least
// one file (writeback branch fires) but the remote index already contains
// entries the local cache doesn't have, the merged index we write back
// describes "everything remote had + everything we just pushed" — local
// only has "what we just pushed". Marking the sidecar clean against that
// merged index lies the same way the no-writeback bug did. Verify-and-
// mark must apply in this branch too.
//
// This is the production fresh-reader path: `swamp datastore setup`
// migrates 1 local file, that file is NOT yet in the remote index (e.g.
// different bundle hash), so toPush=1 and writeback fires. Without this
// gate, the next `pullChanged` fast-paths past the 19+ remote-only files
// that the reader actually needs.
Deno.test("pushChanged writeback: does NOT mark sidecar clean when local is missing remote-only entries (swamp-club #1225)", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1225-writeback-",
  });
  try {
    const mock = createMockOciClient();
    mock.etagOverrides.set(".datastore-index.json", "11");
    // Remote index already has an entry the reader does NOT have locally.
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@m/remote-only.yaml": {
          key: "data/@m/remote-only.yaml",
          size: 11,
          lastModified: new Date().toISOString(),
          localMtime: new Date(0).toISOString(),
        },
      }),
    );
    mock.storage.set(
      "data/@m/remote-only.yaml",
      new TextEncoder().encode("remote-only"),
    );
    // Local has a different file that's NOT in the remote index — the
    // walker will route this through toPush, which means writeback fires.
    await seedFile(cachePath, "bundles/h/migrated.js", "console.log(1);");

    const service = new OciCacheSyncService(mock, cachePath);
    const pushed = await service.pushChanged();
    assertEquals(pushed, 1, "the local-only file must be uploaded");

    // The writeback DID fire — confirm by checking the index was rewritten.
    assertEquals(
      mock.puts.filter((p) => p.key === ".datastore-index.json").length,
      1,
      "writeback must rewrite the remote index with the new entry",
    );

    // Regression pin: the writeback branch must NOT record a clean,
    // verified sidecar, because local is missing
    // `data/@m/remote-only.yaml`. Marking clean here would let the next
    // pullChanged fast-path past that file. A push's own uploads no longer
    // mark the cache dirty (swamp-club #3860), so this fresh cache, which
    // had no marks, writes no sidecar at all — which fast-paths nothing.
    const sidecar = await readSidecar(cachePath);
    assert(
      sidecar === null || sidecar.localDirty === true ||
        !sidecar.remoteIndexEtag,
      "writeback must not record a clean verified sidecar when local is missing remote-only entries",
    );

    // Symmetric positive: a subsequent pullChanged must do real work
    // and download the missing remote file rather than fast-pathing.
    const pulled = await service.pullChanged();
    assertEquals(
      pulled,
      1,
      "pullChanged must download remote-only.yaml — sidecar wasn't falsely marked clean",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club #222: pushChanged in a fresh process after a fresh-cache
// pullChanged must not redundantly re-upload the just-downloaded files.
// Pre-fix, pullChanged left the on-disk index carrying the original
// pusher's localMtime values (the remote payload), and skipped markSynced
// because pulled > 0. The next process's pushChanged then took the slow
// path (no sidecar), pullIndex(forceRemote) reloaded the pusher's mtimes
// into this.index, and the walk pushed every file — size matched but
// mtime didn't. The fix persists the in-memory index (with the puller's
// stat-derived localMtimes) AND marksSynced so the next pushChanged hits
// the fast path. Two positive assertions pin the persistence machinery
// (sidecar contents + on-disk index mtimes) so a future refactor can't
// silently drop them while still satisfying the symptom assertion.
Deno.test("pullChanged + pushChanged: fresh-process push after pull against populated remote does not redundantly upload (swamp-club #222)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-issue-222-" });
  try {
    const mock = createMockOciClient();
    // Pin a known etag for the remote index so the sidecar
    // assertion has a stable target.
    mock.etagOverrides.set(".datastore-index.json", "42");

    // Seed 5 files with varied sizes (5, 11, 27, 64, 128 bytes), each
    // index entry carrying machine-A's localMtime (epoch — guaranteed
    // distinct from any local stat.mtime that Deno.writeFile will set
    // on this machine during pullChanged's downloads).
    const aMtime = new Date(0).toISOString();
    const SIZES = [5, 11, 27, 64, 128];
    const seeded = SIZES.map((size, i) => ({
      rel: `data/@m/file-${i}.yaml`,
      body: "x".repeat(size),
    }));
    const indexEntries: Record<string, {
      key: string;
      size: number;
      lastModified: string;
      localMtime: string;
    }> = {};
    for (const { rel, body } of seeded) {
      mock.storage.set(rel, new TextEncoder().encode(body));
      indexEntries[rel] = {
        key: rel,
        size: body.length,
        lastModified: aMtime,
        localMtime: aMtime,
      };
    }
    mock.storage.set(".datastore-index.json", encodeIndex(indexEntries));

    // Process A: fresh service, fresh cache. Pulls all 5 files.
    const serviceA = new OciCacheSyncService(mock, cachePath);
    const pulled = await serviceA.pullChanged();
    assertEquals(pulled, SIZES.length, "must pull all 5 seeded files");

    // Positive: sidecar must be written with the GET'd etag and
    // clean state. Pre-fix, pulled > 0 skipped markSynced and the
    // sidecar didn't exist. Post-fix, this is the load-bearing piece
    // that lets the next pushChanged take the fast path.
    const sidecarText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const sidecar = JSON.parse(sidecarText);
    assertEquals(
      sidecar.localDirty,
      false,
      "sidecar must be clean — local cache matches the freshly-pulled remote",
    );
    assertEquals(
      sidecar.remoteIndexEtag,
      "42",
      "sidecar must record the etag from pullIndex's GET response",
    );

    // Positive: on-disk index must reflect the local mtimes pullChanged
    // recorded for each downloaded file — NOT the seeded epoch value.
    // Pre-fix, the on-disk file was last written by pullIndex from the
    // raw remote payload and still carried machine-A's epoch mtimes.
    const indexText = await Deno.readTextFile(
      join(cachePath, ".datastore-index.json"),
    );
    const onDiskIndex = JSON.parse(indexText) as {
      entries: Record<string, { size: number; localMtime?: string }>;
    };
    for (const { rel } of seeded) {
      const entry = onDiskIndex.entries[rel];
      assertExists(entry, `entry ${rel} must persist on disk`);
      assertExists(
        entry.localMtime,
        `entry ${rel} must carry a localMtime on disk`,
      );
      assert(
        entry.localMtime !== aMtime,
        `entry ${rel} on-disk localMtime must NOT be the seeded machine-A epoch — pre-fix the on-disk index still carried it`,
      );
      const parsed = Date.parse(entry.localMtime!);
      assert(
        !Number.isNaN(parsed),
        `entry ${rel} localMtime must be a parseable ISO timestamp`,
      );
    }

    // Symptom: fresh service C against the same cache dir simulates the
    // cross-process scenario from the issue (`swamp datastore sync
    // --push` run as a separate command). Snapshot mock.puts BEFORE so
    // any writeback PUT from pullChanged doesn't pollute the count.
    const putsBefore = mock.puts.length;
    const serviceC = new OciCacheSyncService(mock, cachePath);
    const pushed = await serviceC.pushChanged();
    assertEquals(
      pushed,
      0,
      `pushChanged after a fresh-process pullChanged must not redundantly upload — saw ${pushed} pushes against ${SIZES.length} unchanged files`,
    );
    const dataPuts = mock.puts.slice(putsBefore).filter((p) =>
      p.key !== ".datastore-index.json"
    );
    assertEquals(
      dataPuts.length,
      0,
      `expected zero data PUTs against an unchanged cache, saw ${dataPuts.length}: ${
        dataPuts.map((p) => p.key).join(", ")
      }`,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// Phase 2 tests: dirty sidecar v2, content hashing, partitioned index,
// scoped sync, configurable concurrency
// ---------------------------------------------------------------------------

Deno.test("isInternalCacheFile: excludes _index/ partition directory", () => {
  assert(isInternalCacheFile("_index"));
  assert(isInternalCacheFile("_index/data--gcp--compute--instance--abc.json"));
  assert(isInternalCacheFile("_index/_meta.json"));
  assert(!isInternalCacheFile("data/index/file.json"));
});

Deno.test("markDirty with relPath: tracks individual dirty paths", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await service.markDirty({ relPath: "data/model/abc/output" });
    await service.markDirty({ relPath: "data/model/def/output" });
    const stateText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const state = JSON.parse(stateText);
    assertEquals(state.version, 2);
    assertEquals(state.localDirty, true);
    assertEquals(state.bulkInvalidated, false);
    assert(state.dirtyPaths.includes("data/model/abc/output"));
    assert(state.dirtyPaths.includes("data/model/def/output"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("markDirty with relPath: caps at 2000 and flips bulkInvalidated", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    for (let i = 0; i < 2001; i++) {
      await service.markDirty({ relPath: `data/model/item-${i}/output` });
    }
    const stateText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const state = JSON.parse(stateText);
    assertEquals(state.version, 2);
    assertEquals(state.bulkInvalidated, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("markDirty with relPath: path-escape triggers bulkInvalidated", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await service.markDirty({ relPath: "../../etc/passwd" });
    const stateText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const state = JSON.parse(stateText);
    assertEquals(state.version, 2);
    assertEquals(state.bulkInvalidated, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("markDirty without relPath: bulk invalidation (legacy path)", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await service.markDirty();
    const stateText = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const state = JSON.parse(stateText);
    assertEquals(state.version, 2);
    assertEquals(state.localDirty, true);
    assertEquals(state.bulkInvalidated, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: scoped walk only visits dirty paths", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await seedFile(cachePath, "data/model/abc/out/1/raw", "hello");
    await seedFile(cachePath, "data/model/def/out/1/raw", "world");

    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({}),
    );

    await service.markDirty({ relPath: "data/model/abc" });

    const pushed = await service.pushChanged();
    assert(typeof pushed === "number");
    assert(pushed >= 1);

    const dataPuts = mock.puts.filter((p) =>
      !p.key.startsWith(".datastore-index") && !p.key.startsWith("_index")
    );
    for (const put of dataPuts) {
      assert(
        put.key.startsWith("data/model/abc/"),
        `unexpected push of non-dirty path: ${put.key}`,
      );
    }
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: SHA-256 content hashing prevents redundant push when only mtime changed", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const content = "unchanged content";
    await seedFile(cachePath, "data/model/x/out/1/raw", content);
    const stat = await Deno.stat(join(cachePath, "data/model/x/out/1/raw"));

    const hashBuffer = await crypto.subtle.digest(
      "SHA-256",
      new TextEncoder().encode(content),
    );
    const sha256 = Array.from(new Uint8Array(hashBuffer))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");

    const indexWithHash = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/model/x/out/1/raw": {
          key: "data/model/x/out/1/raw",
          size: new TextEncoder().encode(content).length,
          lastModified: new Date().toISOString(),
          localMtime: new Date(
            (stat.mtime?.getTime() ?? 0) - 1000,
          ).toISOString(),
          sha256,
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(indexWithHash, null, 2)),
    );

    await service.markDirty();
    const pushed = await service.pushChanged();
    assertEquals(pushed, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: SHA-256 mismatch triggers push even with same size", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await seedFile(cachePath, "data/model/x/out/1/raw", "new content!!");
    const stat = await Deno.stat(join(cachePath, "data/model/x/out/1/raw"));

    const indexWithHash = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/model/x/out/1/raw": {
          key: "data/model/x/out/1/raw",
          size: new TextEncoder().encode("new content!!").length,
          lastModified: new Date().toISOString(),
          localMtime: new Date(
            (stat.mtime?.getTime() ?? 0) - 1000,
          ).toISOString(),
          sha256:
            "deadbeef0000000000000000000000000000000000000000000000000000dead",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(indexWithHash, null, 2)),
    );

    await service.markDirty();
    const pushed = await service.pushChanged();
    assert(typeof pushed === "number" && pushed > 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: SHA-256 fallback detects same-size change when mtime matches (#1307)", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const oldContent = "content-v1";
    const newContent = "content-v2";
    const oldData = new TextEncoder().encode(oldContent);
    const newData = new TextEncoder().encode(newContent);
    assertEquals(
      oldData.length,
      newData.length,
      "test content must be same size",
    );

    const oldHashBuffer = await crypto.subtle.digest("SHA-256", oldData);
    const oldSha256 = Array.from(new Uint8Array(oldHashBuffer))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");

    await seedFile(cachePath, "data/model/x/out/1/raw", newContent);
    const stat = await Deno.stat(join(cachePath, "data/model/x/out/1/raw"));

    const indexWithHash = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/model/x/out/1/raw": {
          key: "data/model/x/out/1/raw",
          size: oldData.length,
          lastModified: new Date().toISOString(),
          localMtime: stat.mtime!.toISOString(),
          sha256: oldSha256,
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(indexWithHash, null, 2)),
    );

    await service.markDirty();
    const pushed = await service.pushChanged();

    assert(
      typeof pushed === "number" && pushed > 0,
      "same size + same mtime but different content must trigger push via SHA-256 fallback",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: SHA-256 fallback skips push when mtime matches and content unchanged (#1307)", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const content = "unchanged content";
    const data = new TextEncoder().encode(content);
    const hashBuffer = await crypto.subtle.digest("SHA-256", data);
    const sha256 = Array.from(new Uint8Array(hashBuffer))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");

    await seedFile(cachePath, "data/model/x/out/1/raw", content);
    const stat = await Deno.stat(join(cachePath, "data/model/x/out/1/raw"));

    const indexWithHash = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/model/x/out/1/raw": {
          key: "data/model/x/out/1/raw",
          size: data.length,
          lastModified: new Date().toISOString(),
          localMtime: stat.mtime!.toISOString(),
          sha256,
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(indexWithHash, null, 2)),
    );

    await service.markDirty();
    const pushed = await service.pushChanged();

    assertEquals(
      pushed,
      0,
      "same size + same mtime + same SHA-256 must skip push",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: writes partitioned index alongside monolithic", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    await seedFile(
      cachePath,
      "data/gcp/compute/instance/abc/out-main/1/raw",
      "vm1",
    );
    mock.storage.set(".datastore-index.json", encodeIndex({}));

    await service.markDirty();
    await service.pushChanged();

    assert(mock.storage.has(".datastore-index.json"));
    assert(mock.storage.has("_index/_meta.json"));
    const metaText = new TextDecoder().decode(
      mock.storage.get("_index/_meta.json")!,
    );
    const meta = JSON.parse(metaText);
    assertEquals(meta.version, 1);
    assert(meta.partitions.length > 0);

    const partKey = meta.partitions[0];
    assert(mock.storage.has(`_index/${partKey}.json`));
    const partText = new TextDecoder().decode(
      mock.storage.get(`_index/${partKey}.json`)!,
    );
    const part = JSON.parse(partText);
    assertEquals(part.version, 1);
    assert(Object.keys(part.entries).length > 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: scoped pull reads partition files when context.models provided", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const partitionKey = "data--gcp--compute--instance--abc";
    const partData: { version: 1; entries: Record<string, unknown> } = {
      version: 1,
      entries: {
        "data/gcp/compute/instance/abc/out-main/1/raw": {
          key: "data/gcp/compute/instance/abc/out-main/1/raw",
          size: 3,
          lastModified: new Date().toISOString(),
        },
      },
    };
    mock.storage.set(
      `_index/${partitionKey}.json`,
      new TextEncoder().encode(JSON.stringify(partData)),
    );
    mock.storage.set(
      "data/gcp/compute/instance/abc/out-main/1/raw",
      new TextEncoder().encode("vm1"),
    );

    const pulled = await service.pullChanged({
      context: {
        models: [{ modelType: "gcp/compute/instance", modelId: "abc" }],
      },
    });
    assert(typeof pulled === "number" && pulled >= 1);
    const localContent = await Deno.readTextFile(
      join(cachePath, "data/gcp/compute/instance/abc/out-main/1/raw"),
    );
    assertEquals(localContent, "vm1");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: scoped pull falls back to monolithic when partition missing", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const fullIndex = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/gcp/compute/instance/abc/out-main/1/raw": {
          key: "data/gcp/compute/instance/abc/out-main/1/raw",
          size: 3,
          lastModified: new Date().toISOString(),
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(fullIndex)),
    );
    mock.storage.set(
      "data/gcp/compute/instance/abc/out-main/1/raw",
      new TextEncoder().encode("vm1"),
    );

    const pulled = await service.pullChanged({
      context: {
        models: [{ modelType: "gcp/compute/instance", modelId: "abc" }],
      },
    });
    assert(typeof pulled === "number" && pulled >= 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("capabilities: returns scopedSync true", () => {
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, "/tmp/unused");
  assertEquals(service.capabilities().scopedSync, true);
});

Deno.test("configurable concurrency: respects custom pullConcurrency", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath, {
    pullConcurrency: 2,
    pushConcurrency: 2,
  });
  try {
    const index = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries: {
        "data/a/1/raw": {
          key: "data/a/1/raw",
          size: 1,
          lastModified: new Date().toISOString(),
        },
        "data/b/1/raw": {
          key: "data/b/1/raw",
          size: 1,
          lastModified: new Date().toISOString(),
        },
        "data/c/1/raw": {
          key: "data/c/1/raw",
          size: 1,
          lastModified: new Date().toISOString(),
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );
    mock.storage.set("data/a/1/raw", new Uint8Array([65]));
    mock.storage.set("data/b/1/raw", new Uint8Array([66]));
    mock.storage.set("data/c/1/raw", new Uint8Array([67]));

    const pulled = await service.pullChanged();
    assertEquals(pulled, 3);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("v1 sidecar migration: version 1 sidecar triggers full walk (no dirtyPaths)", async () => {
  const cachePath = await Deno.makeTempDir();
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, cachePath);
  try {
    const v1Sidecar = {
      version: 1,
      remoteIndexEtag: "42",
      lastVerifiedAt: new Date().toISOString(),
      localDirty: true,
    };
    await Deno.mkdir(cachePath, { recursive: true });
    await Deno.writeTextFile(
      join(cachePath, ".datastore-sync-state.json"),
      JSON.stringify(v1Sidecar),
    );
    await seedFile(cachePath, "data/model/x/out/1/raw", "hello");
    mock.storage.set(".datastore-index.json", encodeIndex({}));

    const pushed = await service.pushChanged();
    assert(typeof pushed === "number" && pushed >= 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- Issue #436: Only write dirty partition files on push --
// Tests 1-5 prove partition writes are reduced AND nothing breaks when
// partitions are skipped.

/** Seeds N models with filesPerModel files each, returns model IDs. */
async function seedModels(
  cachePath: string,
  n: number,
  filesPerModel: number,
): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < n; i++) {
    const id = `model-${String(i).padStart(3, "0")}`;
    ids.push(id);
    for (let j = 0; j < filesPerModel; j++) {
      await seedFile(
        cachePath,
        `data/aws/ec2/vpc/${id}/state-main/${j + 1}/raw`,
        `${id}-data-${j}`,
      );
    }
  }
  return ids;
}

// Test 1: Scoped push writes only dirty partitions
Deno.test("#436 test 1: scoped push with 1000 files across 50 models writes only 1 dirty partition", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "oci-436-t1-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    const ids = await seedModels(cachePath, 50, 20);
    await service.pushChanged();

    const baselinePuts = mock.puts.filter(
      (p) =>
        p.key.startsWith("_index/") && p.key.endsWith(".json") &&
        p.key !== "_index/_meta.json",
    );
    assertEquals(
      baselinePuts.length,
      50,
      "baseline push must write all 50 partition files",
    );

    await service.markDirty({
      relPath: `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
    });
    await seedFile(
      cachePath,
      `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
      "modified-data",
    );

    mock.puts.length = 0;
    await service.pushChanged();

    const putKeys = mock.puts.map((p) => p.key);
    assert(
      putKeys.includes(".datastore-index.json"),
      "monolithic index must be written",
    );

    const indexPuts = putKeys.filter((k) => k.startsWith("_index/"));
    assertEquals(
      indexPuts.length,
      2,
      `expected 2 _index/ PUTs (1 partition + 1 meta), got ${indexPuts.length}: ${
        JSON.stringify(indexPuts)
      }`,
    );

    const partitionPuts = indexPuts.filter((k) => k !== "_index/_meta.json");
    assertEquals(partitionPuts.length, 1);
    assertEquals(
      partitionPuts[0],
      `_index/data--aws--ec2--vpc--${ids[0]}.json`,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test 2: Bulk push writes all partition files (backward compat)
Deno.test("#436 test 2: bulk push (bulkInvalidated) writes all partition files", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "oci-436-t2-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    await seedModels(cachePath, 10, 5);
    await service.markDirty();

    mock.puts.length = 0;
    await service.pushChanged();

    const partitionPuts = mock.puts.filter(
      (p) =>
        p.key.startsWith("_index/") && p.key.endsWith(".json") &&
        p.key !== "_index/_meta.json",
    );
    assertEquals(
      partitionPuts.length,
      10,
      `bulk push must write all 10 partition files, got ${partitionPuts.length}`,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test 3: _meta.json always complete after scoped push
Deno.test("#436 test 3: _meta.json lists ALL 50 partition keys after scoped push of 1", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "oci-436-t3-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    const ids = await seedModels(cachePath, 50, 20);
    await service.pushChanged();

    await service.markDirty({
      relPath: `data/aws/ec2/vpc/${ids[7]}/state-main/1/raw`,
    });
    await seedFile(
      cachePath,
      `data/aws/ec2/vpc/${ids[7]}/state-main/1/raw`,
      "changed",
    );

    mock.puts.length = 0;
    await service.pushChanged();

    const metaPut = mock.puts.find((p) => p.key === "_index/_meta.json");
    assertExists(metaPut, "_meta.json PUT must exist");
    const meta = JSON.parse(new TextDecoder().decode(metaPut!.body));
    assertEquals(meta.version, 1);
    assertEquals(
      meta.partitions.length,
      50,
      `_meta.json must list all 50 partitions, got ${meta.partitions.length}`,
    );

    const expectedKeys = ids.map((id) => `data--aws--ec2--vpc--${id}`).sort();
    assertEquals(
      [...meta.partitions].sort(),
      expectedKeys,
      "_meta.json partition keys must match all model IDs",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// Test 4 (critical): Scoped pull for non-dirty model after dirty-only write
Deno.test("#436 test 4: scoped pull for non-dirty model B works after only model A's partition was rewritten", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "oci-436-t4-" });
  const readerCachePath = await Deno.makeTempDir({
    prefix: "oci-436-t4-reader-",
  });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));

    const writer = new OciCacheSyncService(mock, cachePath);
    const ids = await seedModels(cachePath, 50, 20);
    await writer.pushChanged();

    await writer.markDirty({
      relPath: `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
    });
    await seedFile(
      cachePath,
      `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
      "model-a-updated",
    );
    await writer.pushChanged();

    const reader = new OciCacheSyncService(mock, readerCachePath);
    mock.gets.length = 0;
    const pulled = await reader.pullChanged({
      context: {
        models: [{ modelType: "aws/ec2/vpc", modelId: ids[25] }],
      },
    });

    const partitionKey = `data--aws--ec2--vpc--${ids[25]}`;
    assert(
      mock.gets.includes(`_index/${partitionKey}.json`),
      "reader must read model B's partition file",
    );
    assertEquals(
      mock.gets.includes(".datastore-index.json"),
      false,
      "reader must NOT fall back to monolithic for non-dirty model B",
    );

    assertEquals(
      pulled,
      20,
      "reader must pull all 20 files for model B from its (first-push) partition",
    );

    const localFile = await Deno.readTextFile(
      join(readerCachePath, `data/aws/ec2/vpc/${ids[25]}/state-main/1/raw`),
    );
    assertEquals(
      localFile,
      `${ids[25]}-data-0`,
      "model B's data must be intact from the first push",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
    await Deno.remove(readerCachePath, { recursive: true });
  }
});

// Test 5: Scoped pull for dirty model after dirty-only write
Deno.test("#436 test 5: scoped pull for dirty model A gets updated data after partition rewrite", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "oci-436-t5-" });
  const readerCachePath = await Deno.makeTempDir({
    prefix: "oci-436-t5-reader-",
  });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));

    const writer = new OciCacheSyncService(mock, cachePath);
    const ids = await seedModels(cachePath, 10, 5);
    await writer.pushChanged();

    await writer.markDirty({
      relPath: `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
    });
    await seedFile(
      cachePath,
      `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`,
      "UPDATED-model-a",
    );
    await writer.pushChanged();

    const reader = new OciCacheSyncService(mock, readerCachePath);
    const pulled = await reader.pullChanged({
      context: {
        models: [{ modelType: "aws/ec2/vpc", modelId: ids[0] }],
      },
    });

    assertEquals(pulled, 5, "reader must pull all 5 files for model A");

    const localFile = await Deno.readTextFile(
      join(readerCachePath, `data/aws/ec2/vpc/${ids[0]}/state-main/1/raw`),
    );
    assertEquals(
      localFile,
      "UPDATED-model-a",
      "reader must get the updated data for model A",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
    await Deno.remove(readerCachePath, { recursive: true });
  }
});

// -- Lazy hydration (Issue #440) -------------------------------------------

// -- isLazySkippable unit tests --------------------------------------------

Deno.test("isLazySkippable: skips data/*/raw files", () => {
  assert(isLazySkippable("data/aws/ec2/vpc/abc/state-main/1/raw"));
  assert(isLazySkippable("data/gcp/compute/instance/xyz/state-main/2/raw"));
});

Deno.test("isLazySkippable: allows metadata.yaml under data/", () => {
  assertEquals(
    isLazySkippable("data/aws/ec2/vpc/abc/state-main/1/metadata.yaml"),
    false,
  );
});

Deno.test("isLazySkippable: allows latest pointer under data/", () => {
  assertEquals(
    isLazySkippable("data/aws/ec2/vpc/abc/state-main/latest"),
    false,
  );
});

Deno.test("isLazySkippable: allows non-data paths", () => {
  assertEquals(isLazySkippable("outputs/my-output/1/raw"), false);
  assertEquals(isLazySkippable("workflow-runs/run-1/result.yaml"), false);
  assertEquals(isLazySkippable("definitions-evaluated/model-a.yaml"), false);
});

Deno.test("isLazySkippable: rejects degenerate data/raw (insufficient depth)", () => {
  assertEquals(isLazySkippable("data/raw"), false);
});

// -- Lazy pullChanged tests ------------------------------------------------

Deno.test("pullChanged: metadataOnly skips raw files", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazy-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml": {
        key: "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
        size: 5,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/1/raw": {
        key: "data/aws/ec2/vpc/abc/state-main/1/raw",
        size: 1000,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/latest": {
        key: "data/aws/ec2/vpc/abc/state-main/latest",
        size: 3,
        lastModified: new Date().toISOString(),
      },
      "outputs/my-output/1/result.yaml": {
        key: "outputs/my-output/1/result.yaml",
        size: 10,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
      new TextEncoder().encode("x".repeat(1000)),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/latest",
      new TextEncoder().encode("1\n"),
    );
    mock.storage.set(
      "outputs/my-output/1/result.yaml",
      new TextEncoder().encode("result: ok"),
    );

    const pulled = await service.pullChanged({ metadataOnly: true });
    assertEquals(
      pulled,
      3,
      "should pull metadata.yaml, latest, and output — skip raw",
    );

    // Verify raw was NOT downloaded
    const rawGets = mock.gets.filter((k) =>
      k === "data/aws/ec2/vpc/abc/state-main/1/raw"
    );
    assertEquals(rawGets.length, 0, "raw file should not be fetched");

    // Verify metadata.yaml WAS downloaded
    const metaExists = await Deno.stat(
      join(cachePath, "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml"),
    ).then(() => true).catch(() => false);
    assert(metaExists, "metadata.yaml should exist locally");

    // Verify parent dir for raw was created
    const rawParentExists = await Deno.stat(
      join(cachePath, "data/aws/ec2/vpc/abc/state-main/1"),
    ).then((s) => s.isDirectory).catch(() => false);
    assert(rawParentExists, "parent directory for raw should be created");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: without metadataOnly downloads everything including raw", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazy-sub-" });
  try {
    const mock = createMockOciClient();

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml": {
        key: "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
        size: 5,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/1/raw": {
        key: "data/aws/ec2/vpc/abc/state-main/1/raw",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
      new TextEncoder().encode("data"),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    const pulled = await service.pullChanged();
    assertEquals(
      pulled,
      2,
      "without metadataOnly should download ALL files including raw",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- hydrateFile tests -----------------------------------------------------

Deno.test("hydrateFile: downloads a single file on demand", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-hydrate-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    const rawContent = new TextEncoder().encode("file-content-here");
    mock.storage.set("data/aws/ec2/vpc/abc/state-main/1/raw", rawContent);

    const result = await service.hydrateFile(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
    );
    assertEquals(result, true, "hydrateFile should return true on success");

    const content = await Deno.readTextFile(
      join(cachePath, "data/aws/ec2/vpc/abc/state-main/1/raw"),
    );
    assertEquals(content, "file-content-here");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("hydrateFile: returns false for missing file", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-hydrate-404-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    const result = await service.hydrateFile(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
    );
    assertEquals(
      result,
      false,
      "hydrateFile should return false for missing file",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- capabilities test -----------------------------------------------------

Deno.test("capabilities: returns lazyHydration: true", () => {
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, "/tmp/dummy");
  const caps = service.capabilities();
  assertEquals(caps.scopedSync, true);
  assertEquals(caps.lazyHydration, true);
});

// -- lazyPullActive: push safety after lazy pull ---------------------------

Deno.test("pushChanged after metadataOnly pull preserves remote entries in index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazypush-" });
  try {
    const mock = createMockOciClient();

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml": {
        key: "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
        size: 5,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/1/raw": {
        key: "data/aws/ec2/vpc/abc/state-main/1/raw",
        size: 1000,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/latest": {
        key: "data/aws/ec2/vpc/abc/state-main/latest",
        size: 3,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
      new TextEncoder().encode("x".repeat(1000)),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/latest",
      new TextEncoder().encode("1\n"),
    );

    // Lazy pull — skips raw
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ metadataOnly: true });

    // Write a new local file
    await seedFile(
      cachePath,
      "data/aws/ec2/vpc/new/state-main/1/raw",
      "new-data",
    );
    await svc.markDirty();

    // Push — must NOT drop the remote raw entry
    await svc.pushChanged();

    // Verify: the remote index still has ALL original entries plus the new one
    const indexPut = mock.puts.filter((p) => p.key === ".datastore-index.json")
      .pop();
    assertExists(indexPut, "index should have been written");
    const idx = decodeIndex(indexPut.body);
    assert(
      "data/aws/ec2/vpc/abc/state-main/1/raw" in idx.entries,
      "remote raw entry must be preserved after push",
    );
    assert(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml" in idx.entries,
      "metadata entry must be preserved",
    );
    assert(
      "data/aws/ec2/vpc/new/state-main/1/raw" in idx.entries,
      "new file must appear in index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("lazyPullActive clears after full pull, restoring normal push behavior", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazyclear-" });
  try {
    const mock = createMockOciClient();

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml": {
        key: "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
        size: 5,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/1/raw": {
        key: "data/aws/ec2/vpc/abc/state-main/1/raw",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
      new TextEncoder().encode("data"),
    );

    const svc = new OciCacheSyncService(mock, cachePath);

    // Lazy pull
    await svc.pullChanged({ metadataOnly: true });
    const text1 = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const sidecar1 = JSON.parse(text1);
    assertEquals(
      sidecar1.lazyPullActive,
      true,
      "lazyPullActive should be true after metadataOnly pull",
    );

    // Verify raw is NOT on disk yet
    const rawMissing = await Deno.stat(
      join(cachePath, "data/aws/ec2/vpc/abc/state-main/1/raw"),
    ).then(() => false).catch(() => true);
    assert(rawMissing, "raw should be absent after lazy pull");

    // Full pull — must download raw and clear the flag
    const pulled = await svc.pullChanged();
    assertEquals(pulled, 1, "full pull must download the missing raw file");

    const text2 = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    const sidecar2 = JSON.parse(text2);
    assertEquals(
      sidecar2.lazyPullActive,
      false,
      "lazyPullActive should be false after full pull",
    );

    // Verify raw IS on disk now
    const rawContent = await Deno.readTextFile(
      join(cachePath, "data/aws/ec2/vpc/abc/state-main/1/raw"),
    );
    assertEquals(
      rawContent,
      "data",
      "raw file must be downloaded by full pull",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("lazyPullActive persists across process restarts", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazypersist-" });
  try {
    const mock = createMockOciClient();

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml": {
        key: "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
        size: 5,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/abc/state-main/1/raw": {
        key: "data/aws/ec2/vpc/abc/state-main/1/raw",
        size: 1000,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/metadata.yaml",
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/abc/state-main/1/raw",
      new TextEncoder().encode("x".repeat(1000)),
    );

    // Process 1: lazy pull
    const svc1 = new OciCacheSyncService(mock, cachePath);
    await svc1.pullChanged({ metadataOnly: true });

    // Process 2: fresh instance, push
    const svc2 = new OciCacheSyncService(mock, cachePath);
    await seedFile(
      cachePath,
      "data/aws/ec2/vpc/new/state-main/1/raw",
      "new",
    );
    await svc2.markDirty();
    await svc2.pushChanged();

    // Verify remote index preserves original raw entry
    const indexPut = mock.puts.filter((p) => p.key === ".datastore-index.json")
      .pop();
    assertExists(indexPut);
    const idx = decodeIndex(indexPut.body);
    assert(
      "data/aws/ec2/vpc/abc/state-main/1/raw" in idx.entries,
      "remote raw must survive push from fresh process after lazy pull",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("scoped pull does not clear lazyPullActive", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-lazyscoped-" });
  try {
    const mock = createMockOciClient();
    const modelId = "abc-model-id";

    const entries: Record<
      string,
      { key: string; size: number; lastModified: string }
    > = {
      [`data/aws/ec2/vpc/${modelId}/state-main/1/metadata.yaml`]: {
        key: `data/aws/ec2/vpc/${modelId}/state-main/1/metadata.yaml`,
        size: 5,
        lastModified: new Date().toISOString(),
      },
      [`data/aws/ec2/vpc/${modelId}/state-main/1/raw`]: {
        key: `data/aws/ec2/vpc/${modelId}/state-main/1/raw`,
        size: 4,
        lastModified: new Date().toISOString(),
      },
      "data/aws/ec2/vpc/other-model/state-main/1/raw": {
        key: "data/aws/ec2/vpc/other-model/state-main/1/raw",
        size: 100,
        lastModified: new Date().toISOString(),
      },
    };

    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(
      `data/aws/ec2/vpc/${modelId}/state-main/1/metadata.yaml`,
      new TextEncoder().encode("meta!"),
    );
    mock.storage.set(
      `data/aws/ec2/vpc/${modelId}/state-main/1/raw`,
      new TextEncoder().encode("data"),
    );
    mock.storage.set(
      "data/aws/ec2/vpc/other-model/state-main/1/raw",
      new TextEncoder().encode("x".repeat(100)),
    );

    const svc = new OciCacheSyncService(mock, cachePath);

    // Lazy pull
    await svc.pullChanged({ metadataOnly: true });
    const text1 = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    assertEquals(JSON.parse(text1).lazyPullActive, true);

    // Scoped pull for one model — must NOT clear lazyPullActive
    await svc.pullChanged({
      context: { models: [{ modelType: "aws/ec2/vpc", modelId }] },
    });
    const text2 = await Deno.readTextFile(
      join(cachePath, ".datastore-sync-state.json"),
    );
    assertEquals(
      JSON.parse(text2).lazyPullActive,
      true,
      "scoped pull must not clear lazyPullActive",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// Namespace-scoped sync tests (swamp-club #533)
// ---------------------------------------------------------------------------

Deno.test("pullChanged with namespace fetches per-namespace index", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const nsIndex = encodeIndex({
      "data/model/1/raw": {
        key: "data/model/1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    oci.storage.set("my-ns/.datastore-index.json", nsIndex);
    oci.storage.set(
      "my-ns/data/model/1/raw",
      new TextEncoder().encode("hello"),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pulled = await svc.pullChanged({ namespace: "my-ns" });
    assertEquals(pulled, 1);

    const got = oci.gets.filter((k) => k.includes(".datastore-index.json"));
    assertEquals(got, ["my-ns/.datastore-index.json"]);

    assert(
      oci.gets.includes("my-ns/data/model/1/raw"),
      "data must be fetched from the namespaced key",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged with namespace writes files under namespace dir locally (swamp-club#1483)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const nsIndex = encodeIndex({
      "data/model/1/raw": {
        key: "data/model/1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    oci.storage.set("my-ns/.datastore-index.json", nsIndex);
    oci.storage.set(
      "my-ns/data/model/1/raw",
      new TextEncoder().encode("hello"),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pulled = await svc.pullChanged({ namespace: "my-ns" });
    assertEquals(pulled, 1);

    const namespacedPath = join(
      cachePath,
      "my-ns",
      "data",
      "model",
      "1",
      "raw",
    );
    const stat = await Deno.stat(namespacedPath);
    assert(
      stat.isFile,
      "pulled file must exist at <cachePath>/<namespace>/data/...",
    );

    const content = await Deno.readTextFile(namespacedPath);
    assertEquals(content, "hello");

    let bareStat: Deno.FileInfo | null = null;
    try {
      bareStat = await Deno.stat(join(cachePath, "data", "model", "1", "raw"));
    } catch { /* expected */ }
    assertEquals(
      bareStat,
      null,
      "pulled file must NOT exist at bare <cachePath>/data/...",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged → pushChanged round-trip with namespace: zero re-uploads (swamp-club#1483)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const nsIndex = encodeIndex({
      "data/model/1/raw": {
        key: "data/model/1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    oci.storage.set("my-ns/.datastore-index.json", nsIndex);
    oci.storage.set(
      "my-ns/data/model/1/raw",
      new TextEncoder().encode("hello"),
    );

    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    await svc.pullChanged({ namespace: "my-ns" });

    oci.puts.length = 0;

    const pushed = await svc.pushChanged({ namespace: "my-ns" });
    const dataPuts = oci.puts.filter((p) => p.key.includes("data/model/1/raw"));
    assertEquals(
      dataPuts.length,
      0,
      "pushChanged must not re-upload files that pullChanged just downloaded",
    );
    assertEquals(
      pushed,
      0,
      "zero net changes expected after a clean round-trip",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged with namespace writes per-namespace index", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    await seedFile(cachePath, "my-ns/data/model/1/raw", "hello");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged({ namespace: "my-ns" });
    assert((pushed as number) >= 1);

    // Fresh bucket uses v2 shard-first: _meta.json and shard files under
    // the namespace, NOT a monolithic index.
    const metaPuts = oci.puts.filter((p) =>
      p.key === "my-ns/_index/_meta.json"
    );
    assert(metaPuts.length > 0, "must write per-namespace _meta.json");

    const globalPuts = oci.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertEquals(globalPuts.length, 0, "must not write global index");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged with namespace does not delete files outside namespace", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    oci.storage.set("other-ns/data/file.txt", new TextEncoder().encode("keep"));
    const otherIndex = encodeIndex({
      "other-ns/data/file.txt": {
        key: "other-ns/data/file.txt",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    });
    oci.storage.set("other-ns/.datastore-index.json", otherIndex);

    await seedFile(cachePath, "my-ns/data/local.txt", "local");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    await svc.pushChanged({ namespace: "my-ns" });

    assert(
      oci.storage.has("other-ns/data/file.txt"),
      "files outside namespace must not be deleted",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("solo mode (no namespace) uses global index", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const globalIndex = encodeIndex({
      "data/file.txt": {
        key: "data/file.txt",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    });
    oci.storage.set(".datastore-index.json", globalIndex);
    oci.storage.set("data/file.txt", new TextEncoder().encode("data"));

    const svc = new OciCacheSyncService(oci, cachePath);
    const pulled = await svc.pullChanged();
    assertEquals(pulled, 1);

    const got = oci.gets.filter((k) => k.includes(".datastore-index.json"));
    assertEquals(got, [".datastore-index.json"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("namespace assertion throws on mismatch", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    await svc.pullChanged({ namespace: "ns-a" });

    await assertRejects(
      () => svc.pushChanged({ namespace: "ns-b" }),
      Error,
      "Namespace mismatch",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("exportCatalog writes to namespace catalog path", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    await svc.exportCatalog("my-ns", [
      { relPath: "data/file.txt", size: 10, lastModified: "2026-01-01" },
    ]);

    assert(oci.storage.has("my-ns/.catalog-export.json"));
    const data = JSON.parse(
      new TextDecoder().decode(oci.storage.get("my-ns/.catalog-export.json")!),
    );
    assertEquals(data.length, 1);
    assertEquals(data[0].relPath, "data/file.txt");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("exportCatalog skips putObject when rows are unchanged", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    const rows = [
      { relPath: "data/a.txt", size: 10, lastModified: "2026-01-01" },
      { relPath: "data/b.txt", size: 20, lastModified: "2026-01-02" },
    ];

    await svc.exportCatalog("ns", rows);
    const putsAfterFirst = oci.puts.filter((p) =>
      p.key === "ns/.catalog-export.json"
    ).length;
    assertEquals(putsAfterFirst, 1, "First export should upload");

    await svc.exportCatalog("ns", rows);
    const putsAfterSecond = oci.puts.filter((p) =>
      p.key === "ns/.catalog-export.json"
    ).length;
    assertEquals(
      putsAfterSecond,
      1,
      "Second export with same rows should skip",
    );

    await svc.exportCatalog("ns", rows);
    const putsAfterThird =
      oci.puts.filter((p) => p.key === "ns/.catalog-export.json").length;
    assertEquals(putsAfterThird, 1, "Third export with same rows should skip");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("exportCatalog uploads when rows differ", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    const rows1 = [
      { relPath: "data/a.txt", size: 10, lastModified: "2026-01-01" },
    ];
    const rows2 = [
      { relPath: "data/a.txt", size: 10, lastModified: "2026-01-01" },
      { relPath: "data/b.txt", size: 20, lastModified: "2026-01-02" },
    ];

    await svc.exportCatalog("ns", rows1);
    assertEquals(
      oci.puts.filter((p: { key: string }) =>
        p.key === "ns/.catalog-export.json"
      ).length,
      1,
    );

    await svc.exportCatalog("ns", rows2);
    assertEquals(
      oci.puts.filter((p: { key: string }) =>
        p.key === "ns/.catalog-export.json"
      ).length,
      2,
      "Changed rows should trigger upload",
    );

    const data = JSON.parse(
      new TextDecoder().decode(oci.storage.get("ns/.catalog-export.json")!),
    );
    assertEquals(data.length, 2, "OCI should have the updated catalog");
    assertEquals(data[1].relPath, "data/b.txt");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("exportCatalog hash survives across service instances via sidecar", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const rows = [
      { relPath: "data/a.txt", size: 10, lastModified: "2026-01-01" },
    ];

    const svc1 = new OciCacheSyncService(oci, cachePath);
    await svc1.exportCatalog("ns", rows);
    assertEquals(
      oci.puts.filter((p: { key: string }) =>
        p.key === "ns/.catalog-export.json"
      ).length,
      1,
    );

    const svc2 = new OciCacheSyncService(oci, cachePath);
    await svc2.exportCatalog("ns", rows);
    assertEquals(
      oci.puts.filter((p: { key: string }) =>
        p.key === "ns/.catalog-export.json"
      ).length,
      1,
      "New service instance should skip upload when sidecar has matching hash",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullForeignCatalogs skips missing catalogs silently", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const catalog = JSON.stringify([
      { relPath: "data/a.txt", size: 5, lastModified: "2026-01-01" },
    ]);
    oci.storage.set(
      "ns-a/.catalog-export.json",
      new TextEncoder().encode(catalog),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const results = await svc.pullForeignCatalogs(["ns-a", "ns-missing"]);

    assertEquals(results.length, 1);
    assertEquals(results[0].namespace, "ns-a");
    assertEquals(results[0].rows.length, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullForeignCatalogs skips malformed JSON silently", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    oci.storage.set(
      "ns-bad/.catalog-export.json",
      new TextEncoder().encode("not valid json {{{"),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const results = await svc.pullForeignCatalogs(["ns-bad"]);
    assertEquals(results.length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchForeignContent returns bytes for existing file", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const content = new TextEncoder().encode("foreign data");
    oci.storage.set("other-ns/data/file.txt", content);

    const svc = new OciCacheSyncService(oci, cachePath);
    const result = await svc.fetchForeignContent("other-ns", "data/file.txt");
    assertExists(result);
    assertEquals(new TextDecoder().decode(result), "foreign data");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchForeignContent returns null for missing file", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    const result = await svc.fetchForeignContent("other-ns", "no-such-file");
    assertEquals(result, null);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchForeignContent rejects path traversal", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    const svc = new OciCacheSyncService(oci, cachePath);
    await assertRejects(
      () => svc.fetchForeignContent("ns", "../../../etc/passwd"),
      Error,
      "Path traversal rejected",
    );
    await assertRejects(
      () => svc.fetchForeignContent("ns", "/absolute/path"),
      Error,
      "Path traversal rejected",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("capabilities advertises namespacedSync", () => {
  const oci = createMockOciClient();
  const svc = new OciCacheSyncService(oci, "/tmp/unused");
  const caps = svc.capabilities();
  assertEquals(caps.namespacedSync, true);
  assertEquals(caps.scopedSync, true);
  assertEquals(caps.lazyHydration, true);
});

Deno.test("capabilities advertises configRefresh", () => {
  const oci = createMockOciClient();
  const svc = new OciCacheSyncService(oci, "/tmp/unused");
  const caps = svc.capabilities();
  assertEquals(caps.configRefresh, true);
});

// -- pullChanged: dangling index entries (OCI object missing) are pruned -----

Deno.test("pullChanged: prunes dangling index entries whose OCI object is missing", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-test-dangling-",
  });
  try {
    const mock = createMockOciClient();

    const goodContent = new TextEncoder().encode("good-data");
    const danglingContent = new TextEncoder().encode("gone");

    const indexBody = encodeIndex({
      "data/good/v1/raw": {
        key: "data/good/v1/raw",
        size: goodContent.length,
        lastModified: new Date().toISOString(),
      },
      "data/dangling/v1/raw": {
        key: "data/dangling/v1/raw",
        size: danglingContent.length,
        lastModified: new Date().toISOString(),
      },
    });
    mock.storage.set(".datastore-index.json", indexBody);
    mock.storage.set("data/good/v1/raw", goodContent);
    // data/dangling/v1/raw deliberately NOT in storage — simulates
    // a gc that deleted the OCI object but left the index entry.

    const service = new OciCacheSyncService(mock, cachePath);
    const pulled = await service.pullChanged();

    // Only the good file should have been pulled.
    assertEquals(pulled, 1);

    // The dangling entry should be removed from the in-memory index.
    const state = privateState(service);
    assertExists(state.index);
    assertEquals("data/good/v1/raw" in state.index.entries, true);
    assertEquals("data/dangling/v1/raw" in state.index.entries, false);

    // The cleaned index should have been written back to OCI.
    const indexPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assert(indexPuts.length > 0, "cleaned index should be pushed to OCI");
    const writtenIndex = decodeIndex(indexPuts[indexPuts.length - 1].body);
    assertEquals("data/good/v1/raw" in writtenIndex.entries, true);
    assertEquals("data/dangling/v1/raw" in writtenIndex.entries, false);

    // The good file should exist locally.
    const localStat = await Deno.stat(join(cachePath, "data/good/v1/raw"));
    assertEquals(localStat.size, goodContent.length);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: still throws on non-NotFound errors", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-test-non404-",
  });
  try {
    const mock = createMockOciClient();

    const indexBody = encodeIndex({
      "data/file/v1/raw": {
        key: "data/file/v1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    mock.storage.set(".datastore-index.json", indexBody);
    mock.storage.set("data/file/v1/raw", new TextEncoder().encode("hello"));
    // Override getObjectStream to return an auth error instead of NotFound.
    const origGetStream = mock.getObjectStream.bind(mock);
    (mock as unknown as Record<string, unknown>).getObjectStream = (
      key: string,
      signal?: AbortSignal,
    ) => {
      if (key === "data/file/v1/raw") {
        return Promise.reject(
          new OciOperationError("Forbidden", {
            name: "OciOperationError",
            httpStatusCode: 403,
            code: "forbidden",
            bodyPreview: undefined,
            requestId: undefined,
          }),
        );
      }
      return origGetStream(key, signal);
    };

    const service = new OciCacheSyncService(mock, cachePath);
    await assertRejects(
      () => service.pullChanged(),
      Error,
      "Failed to pull",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- Two-Phase Sync Tests ---------------------------------------------------

Deno.test("capabilities: returns twoPhaseSync true", () => {
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, "/tmp/unused");
  const caps = service.capabilities();
  assertEquals(caps.twoPhaseSync, true);
});

Deno.test("preparePush: uploads files but does not write the index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2p-a-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/model-a/file1.yaml", "content-a\n");
    await seedFile(cachePath, "data/model-b/file2.yaml", "content-b\n");

    const manifest = await service.preparePush();

    const uploadedKeys = mock.puts.map((p) => p.key);
    assertEquals(
      uploadedKeys.includes("data/model-a/file1.yaml"),
      true,
      "file1 should be uploaded",
    );
    assertEquals(
      uploadedKeys.includes("data/model-b/file2.yaml"),
      true,
      "file2 should be uploaded",
    );

    const indexPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertEquals(
      indexPuts.length,
      0,
      "preparePush must NOT write the remote index",
    );

    assertExists(manifest, "manifest must be returned");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("commitPush: reads fresh index and merges manifest entries", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2p-b-" });
  try {
    const mock = createMockOciClient();

    const existingIndex = encodeIndex({
      "data/other/existing.yaml": {
        key: "data/other/existing.yaml",
        size: 10,
        lastModified: new Date().toISOString(),
      },
    });
    mock.storage.set(".datastore-index.json", existingIndex);

    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/model-a/file1.yaml", "content-a\n");
    await seedFile(cachePath, "data/other/existing.yaml", "0123456789");

    const manifest = await service.preparePush();
    const result = await service.commitPush(manifest);

    assert(
      typeof result === "number" && result > 0,
      "commitPush should return count of changed entries",
    );

    const indexPut = mock.puts.find((p) => p.key === ".datastore-index.json");
    assertExists(indexPut, "commitPush must write the remote index");

    const writtenIndex = decodeIndex(indexPut.body);
    assertExists(
      writtenIndex.entries["data/model-a/file1.yaml"],
      "new entry must be in written index",
    );
    assertExists(
      writtenIndex.entries["data/other/existing.yaml"],
      "existing entry must be preserved (merge, not replace)",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("preparePush + commitPush round-trip matches pushChanged behavior", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2p-rt-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2p-rt-b-" });
  try {
    const mockA = createMockOciClient();
    const mockB = createMockOciClient();

    await seedFile(cacheA, "data/m1/f1.yaml", "hello\n");
    await seedFile(cacheB, "data/m1/f1.yaml", "hello\n");

    const serviceA = new OciCacheSyncService(mockA, cacheA);
    await serviceA.pushChanged();

    const serviceB = new OciCacheSyncService(mockB, cacheB);
    const manifest = await serviceB.preparePush();
    await serviceB.commitPush(manifest);

    // Fresh buckets use v2 shard-first: verify both paths write _meta.json
    // and shard files with matching data entries.
    const metaA = mockA.storage.get("_index/_meta.json");
    const metaB = mockB.storage.get("_index/_meta.json");
    assertExists(metaA, "pushChanged should write _meta.json");
    assertExists(metaB, "commitPush should write _meta.json");

    const parsedMetaA = JSON.parse(new TextDecoder().decode(metaA));
    const parsedMetaB = JSON.parse(new TextDecoder().decode(metaB));
    assertEquals(parsedMetaA.version, 2, "pushChanged _meta.json must be v2");
    assertEquals(parsedMetaB.version, 2, "commitPush _meta.json must be v2");
    assertEquals(
      parsedMetaA.partitions.sort(),
      parsedMetaB.partitions.sort(),
      "both paths should produce the same partition keys",
    );
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("preparePush: fast path returns empty manifest when nothing dirty", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2p-fp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/m1/f1.yaml", "hi\n");
    await service.pushChanged();

    mock.puts.length = 0;

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    const dataPuts = mock.puts.filter((p) => p.key === "data/m1/f1.yaml");
    assertEquals(
      dataPuts.length,
      0,
      "fast path should skip file uploads",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ==========================================================================
// Shard-first index tests (swamp-club#906)
// ==========================================================================

function decodeShard(
  body: Uint8Array,
): { version: number; entries: Record<string, unknown> } {
  return JSON.parse(new TextDecoder().decode(body));
}

function decodeMeta(
  body: Uint8Array,
): { version: number; partitions: string[]; commitSeq?: number } {
  return JSON.parse(new TextDecoder().decode(body));
}

// (1) partitionKeyFromPath covers all subdirectory patterns
Deno.test("partitionKeyFromPath: data/ per-model key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(
      "data/aws/ec2/vpc/abc-123/state-main/1/raw",
    ),
    "data--aws--ec2--vpc--abc-123",
  );
});

Deno.test("partitionKeyFromPath: outputs/ per-model key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(
      "outputs/mytype/mymodel/out1/1/raw",
    ),
    "outputs--mytype--mymodel",
  );
});

Deno.test("partitionKeyFromPath: definitions-evaluated/ per-model key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(
      "definitions-evaluated/t/m/d/1/raw",
    ),
    "definitions-evaluated--t--m",
  );
});

Deno.test("partitionKeyFromPath: workflow-runs/ per-workflow key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("workflow-runs/wf-1/run/data"),
    "workflow-runs--wf-1",
  );
});

Deno.test("partitionKeyFromPath: workflows-evaluated/ single-shard key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(
      "workflows-evaluated/workflow-063a0cb1.yaml",
    ),
    "workflows-evaluated",
  );
});

Deno.test("partitionKeyFromPath: workflows-evaluated/ deeper path also works", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("workflows-evaluated/wf-2/file"),
    "workflows-evaluated",
  );
});

Deno.test("partitionKeyFromPath: root-level file returns _root", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(".catalog-export.json"),
    "_root",
  );
});

Deno.test("partitionKeyFromPath: empty string returns undefined", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(""),
    undefined,
  );
});

Deno.test("partitionKeyFromPath: single-shard directories", () => {
  for (
    const dir of [
      "auto-definitions",
      "audit",
      "telemetry",
      "logs",
      "files",
      "config",
    ]
  ) {
    assertEquals(
      OciCacheSyncService.partitionKeyFromPath(`${dir}/some/file`),
      dir,
      `${dir}/ should produce single-shard key`,
    );
  }
});

Deno.test("partitionKeyFromPath: unknown directory returns subdir as single-shard key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("unknown/dir/file"),
    "unknown",
  );
});

Deno.test("partitionKeyFromPath: legacy bundles/ prefix returns single-shard key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("bundles/1bca5430/model.js"),
    "bundles",
  );
});

Deno.test("partitionKeyFromPath: legacy vault-bundles/ prefix returns single-shard key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("vault-bundles/7c811b12/vault.js"),
    "vault-bundles",
  );
});

Deno.test("partitionKeyFromPath: legacy report-bundles/ prefix returns single-shard key", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath(
      "report-bundles/037f1885/report.js",
    ),
    "report-bundles",
  );
});

Deno.test("partitionKeyFromPath: short data/ path returns undefined", () => {
  assertEquals(
    OciCacheSyncService.partitionKeyFromPath("data/a/b"),
    undefined,
  );
});

// (2) commitPush reads/merges/writes only touched shards
Deno.test("shard-first commitPush: reads/writes only touched shards", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-sf-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await seedFile(cachePath, "data/t2/m2/d2/1/raw", "bbb\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa-updated\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });

    mock.gets.length = 0;
    mock.puts.length = 0;

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    const metaPuts = mock.puts.filter((p) => p.key === "_index/_meta.json");
    assert(metaPuts.length >= 1, "should write _meta.json");

    const meta = decodeMeta(metaPuts[metaPuts.length - 1].body);
    assertEquals(meta.version, 2, "_meta.json should be version 2");
    assert(
      typeof meta.commitSeq === "number" && meta.commitSeq > 0,
      "commitSeq should be positive",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (3) Concurrent-writer simulation (sequential with shared state)
Deno.test("shard-first commitPush: interleaved writers with disjoint models produce correct merged state", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-cw-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-cw-b-" });
  try {
    const shared = createMockOciClient();
    const serviceA = new OciCacheSyncService(shared, cacheA);
    const serviceB = new OciCacheSyncService(shared, cacheB);

    await seedFile(cacheA, "data/t1/m1/d1/1/raw", "from-A\n");
    await serviceA.pushChanged();
    await serviceA.migrateMonolithToShards();

    await seedFile(cacheB, "data/t1/m1/d1/1/raw", "from-A\n");
    await seedFile(cacheB, "data/t2/m2/d2/1/raw", "from-B\n");
    await serviceB.markDirty({ relPath: "data/t2/m2/d2/1/raw" });

    const manifestB = await serviceB.preparePush();
    await serviceB.commitPush(manifestB);

    assert(
      shared.storage.has("_index/data--t1--m1.json"),
      "t1/m1 shard should exist",
    );
    assert(
      shared.storage.has("_index/data--t2--m2.json"),
      "t2/m2 shard should exist",
    );

    const cacheC = await Deno.makeTempDir({ prefix: "ocisync-cw-c-" });
    try {
      const serviceC = new OciCacheSyncService(shared, cacheC);
      await serviceC.pullChanged();

      const stat1 = await Deno.stat(join(cacheC, "data/t1/m1/d1/1/raw"));
      const stat2 = await Deno.stat(join(cacheC, "data/t2/m2/d2/1/raw"));
      assert(stat1.size > 0, "m1 data should be pulled");
      assert(stat2.size > 0, "m2 data should be pulled");
    } finally {
      await Deno.remove(cacheC, { recursive: true });
    }
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

// (4) Unscoped pullChanged assembles from shards when _meta.json v2
Deno.test("pullChanged: unscoped pull assembles from shards when _meta.json v2", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-assemble-" });
  try {
    const mock = createMockOciClient();

    const shard1 = {
      version: 1,
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    const shard2 = {
      version: 1,
      entries: {
        "data/t2/m2/d2/1/raw": {
          key: "data/t2/m2/d2/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      "_index/data--t1--m1.json",
      new TextEncoder().encode(JSON.stringify(shard1)),
    );
    mock.storage.set(
      "_index/data--t2--m2.json",
      new TextEncoder().encode(JSON.stringify(shard2)),
    );
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(JSON.stringify({
        version: 2,
        partitions: ["data--t1--m1", "data--t2--m2"],
        commitSeq: 5,
      })),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      "data/t2/m2/d2/1/raw",
      new TextEncoder().encode("bbb\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();

    const stat1 = await Deno.stat(join(cachePath, "data/t1/m1/d1/1/raw"));
    const stat2 = await Deno.stat(join(cachePath, "data/t2/m2/d2/1/raw"));
    assert(stat1.size > 0, "m1 data should be pulled via shard assembly");
    assert(stat2.size > 0, "m2 data should be pulled via shard assembly");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (5) Backward compat: v1 _meta.json falls back to monolith
Deno.test("pullChanged: v1 _meta.json falls back to monolith", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-v1fb-" });
  try {
    const mock = createMockOciClient();

    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(JSON.stringify({
        version: 1,
        partitions: ["data--t1--m1"],
      })),
    );

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();

    const stat = await Deno.stat(join(cachePath, "data/t1/m1/d1/1/raw"));
    assert(stat.size > 0, "should pull via monolith fallback");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (6) Migration: first shard-first commit partitions monolith correctly
Deno.test("migrateMonolithToShards: partitions monolith into shards", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-migrate-" });
  try {
    const mock = createMockOciClient();

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
        "audit/log1.json": {
          key: "audit/log1.json",
          size: 10,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      "audit/log1.json",
      new TextEncoder().encode("log data\n\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards();

    assert(
      mock.storage.has("_index/_meta.json"),
      "_meta.json should exist after migration",
    );
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.version, 2, "should be version 2 after migration");
    assert(
      meta.partitions.includes("data--t1--m1"),
      "should have t1/m1 partition from monolith",
    );
    assert(
      meta.partitions.includes("audit"),
      "should have audit partition from monolith",
    );

    assert(
      mock.storage.has("_index/data--t1--m1.json"),
      "data--t1--m1 shard should exist",
    );
    assert(
      mock.storage.has("_index/audit.json"),
      "audit shard should exist",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("migrateMonolithToShards: preserves shallow-path entries", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-migrate-shallow-",
  });
  try {
    const mock = createMockOciClient();

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
        "workflows-evaluated/workflow-063a0cb1.yaml": {
          key: "workflows-evaluated/workflow-063a0cb1.yaml",
          size: 200,
          lastModified: "2026-01-01T00:00:00Z",
        },
        "workflows-evaluated/workflow-e14e03ef.yaml": {
          key: "workflows-evaluated/workflow-e14e03ef.yaml",
          size: 180,
          lastModified: "2026-01-01T00:00:00Z",
        },
        ".catalog-export.json": {
          key: ".catalog-export.json",
          size: 5800000,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    const meta = await service.migrateMonolithToShards();

    assertEquals(meta.version, 2);
    assert(
      meta.partitions.includes("workflows-evaluated"),
      "should have workflows-evaluated partition",
    );
    assert(
      meta.partitions.includes("_root"),
      "should have _root partition for root-level files",
    );
    assert(
      meta.partitions.includes("data--t1--m1"),
      "should have data partition",
    );

    assert(
      mock.storage.has("_index/workflows-evaluated.json"),
      "workflows-evaluated shard should exist",
    );
    assert(
      mock.storage.has("_index/_root.json"),
      "_root shard should exist",
    );

    const weShard = JSON.parse(
      new TextDecoder().decode(
        mock.storage.get("_index/workflows-evaluated.json")!,
      ),
    );
    assertEquals(
      Object.keys(weShard.entries).length,
      2,
      "workflows-evaluated shard should contain both entries",
    );

    const rootShard = JSON.parse(
      new TextDecoder().decode(mock.storage.get("_index/_root.json")!),
    );
    assertEquals(
      Object.keys(rootShard.entries).length,
      1,
      "_root shard should contain .catalog-export.json",
    );
    assert(
      ".catalog-export.json" in rootShard.entries,
      "_root shard should have .catalog-export.json",
    );

    let totalEntries = 0;
    for (const key of meta.partitions) {
      const shardData = JSON.parse(
        new TextDecoder().decode(mock.storage.get(`_index/${key}.json`)!),
      );
      totalEntries += Object.keys(shardData.entries).length;
    }
    assertEquals(
      totalEntries,
      4,
      "sum of shard entries must equal original entry count",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (7) Migration idempotency
Deno.test("migrateMonolithToShards: idempotent on retry with v1 meta", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-idem-" });
  try {
    const mock = createMockOciClient();

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );

    const shard = {
      version: 1,
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      "_index/data--t1--m1.json",
      new TextEncoder().encode(JSON.stringify(shard)),
    );
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(JSON.stringify({
        version: 1,
        partitions: ["data--t1--m1"],
      })),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards();

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.version, 2, "should upgrade to v2 on re-migration");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (7b) Migration with namespace scopes keys under {namespace}/_index/
Deno.test("migrateMonolithToShards: namespaced repo migrates under namespace prefix", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-migrate-ns-" });
  try {
    const mock = createMockOciClient();
    const ns = "agentic-tooling";

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
        "audit/log1.json": {
          key: "audit/log1.json",
          size: 10,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      `${ns}/.datastore-index.json`,
      new TextEncoder().encode(JSON.stringify(index)),
    );
    mock.storage.set(
      `${ns}/data/t1/m1/d1/1/raw`,
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      `${ns}/audit/log1.json`,
      new TextEncoder().encode("log data\n\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards({ namespace: ns });

    assert(
      mock.storage.has(`${ns}/_index/_meta.json`),
      "namespaced _meta.json should exist after migration",
    );
    assert(
      !mock.storage.has("_index/_meta.json"),
      "root _meta.json should NOT be created for a namespaced migration",
    );

    const meta = decodeMeta(mock.storage.get(`${ns}/_index/_meta.json`)!);
    assertEquals(meta.version, 2, "should be version 2 after migration");
    assert(
      meta.partitions.includes("data--t1--m1"),
      "should have t1/m1 partition",
    );
    assert(meta.partitions.includes("audit"), "should have audit partition");

    assert(
      mock.storage.has(`${ns}/_index/data--t1--m1.json`),
      "namespaced data--t1--m1 shard should exist",
    );
    assert(
      mock.storage.has(`${ns}/_index/audit.json`),
      "namespaced audit shard should exist",
    );
    assert(
      !mock.storage.has("_index/data--t1--m1.json"),
      "root data--t1--m1 shard should NOT exist",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (8) _meta.json recovery from listing
Deno.test("migrateMonolithToShards: recovers when shards exist but no v2 meta", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-recover-" });
  try {
    const mock = createMockOciClient();

    const shard1 = {
      version: 1,
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      "_index/data--t1--m1.json",
      new TextEncoder().encode(JSON.stringify(shard1)),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );

    const index = {
      version: 1,
      lastPulled: "2026-01-01T00:00:00Z",
      entries: {
        "data/t1/m1/d1/1/raw": {
          key: "data/t1/m1/d1/1/raw",
          size: 4,
          lastModified: "2026-01-01T00:00:00Z",
        },
      },
    };
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify(index)),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards();

    assert(
      mock.storage.has("_index/_meta.json"),
      "_meta.json should be rebuilt",
    );
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.version, 2);
    assert(
      meta.partitions.includes("data--t1--m1"),
      "should discover data--t1--m1 partition",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (9) Zero-diff fast path uses commitSeq
Deno.test("shard-first: commitSeq fast path returns 0 when matching", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-csq-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "bbb\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });
    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    mock.gets.length = 0;
    const result = await service.pullChanged();
    assertEquals(result, 0, "should return 0 on commitSeq fast-path hit");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (10) Mixed partition types in one commit
Deno.test("shard-first commitPush: mixed partition types (per-model + single-shard)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-mixed-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "data\n");
    await seedFile(cachePath, "audit/event1.json", "audit\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "data-v2\n");
    await seedFile(cachePath, "audit/event2.json", "audit2\n");
    await service.markDirty({ relPath: "data/t1/m1" });
    await service.markDirty({ relPath: "audit" });

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    assert(
      mock.storage.has("_index/data--t1--m1.json"),
      "per-model shard should exist",
    );
    assert(
      mock.storage.has("_index/audit.json"),
      "single shard should exist",
    );

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assert(
      meta.partitions.includes("data--t1--m1"),
      "partitions should include per-model key",
    );
    assert(
      meta.partitions.includes("audit"),
      "partitions should include single-shard key",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (11) Shard cleanup on deletion
Deno.test("shard-first commitPush: deleting all entries in a model unlists the partition and keeps an empty shard", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cleanup-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await seedFile(cachePath, "data/t2/m2/d2/1/raw", "bbb\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await Deno.remove(join(cachePath, "data/t1"), { recursive: true });
    await service.markDirty({ relPath: "data/t1" });

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    // The emptied shard is written empty, not deleted, matching the S3
    // extension where conditional DELETE is unreliable (swamp-club#2245).
    assertEquals(
      decodeShard(mock.storage.get("_index/data--t1--m1.json")!).entries,
      {},
      "empty shard should remain with no entries",
    );

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(
      meta.partitions.includes("data--t1--m1"),
      false,
      "deleted partition should be removed from _meta.json",
    );

    assert(
      mock.storage.has("_index/data--t2--m2.json"),
      "surviving shard should still exist",
    );
    assert(
      meta.partitions.includes("data--t2--m2"),
      "surviving partition should remain in _meta.json",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// (12) Empty shard edge case: create + delete in same manifest
Deno.test("shard-first commitPush: create and delete in same manifest produces correct shard state", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-creatdel-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d2/1/raw", "new\n");
    await Deno.remove(join(cachePath, "data/t1/m1/d1"), { recursive: true });
    await service.markDirty({ relPath: "data/t1/m1" });

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    assert(
      mock.storage.has("_index/data--t1--m1.json"),
      "shard should exist",
    );
    const shard = decodeShard(mock.storage.get("_index/data--t1--m1.json")!);
    assert(
      !("data/t1/m1/d1/1/raw" in shard.entries),
      "deleted entry should be gone",
    );
    assert(
      "data/t1/m1/d2/1/raw" in shard.entries,
      "new entry should be present",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- namespace directory exclusion (swamp-club#1033) --------------------------

Deno.test("isInsideNamespaceDir: matches first segment against set", () => {
  const dirs = new Set(["my-ns", "foreign-ns"]);
  assert(isInsideNamespaceDir("my-ns/data/file.txt", dirs));
  assert(isInsideNamespaceDir("foreign-ns/other", dirs));
  assert(!isInsideNamespaceDir("data/file.txt", dirs));
  assert(!isInsideNamespaceDir("outputs/model/1/raw", dirs));
  assert(!isInsideNamespaceDir("topfile.txt", dirs));
});

Deno.test("isInsideNamespaceDir: empty set always returns false", () => {
  const dirs = new Set<string>();
  assert(!isInsideNamespaceDir("my-ns/data/file.txt", dirs));
  assert(!isInsideNamespaceDir("data/file.txt", dirs));
});

Deno.test("pushChanged: full walk pushes bound namespace files with stripped rel (swamp-club#1280)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // Bound namespace directory — files here should be pushed
    // with the namespace prefix stripped from rel (swamp-club#1280)
    await seedFile(cachePath, "my-ns/data/model/1/raw", "hello");
    await seedFile(cachePath, "my-ns/outputs/model/1/raw", "output");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assertEquals(pushed, 2);
    assert(
      pushedKeys.includes("my-ns/data/model/1/raw"),
      "should push data with correct namespace key",
    );
    assert(
      pushedKeys.includes("my-ns/outputs/model/1/raw"),
      "should push outputs with correct namespace key",
    );
    assert(
      !pushedKeys.some((k) => k === "my-ns/my-ns/data/model/1/raw"),
      "must NOT double-prefix bound namespace files",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: bound namespace dir only — post-migration scenario (swamp-club#1280)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // After namespace migrate: data ONLY inside bound namespace dir
    await seedFile(cachePath, "my-ns/data/model/1/raw", "migrated");
    await seedFile(cachePath, "my-ns/outputs/model/1/raw", "migrated-out");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assertEquals(pushed, 2);
    assert(
      pushedKeys.includes("my-ns/data/model/1/raw"),
      "should push data from bound namespace dir",
    );
    assert(
      pushedKeys.includes("my-ns/outputs/model/1/raw"),
      "should push outputs from bound namespace dir",
    );
    assert(
      !pushedKeys.some((k) => k.startsWith("my-ns/my-ns/")),
      "must NOT double-prefix",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: scoped walk strips namespace prefix from bound namespace files (swamp-club#1280)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // File inside the bound namespace directory
    await seedFile(cachePath, "my-ns/data/model/1/raw", "scoped-data");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    // Populate dirtyPaths to trigger the scoped walk
    await svc.markDirty({
      namespace: "my-ns",
      relPath: "my-ns/data/model/1/raw",
    });
    const pushed = await svc.pushChanged({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assertEquals(pushed, 1);
    assert(
      pushedKeys.includes("my-ns/data/model/1/raw"),
      "should push with correct namespace key (not double-prefixed)",
    );
    assert(
      !pushedKeys.some((k) => k === "my-ns/my-ns/data/model/1/raw"),
      "must NOT double-prefix in scoped walk",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: full walk skips files inside foreign namespace directory (swamp-club#1033)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // Namespaced data files
    await seedFile(cachePath, "my-ns/data/model/1/raw", "hello");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    await seedFile(cachePath, "foreign-ns/data/other/1/raw", "foreign");
    await seedFile(
      cachePath,
      "foreign-ns/.namespace.json",
      JSON.stringify({
        namespace: "foreign-ns",
        repoId: "other-repo",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assertEquals(pushed, 1);
    assert(
      pushedKeys.includes("my-ns/data/model/1/raw"),
      "should push namespaced data",
    );
    assert(
      !pushedKeys.includes("my-ns/foreign-ns/data/other/1/raw"),
      "must NOT push foreign namespace file",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("preparePush: pushes bound namespace files, skips foreign (swamp-club#1280)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // Bound namespace directory — should be pushed with stripped rel
    await seedFile(cachePath, "my-ns/data/model/1/raw", "hello");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );
    // Foreign namespace directory — should still be skipped
    await seedFile(cachePath, "foreign-ns/data/other/1/raw", "foreign");
    await seedFile(
      cachePath,
      "foreign-ns/.namespace.json",
      JSON.stringify({
        namespace: "foreign-ns",
        repoId: "other",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const manifest = await svc.preparePush({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assert(
      pushedKeys.includes("my-ns/data/model/1/raw"),
      "should push data with correct key",
    );
    assert(
      !pushedKeys.some((k) => k.startsWith("my-ns/my-ns/")),
      "must NOT double-prefix bound namespace files",
    );
    assert(
      !pushedKeys.includes("my-ns/foreign-ns/data/other/1/raw"),
      "must NOT push foreign namespace",
    );

    const internal = manifest as unknown as { pushed: number };
    assertEquals(internal.pushed, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: full walk skips stale solo-layout files when namespace bound (swamp-club#1343)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // Stale solo-layout files (leftover from before namespace migration)
    await seedFile(cachePath, "data/@model/payload.yaml", "stale-content");
    await seedFile(cachePath, "outputs/@model/1/raw", "stale-output");

    // Live namespaced files
    await seedFile(cachePath, "my-ns/data/@model/payload.yaml", "live-content");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assertEquals(pushed, 1);
    assert(
      pushedKeys.includes("my-ns/data/@model/payload.yaml"),
      "should push the live namespaced file",
    );
    assert(
      !pushedKeys.some((k) => {
        const body = oci.puts.find((p) => p.key === k);
        return body &&
          new TextDecoder().decode(body.body as Uint8Array) === "stale-content";
      }),
      "must NOT push stale solo-layout content",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("preparePush: skips stale solo-layout files when namespace bound (swamp-club#1343)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    // Stale solo-layout file
    await seedFile(cachePath, "data/@model/payload.yaml", "stale");
    // Live namespaced file
    await seedFile(cachePath, "my-ns/data/@model/payload.yaml", "live");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const manifest = await svc.preparePush({ namespace: "my-ns" });

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    const internal = manifest as unknown as { pushed: number };
    assertEquals(internal.pushed, 1);
    assert(
      pushedKeys.includes("my-ns/data/@model/payload.yaml"),
      "should push the live namespaced file",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pushChanged: solo mode (no namespace) does not filter any directories (swamp-club#1033)", async () => {
  const oci = createMockOciClient();
  const cachePath = await Deno.makeTempDir();
  try {
    await seedFile(cachePath, "data/model/1/raw", "hello");
    await seedFile(cachePath, "some-dir/data/file.txt", "data");
    await seedFile(
      cachePath,
      "some-dir/.namespace.json",
      JSON.stringify({
        namespace: "some-dir",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );

    const svc = new OciCacheSyncService(oci, cachePath);
    const pushed = await svc.pushChanged();

    const pushedKeys = oci.puts
      .filter((p) =>
        !p.key.includes(".datastore-index") && !p.key.includes("_index/")
      )
      .map((p) => p.key);

    assert(pushed as number >= 2);
    assert(pushedKeys.includes("data/model/1/raw"));
    assert(pushedKeys.includes("some-dir/data/file.txt"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ==========================================================================
// swamp-club#1052: v2 shard-first write-path migration (OCI)
// ==========================================================================

function seedV2Repo(
  mock: ReturnType<typeof createMockOciClient>,
  entries: Record<
    string,
    { key: string; size: number; lastModified: string }
  >,
  commitSeq: number,
): void {
  const partitions = new Map<string, Record<string, unknown>>();
  for (const [rel, entry] of Object.entries(entries)) {
    const key = OciCacheSyncService.partitionKeyFromPath(rel);
    if (!key) continue;
    let bucket = partitions.get(key);
    if (!bucket) {
      bucket = {};
      partitions.set(key, bucket);
    }
    bucket[rel] = entry;
  }
  for (const [key, shardEntries] of partitions) {
    mock.storage.set(
      `_index/${key}.json`,
      new TextEncoder().encode(
        JSON.stringify({ version: 1, entries: shardEntries }),
      ),
    );
  }
  mock.storage.set(
    "_index/_meta.json",
    new TextEncoder().encode(JSON.stringify({
      version: 2,
      partitions: [...partitions.keys()].sort(),
      commitSeq,
    })),
  );
}

Deno.test("#1052: OCI commitPush no-op on v2 uses _meta.json, not monolith", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1052-commit-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: ts,
      },
    };
    seedV2Repo(mock, entries, 3);
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await service.pullChanged();

    mock.gets.length = 0;
    mock.puts.length = 0;
    const manifest = await service.preparePush();
    const result = await service.commitPush(manifest);

    assertEquals(result, 0, "commitPush must return 0 for no-op");
    assertEquals(
      mock.gets.includes(".datastore-index.json"),
      false,
      "commitPush no-op on v2 must NOT fetch the monolithic index",
    );
    assert(
      mock.gets.includes("_index/_meta.json"),
      "commitPush no-op on v2 must read _meta.json",
    );

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(sidecar.version, 2, "sidecar must be v2");
    assertEquals(
      sidecar.commitSeq,
      3,
      "sidecar must have commitSeq from _meta.json",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("#1052: OCI pushChanged slow path on v2 uses shard assembly, not monolith", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1052-push-" });
  try {
    const mock = createMockOciClient();
    // Pre-seed a v1 monolithic index so the first push uses the v1 path
    // (fresh empty buckets now initialize v2 directly).
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({}),
    );
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "old\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "new\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });

    try {
      await Deno.remove(join(cachePath, ".datastore-sync-state.json"));
    } catch { /* may not exist */ }

    mock.gets.length = 0;
    mock.puts.length = 0;
    const pushed = await service.pushChanged();

    assert((pushed as number) > 0, "should push the changed file");
    assertEquals(
      mock.gets.includes(".datastore-index.json"),
      false,
      "pushChanged slow path on v2 must NOT fetch the monolithic index",
    );
    assert(
      mock.gets.includes("_index/_meta.json"),
      "pushChanged slow path on v2 must read _meta.json (via shard assembly)",
    );

    const monolithPuts = mock.puts.filter((p) =>
      p.key === ".datastore-index.json"
    );
    assertEquals(
      monolithPuts.length,
      0,
      "pushChanged on v2 must NOT write the monolithic index",
    );

    const metaBody = mock.storage.get("_index/_meta.json");
    assertExists(metaBody, "_meta.json must exist after pushChanged");
    const meta = decodeMeta(metaBody);
    assertEquals(meta.version, 2, "_meta.json must remain v2");
    assert(
      typeof meta.commitSeq === "number" && meta.commitSeq > 1,
      "commitSeq must be bumped after pushChanged writeback",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("#1052: OCI preparePush slow path on v2 uses shard assembly, not monolith", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1052-prep-" });
  try {
    const mock = createMockOciClient();
    // Pre-seed a v1 monolithic index so the first push uses the v1 path
    // (fresh empty buckets now initialize v2 directly).
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({}),
    );
    const service = new OciCacheSyncService(mock, cachePath);

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "old\n");
    await service.pushChanged();
    await service.migrateMonolithToShards();

    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "new\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });

    try {
      await Deno.remove(join(cachePath, ".datastore-sync-state.json"));
    } catch { /* may not exist */ }

    mock.gets.length = 0;
    const manifest = await service.preparePush();

    assertEquals(
      mock.gets.includes(".datastore-index.json"),
      false,
      "preparePush slow path on v2 must NOT fetch the monolithic index",
    );
    assert(
      mock.gets.includes("_index/_meta.json"),
      "preparePush slow path on v2 must read _meta.json (via shard assembly)",
    );

    const data = manifest as unknown as { pushed: number };
    assert(data.pushed > 0, "preparePush should report files to push");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("#1052: OCI commitPush v2 no-op omits commitSeq when cache is incomplete", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1052-partial-",
  });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: ts,
      },
      "data/t2/m2/d2/1/raw": {
        key: "data/t2/m2/d2/1/raw",
        size: 4,
        lastModified: ts,
      },
    };
    seedV2Repo(mock, entries, 5);
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      "data/t2/m2/d2/1/raw",
      new TextEncoder().encode("bbb\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    // data/t2/m2/d2/1/raw intentionally absent

    const manifest = await service.preparePush();
    // commitPush no-op: sidecar is marked localDirty:false (nothing
    // to push), but commitSeq must NOT be set — pull fast path uses
    // commitSeq and must not skip unfetched shards (#1225).
    await service.commitPush(manifest);

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecar.localDirty,
      false,
      "sidecar must be marked localDirty:false (nothing to push)",
    );
    const sidecarHasCommitSeq = typeof sidecar.commitSeq === "number" &&
      sidecar.commitSeq > 0;
    assertEquals(
      sidecarHasCommitSeq,
      false,
      "commitPush no-op must NOT write commitSeq when local cache is incomplete",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#1913: scoped assembly must not false-positive commitSeq ---

Deno.test("#1913: OCI scoped push with incomplete cache for non-dirty shards must NOT write commitSeq", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1913-scoped-",
  });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: ts,
      },
      "data/t2/m2/d2/1/raw": {
        key: "data/t2/m2/d2/1/raw",
        size: 4,
        lastModified: ts,
      },
    };
    seedV2Repo(mock, entries, 5);
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      "data/t2/m2/d2/1/raw",
      new TextEncoder().encode("bbb\n"),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    // Partial pull: only seed ONE of the two models locally.
    // Simulates an interrupted full pull where t2/m2 was never fetched.
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");

    // Modify the locally-present file and mark it dirty — this triggers
    // the scoped assembly path (assembleDirtyShardsOnly), which only
    // reads the t1/m1 shard. The partial index won't contain t2/m2
    // entries, so localHasAllRemoteEntries would false-positive.
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "changed\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });

    const manifest = await service.preparePush();
    await service.commitPush(manifest);

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecar.localDirty,
      false,
      "sidecar must be marked localDirty:false (push succeeded)",
    );
    const hasCommitSeq = typeof sidecar.commitSeq === "number" &&
      sidecar.commitSeq > 0;
    assertEquals(
      hasCommitSeq,
      false,
      "commitSeq must NOT be written when scoped assembly hides non-dirty shards",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("#1913: OCI pushChanged v2 writeback preserves non-dirty partitions in _meta.json", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1913-meta-trunc-",
  });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: ts,
      },
      "data/t2/m2/d2/1/raw": {
        key: "data/t2/m2/d2/1/raw",
        size: 4,
        lastModified: ts,
      },
    };
    seedV2Repo(mock, entries, 5);
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );
    mock.storage.set(
      "data/t2/m2/d2/1/raw",
      new TextEncoder().encode("bbb\n"),
    );

    // Seed both files locally so the push walk finds them
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "aaa\n");
    await seedFile(cachePath, "data/t2/m2/d2/1/raw", "bbb\n");

    const service = new OciCacheSyncService(mock, cachePath);

    // Modify only one model and mark it dirty — triggers scoped assembly
    await seedFile(cachePath, "data/t1/m1/d1/1/raw", "changed\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });

    await service.pushChanged();

    // _meta.json must still list BOTH partitions
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assert(
      meta.partitions.includes("data--t1--m1"),
      "dirty partition must be in _meta.json",
    );
    assert(
      meta.partitions.includes("data--t2--m2"),
      "non-dirty partition must be preserved in _meta.json",
    );
    // Non-dirty shard must still exist in storage
    assert(
      mock.storage.has("_index/data--t2--m2.json"),
      "non-dirty shard must not be deleted",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#1277/#1329: readShard retry and error propagation ----------

Deno.test("swamp-club#1277: OCI readShard retries on transient error and succeeds", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-1277-" });
  try {
    const shardKey = "data--model--res1";
    let getAttempts = 0;

    const mock = createMockOciClient();
    const origGet = mock.getObject.bind(mock);
    (mock as unknown as Record<string, unknown>).getObject = (
      key: string,
      signal?: AbortSignal,
    ) => {
      if (key === `_index/${shardKey}.json`) {
        getAttempts++;
        if (getAttempts === 1) {
          return Promise.reject(makeOciErr(503));
        }
      }
      return origGet(key, signal);
    };

    const entry = {
      "data/model/res1/payload.yaml": {
        key: "data/model/res1/payload.yaml",
        size: 10,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [shardKey], commitSeq: 1 }),
      ),
    );
    mock.storage.set(
      `_index/${shardKey}.json`,
      new TextEncoder().encode(JSON.stringify({ version: 1, entries: entry })),
    );
    mock.storage.set(
      "data/model/res1/payload.yaml",
      new TextEncoder().encode("content"),
    );

    await seedFile(cachePath, "data/model/res1/payload.yaml", "content");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged();

    assert(getAttempts >= 2, "readShard must have retried after transient 503");
    const monolithPuts = mock.puts.filter(
      (p) => p.key === ".datastore-index.json",
    );
    assertEquals(
      monolithPuts.length,
      0,
      "must NOT fall back to v1 monolith after successful retry",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#1329: OCI assembleIndexFromShards throws on persistent transient failure", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-1329-" });
  try {
    const shardKey = "data--model--res1";

    const mock = createMockOciClient();
    const origGet = mock.getObject.bind(mock);
    (mock as unknown as Record<string, unknown>).getObject = (
      key: string,
      signal?: AbortSignal,
    ) => {
      if (key === `_index/${shardKey}.json`) {
        return Promise.reject(makeOciErr(503));
      }
      return origGet(key, signal);
    };

    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [shardKey], commitSeq: 1 }),
      ),
    );
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/model/res1/payload.yaml": {
          key: "data/model/res1/payload.yaml",
          size: 10,
          lastModified: new Date().toISOString(),
        },
      }),
    );

    await seedFile(cachePath, "data/model/res1/payload.yaml", "content");

    const service = new OciCacheSyncService(mock, cachePath);
    let caught: unknown;
    try {
      await service.pushChanged();
    } catch (e) {
      caught = e;
    }
    assert(
      caught instanceof Error,
      "pushChanged must throw on persistent shard failure",
    );
    assert(
      (caught as Error).message.includes("Failed to read shard"),
      `error must describe shard failure, got: ${(caught as Error).message}`,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#1277: OCI readPartitionMeta re-throws non-NotFoundError errors", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-meta-" });
  try {
    const mock = createMockOciClient();
    const origGet = mock.getObject.bind(mock);
    (mock as unknown as Record<string, unknown>).getObject = (
      key: string,
      signal?: AbortSignal,
    ) => {
      if (key === "_index/_meta.json") {
        return Promise.reject(makeOciErr(503));
      }
      return origGet(key, signal);
    };

    await seedFile(cachePath, "data/model/res1/payload.yaml", "content");

    const service = new OciCacheSyncService(mock, cachePath);
    let caught: unknown;
    try {
      await service.pushChanged();
    } catch (e) {
      caught = e;
    }
    assert(
      caught instanceof Error,
      "pushChanged must throw when readPartitionMeta gets a transient error",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#1320: migrateRootDataToNamespace namespace isolation -------

Deno.test("swamp-club#1320: OCI migrateRootDataToNamespace excludes foreign namespace data", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-1320-" });
  try {
    const mock = createMockOciClient();

    // Seed namespaced index so hasNamespacedIndex guard passes
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({
        "data/@my-model/payload.yaml": {
          key: "data/@my-model/payload.yaml",
          size: 7,
          lastModified: new Date().toISOString(),
        },
      }),
    );

    // Own data at root
    mock.storage.set(
      "data/@my-model/payload.yaml",
      new TextEncoder().encode("my data"),
    );
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@my-model/payload.yaml": {
          key: "data/@my-model/payload.yaml",
          size: 7,
          lastModified: new Date().toISOString(),
        },
      }),
    );

    // Foreign namespace with name in DATA_SUBDIRS
    mock.storage.set(
      "audit/.namespace.json",
      new TextEncoder().encode(JSON.stringify({ namespace: "audit" })),
    );
    mock.storage.set(
      "audit/@their-model/report.yaml",
      new TextEncoder().encode("foreign"),
    );

    await seedFile(cachePath, "data/@my-model/payload.yaml", "my data");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged({ namespace: "my-ns" });

    const foreignMigrated = mock.storage.has(
      "my-ns/audit/@their-model/report.yaml",
    );
    assertEquals(
      foreignMigrated,
      false,
      "foreign namespace data must NOT be migrated under my-ns/",
    );

    const ownMigrated = mock.storage.has("my-ns/data/@my-model/payload.yaml");
    assert(ownMigrated, "own root data must be migrated under my-ns/");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#1320: OCI migrateRootDataToNamespace skips when no namespaced index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-1320b-" });
  try {
    const mock = createMockOciClient();

    // Root data from another repo — no namespaced index exists
    mock.storage.set(
      "data/@foreign/payload.yaml",
      new TextEncoder().encode("foreign"),
    );
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/@foreign/payload.yaml": {
          key: "data/@foreign/payload.yaml",
          size: 7,
          lastModified: new Date().toISOString(),
        },
      }),
    );

    await seedFile(cachePath, "data/@own/payload.yaml", "own");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged({ namespace: "fresh-ns" });

    // Foreign root data must NOT be copied under fresh-ns/
    const foreignMigrated = mock.storage.has(
      "fresh-ns/data/@foreign/payload.yaml",
    );
    assertEquals(
      foreignMigrated,
      false,
      "fresh namespace must not migrate foreign root data",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- repairNamespaceContamination -------------------------------------------

Deno.test("repairNamespaceContamination: dryRun detects foreign objects without deleting", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-repair-dry-" });
  try {
    const mock = createMockOciClient();
    const enc = (s: string) => new TextEncoder().encode(s);

    // Own namespace data
    mock.storage.set("dwh-infra/data/@my-model/payload.yaml", enc("own-data"));
    mock.storage.set("dwh-infra/.datastore-index.json", encodeIndex({}));
    mock.storage.set("dwh-infra/.namespace.json", enc("{}"));

    // Foreign namespace marker at top level
    mock.storage.set("asdlc/.namespace.json", enc("{}"));

    // Foreign objects nested under our namespace
    mock.storage.set("dwh-infra/asdlc/data/@model/file.yaml", enc("foreign-1"));
    mock.storage.set("dwh-infra/asdlc/data/@model/meta.yaml", enc("foreign-2"));

    const service = new OciCacheSyncService(mock, cachePath);
    const result = await service.repairNamespaceContamination({
      namespace: "dwh-infra",
      dryRun: true,
    });

    assertEquals(result.totalForeignObjects, 2);
    assertEquals(result.deleted, 0);
    assertEquals(result.foreignNamespaces.length, 1);
    assertEquals(result.foreignNamespaces[0].namespace, "asdlc");
    assertEquals(result.foreignNamespaces[0].objectCount, 2);

    // Foreign objects still exist
    assert(mock.storage.has("dwh-infra/asdlc/data/@model/file.yaml"));
    assert(mock.storage.has("dwh-infra/asdlc/data/@model/meta.yaml"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("repairNamespaceContamination: dryRun defaults to true", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-repair-default-",
  });
  try {
    const mock = createMockOciClient();
    const enc = (s: string) => new TextEncoder().encode(s);

    mock.storage.set("ns1/.namespace.json", enc("{}"));
    mock.storage.set("ns1/.datastore-index.json", encodeIndex({}));
    mock.storage.set("ns2/.namespace.json", enc("{}"));
    mock.storage.set("ns1/ns2/data/@m/f.yaml", enc("foreign"));

    const service = new OciCacheSyncService(mock, cachePath);
    const result = await service.repairNamespaceContamination({
      namespace: "ns1",
    });

    assertEquals(result.totalForeignObjects, 1);
    assertEquals(result.deleted, 0);
    assert(mock.storage.has("ns1/ns2/data/@m/f.yaml"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("repairNamespaceContamination: live repair deletes foreign objects and rebuilds index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-repair-live-" });
  try {
    const mock = createMockOciClient();
    const enc = (s: string) => new TextEncoder().encode(s);

    // Own data
    mock.storage.set("dwh-infra/data/@my-model/payload.yaml", enc("own-data"));
    mock.storage.set("dwh-infra/.namespace.json", enc("{}"));

    // Foreign namespace markers
    mock.storage.set("asdlc/.namespace.json", enc("{}"));
    mock.storage.set("other-ns/.namespace.json", enc("{}"));

    // Foreign objects under our namespace
    mock.storage.set("dwh-infra/asdlc/data/@model/file.yaml", enc("foreign-1"));
    mock.storage.set("dwh-infra/asdlc/data/@model/meta.yaml", enc("foreign-2"));
    mock.storage.set(
      "dwh-infra/other-ns/outputs/report.json",
      enc("foreign-3"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    const result = await service.repairNamespaceContamination({
      namespace: "dwh-infra",
      dryRun: false,
    });

    assertEquals(result.totalForeignObjects, 3);
    assertEquals(result.deleted, 3);
    assertEquals(result.foreignNamespaces.length, 2);

    // Foreign objects deleted
    assertEquals(
      mock.storage.has("dwh-infra/asdlc/data/@model/file.yaml"),
      false,
    );
    assertEquals(
      mock.storage.has("dwh-infra/asdlc/data/@model/meta.yaml"),
      false,
    );
    assertEquals(
      mock.storage.has("dwh-infra/other-ns/outputs/report.json"),
      false,
    );

    // Own data untouched
    assert(mock.storage.has("dwh-infra/data/@my-model/payload.yaml"));

    // Foreign namespace markers untouched
    assert(mock.storage.has("asdlc/.namespace.json"));
    assert(mock.storage.has("other-ns/.namespace.json"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("repairNamespaceContamination: clean namespace returns zero counts", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-repair-clean-" });
  try {
    const mock = createMockOciClient();
    const enc = (s: string) => new TextEncoder().encode(s);

    mock.storage.set("my-ns/data/@model/payload.yaml", enc("own-data"));
    mock.storage.set("my-ns/.namespace.json", enc("{}"));
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    mock.storage.set("other/.namespace.json", enc("{}"));

    const service = new OciCacheSyncService(mock, cachePath);
    const result = await service.repairNamespaceContamination({
      namespace: "my-ns",
      dryRun: true,
    });

    assertEquals(result.totalForeignObjects, 0);
    assertEquals(result.deleted, 0);
    assertEquals(result.foreignNamespaces.length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("repairNamespaceContamination: no namespace returns empty summary", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-repair-nons-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const result = await service.repairNamespaceContamination();

    assertEquals(result.totalForeignObjects, 0);
    assertEquals(result.deleted, 0);
    assertEquals(result.foreignNamespaces.length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// controlPlaneStore
// ---------------------------------------------------------------------------

Deno.test("controlPlaneStore: put and get round-trip", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode('{"alive":true}');
    await store.put("heartbeats/inst-1", payload);

    assertEquals(mock.storage.has("_control/heartbeats/inst-1"), true);

    const result = await store.get("heartbeats/inst-1");
    assertExists(result);
    assertEquals(new TextDecoder().decode(result), '{"alive":true}');
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: get missing key returns null", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const result = await store.get("no-such-key");
    assertEquals(result, null);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: delete removes key", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("data");
    await store.put("pending-runs/run-1", payload);
    assertEquals(mock.storage.has("_control/pending-runs/run-1"), true);

    await store.delete("pending-runs/run-1");
    assertEquals(mock.storage.has("_control/pending-runs/run-1"), false);

    const result = await store.get("pending-runs/run-1");
    assertEquals(result, null);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: delete is idempotent", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    await store.delete("nonexistent/key");
    await store.delete("nonexistent/key");
    assertEquals(mock.deletes.length, 2);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: list returns keys with _control/ prefix stripped", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    await store.put("heartbeats/inst-1", new TextEncoder().encode("a"));
    await store.put("heartbeats/inst-2", new TextEncoder().encode("b"));
    await store.put("pending-runs/run-1", new TextEncoder().encode("c"));

    const heartbeats = await store.list("heartbeats/");
    assertEquals(heartbeats.sort(), ["heartbeats/inst-1", "heartbeats/inst-2"]);

    const pending = await store.list("pending-runs/");
    assertEquals(pending, ["pending-runs/run-1"]);

    const all = await store.list("");
    assertEquals(all.sort(), [
      "heartbeats/inst-1",
      "heartbeats/inst-2",
      "pending-runs/run-1",
    ]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: list returns empty array when no keys match", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const result = await store.list("nonexistent/");
    assertEquals(result, []);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: namespace scoping puts keys under {namespace}/_control/", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-ns-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });

    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("heartbeat");
    await store.put("heartbeats/inst-1", payload);

    assertEquals(mock.storage.has("my-ns/_control/heartbeats/inst-1"), true);
    assertEquals(mock.storage.has("_control/heartbeats/inst-1"), false);

    const result = await store.get("heartbeats/inst-1");
    assertExists(result);
    assertEquals(new TextDecoder().decode(result), "heartbeat");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: namespace scoping on list strips {namespace}/_control/", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-ns-list-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });

    const store = service.controlPlaneStore();
    await store.put("heartbeats/a", new TextEncoder().encode("1"));
    await store.put("heartbeats/b", new TextEncoder().encode("2"));

    const keys = await store.list("heartbeats/");
    assertEquals(keys.sort(), ["heartbeats/a", "heartbeats/b"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: namespace scoping on delete", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-ns-del-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });

    const store = service.controlPlaneStore();
    await store.put("runs/r1", new TextEncoder().encode("x"));
    await store.delete("runs/r1");

    assertEquals(mock.storage.has("my-ns/_control/runs/r1"), false);
    assertEquals(await store.get("runs/r1"), null);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: putIfAbsent on new key returns true", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-pia-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("claim-data");
    const result = await store.putIfAbsent("claims/job-1", payload);
    assertEquals(result, true);

    const stored = await store.get("claims/job-1");
    assertExists(stored);
    assertEquals(new TextDecoder().decode(stored), "claim-data");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: putIfAbsent on existing key returns false and does not overwrite", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-pia-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const original = new TextEncoder().encode("original");
    await store.put("claims/job-1", original);

    const replacement = new TextEncoder().encode("replacement");
    const result = await store.putIfAbsent("claims/job-1", replacement);
    assertEquals(result, false);

    const stored = await store.get("claims/job-1");
    assertExists(stored);
    assertEquals(new TextDecoder().decode(stored), "original");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: putIfAbsent after delete returns true", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-pia-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("first");
    await store.put("claims/job-1", payload);
    await store.delete("claims/job-1");

    const reclaimed = new TextEncoder().encode("reclaimed");
    const result = await store.putIfAbsent("claims/job-1", reclaimed);
    assertEquals(result, true);

    const stored = await store.get("claims/job-1");
    assertExists(stored);
    assertEquals(new TextDecoder().decode(stored), "reclaimed");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: putIfAbsent namespace scoping", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-pia-ns-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });

    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("namespaced");
    const result = await store.putIfAbsent("claims/job-1", payload);
    assertEquals(result, true);

    assertEquals(mock.storage.has("my-ns/_control/claims/job-1"), true);
    assertEquals(mock.storage.has("_control/claims/job-1"), false);

    const second = await store.putIfAbsent(
      "claims/job-1",
      new TextEncoder().encode("x"),
    );
    assertEquals(second, false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("capabilities includes controlPlane: true", () => {
  const mock = createMockOciClient();
  const service = new OciCacheSyncService(mock, "/tmp/unused");
  const caps = service.capabilities();
  assertEquals(caps.controlPlane, true);
});

Deno.test("isInternalCacheFile excludes _control/ paths", () => {
  assert(isInternalCacheFile("_control"));
  assert(isInternalCacheFile("_control/heartbeats/inst-1"));
  assert(isInternalCacheFile("_control/pending-runs/run-1"));
  assert(!isInternalCacheFile("data/control-panel/file.yaml"));
});

// -- swamp-club#1889: controlPlaneStore binding, stale prefix, and control-plane migration --

Deno.test("controlPlaneStore: binding protocol — solo mode binds undefined", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-bind-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    const store = service.controlPlaneStore();

    const payload = new TextEncoder().encode("solo");
    await store.put("heartbeats/inst-1", payload);

    assertEquals(
      mock.storage.has("_control/heartbeats/inst-1"),
      true,
      "solo mode must write to root _control/",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: respects namespace when bound via pullChanged", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-ns-put-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });

    const store = service.controlPlaneStore();
    await store.put("key", new TextEncoder().encode("x"));

    assertEquals(
      mock.storage.has("my-ns/_control/key"),
      true,
      "put must use the bound namespace prefix",
    );
    assertEquals(
      mock.storage.has("_control/key"),
      false,
      "put must not write to root",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: binding protocol — solo then namespace throws mismatch", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-solo-ns-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);

    const store = service.controlPlaneStore();
    await store.put("heartbeats/inst-1", new TextEncoder().encode("solo"));
    assertEquals(mock.storage.has("_control/heartbeats/inst-1"), true);

    await assertRejects(
      () => service.pullChanged({ namespace: "my-ns" }),
      Error,
      "Namespace mismatch",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: list uses current namespace, not stale prefix", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-list-lazy-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    mock.storage.set(
      "my-ns/_control/heartbeats/a",
      new TextEncoder().encode("1"),
    );
    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged({ namespace: "my-ns" });
    const nsStore = service.controlPlaneStore();

    const keys = await nsStore.list("heartbeats/");
    assertEquals(
      keys,
      ["heartbeats/a"],
      "list() must scan namespaced prefix, not root",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: migration copies root _control/ keys to namespace", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-migrate-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    mock.storage.set(
      "_control/token-encryption-key",
      new TextEncoder().encode("secret-key"),
    );
    mock.storage.set(
      "_control/heartbeats/inst-1",
      new TextEncoder().encode("beat"),
    );
    mock.storage.set(
      "my-ns/.namespace.json",
      new TextEncoder().encode(JSON.stringify({
        namespace: "my-ns",
        repoId: "repo-1",
        registeredAt: new Date().toISOString(),
      })),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged({ namespace: "my-ns" });

    assertEquals(
      mock.storage.has("my-ns/_control/token-encryption-key"),
      true,
      "migration must copy root _control/ keys to {namespace}/_control/",
    );
    assertEquals(
      mock.storage.has("my-ns/_control/heartbeats/inst-1"),
      true,
      "migration must copy nested root _control/ keys",
    );
    assertEquals(
      mock.storage.has("_control/token-encryption-key"),
      false,
      "migration must delete root-level originals after copy",
    );
    assertEquals(
      mock.storage.has("_control/heartbeats/inst-1"),
      false,
      "migration must delete nested root-level originals",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("controlPlaneStore: migration skips when no namespaced index (fresh namespace)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-nomigrate-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "_control/token-encryption-key",
      new TextEncoder().encode("other-tenant-secret"),
    );
    mock.storage.set(
      "my-ns/.namespace.json",
      new TextEncoder().encode(JSON.stringify({
        namespace: "my-ns",
        repoId: "repo-1",
        registeredAt: new Date().toISOString(),
      })),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged({ namespace: "my-ns" });

    assertEquals(
      mock.storage.has("_control/token-encryption-key"),
      true,
      "root _control/ keys must not be migrated when no namespaced index exists",
    );
    assertEquals(
      mock.storage.has("my-ns/_control/token-encryption-key"),
      false,
      "keys must not appear under namespace when guard prevents migration",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#1556: localHasAllRemoteEntries must use localRelPath in namespaced mode --

function seedV2RepoNamespaced(
  mock: ReturnType<typeof createMockOciClient>,
  namespace: string,
  entries: Record<
    string,
    { key: string; size: number; lastModified: string }
  >,
  commitSeq: number,
): void {
  const partitions = new Map<string, Record<string, unknown>>();
  for (const [rel, entry] of Object.entries(entries)) {
    const key = OciCacheSyncService.partitionKeyFromPath(rel);
    if (!key) continue;
    let bucket = partitions.get(key);
    if (!bucket) {
      bucket = {};
      partitions.set(key, bucket);
    }
    bucket[rel] = entry;
  }
  for (const [key, shardEntries] of partitions) {
    mock.storage.set(
      `${namespace}/_index/${key}.json`,
      new TextEncoder().encode(
        JSON.stringify({ version: 1, entries: shardEntries }),
      ),
    );
  }
  mock.storage.set(
    `${namespace}/_index/_meta.json`,
    new TextEncoder().encode(JSON.stringify({
      version: 2,
      partitions: [...partitions.keys()].sort(),
      commitSeq,
    })),
  );
}

Deno.test("swamp-club#1556: commitPush marks sidecar clean in namespaced mode when all files present", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-1556-ns-clean-",
  });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: ts,
      },
    };
    seedV2RepoNamespaced(mock, "my-ns", entries, 5);
    mock.storage.set(
      "my-ns/data/t1/m1/d1/1/raw",
      new TextEncoder().encode("aaa\n"),
    );

    await seedFile(cachePath, "my-ns/data/t1/m1/d1/1/raw", "aaa\n");
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );
    // Seed a sidecar with dataKeyMigrated=true so preparePush skips the
    // migration codepath (which unconditionally writes localDirty=false)
    // and instead exercises the localHasAllRemoteEntries check.
    await seedFile(
      cachePath,
      ".datastore-sync-state.json",
      JSON.stringify({
        version: 2,
        remoteIndexETag: "",
        lastVerifiedAt: "",
        localDirty: true,
        dirtyPaths: [],
        bulkInvalidated: false,
        lazyPullActive: false,
        dirtyPathsOverflowed: false,
        dataKeyMigrated: true,
      }),
    );

    const service = new OciCacheSyncService(mock, cachePath);

    const manifest = await service.preparePush({ namespace: "my-ns" });
    await service.commitPush(manifest, { namespace: "my-ns" });

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecar.localDirty,
      false,
      "sidecar must be marked clean when all remote entries exist locally under the namespace",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- markDirty must preserve commitSeq (swamp-club#1877) ------------------

Deno.test("markDirty: preserves commitSeq through buildV2State rebuild", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-commitseq-" });
  try {
    const mock = createMockOciClient();
    await mock.putObject(".datastore-index.json", encodeIndex({}));

    // Plant a v2 sidecar with commitSeq already armed, simulating a
    // prior run that completed the full sync cycle.
    await seedFile(
      cachePath,
      ".datastore-sync-state.json",
      JSON.stringify({
        version: 2,
        remoteIndexEtag: "",
        lastVerifiedAt: new Date().toISOString(),
        localDirty: false,
        dirtyPaths: [],
        bulkInvalidated: false,
        lazyPullActive: false,
        commitSeq: 5,
      }),
    );

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecarBefore = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(sidecarBefore.commitSeq, 5, "precondition: commitSeq armed");

    const service = new OciCacheSyncService(mock, cachePath);

    // Simulate a local write that triggers markDirty.
    await service.markDirty({ relPath: "data/@org/m/id" });

    const sidecarAfter = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecarAfter.localDirty,
      true,
      "markDirty must set localDirty",
    );
    assertEquals(
      sidecarAfter.commitSeq,
      5,
      "markDirty must preserve commitSeq (swamp-club#1877)",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// Helper: compute SHA-256 hex string matching the production code's format.
// ---------------------------------------------------------------------------
async function sha256Hex(content: string): Promise<string> {
  const data = new TextEncoder().encode(content);
  const hashBuffer = await crypto.subtle.digest("SHA-256", data);
  return Array.from(new Uint8Array(hashBuffer))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

// ---------------------------------------------------------------------------
// #1771: pullChanged must detect same-size content changes via sha256
// ---------------------------------------------------------------------------

Deno.test("pullChanged: re-downloads same-size file when sha256 differs (swamp-club#1771)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1771-a-" });
  try {
    const mock = createMockOciClient();

    const oldContent = "AAAA";
    const newContent = "BBBB";
    const newHash = await sha256Hex(newContent);

    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/m/rec/raw": {
          key: "data/m/rec/raw",
          size: 4,
          lastModified: new Date().toISOString(),
          sha256: newHash,
        },
      }),
    );
    mock.storage.set("data/m/rec/raw", new TextEncoder().encode(newContent));

    await seedFile(cachePath, "data/m/rec/raw", oldContent);

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();

    const result = await Deno.readTextFile(join(cachePath, "data/m/rec/raw"));
    assertEquals(
      result,
      newContent,
      "pullChanged must re-download when sha256 differs",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: skips download when sha256 matches (swamp-club#1771)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1771-b-" });
  try {
    const mock = createMockOciClient();

    const content = "AAAA";
    const hash = await sha256Hex(content);

    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/m/rec/raw": {
          key: "data/m/rec/raw",
          size: 4,
          lastModified: new Date().toISOString(),
          sha256: hash,
        },
      }),
    );
    mock.storage.set("data/m/rec/raw", new TextEncoder().encode(content));

    await seedFile(cachePath, "data/m/rec/raw", content);

    const service = new OciCacheSyncService(mock, cachePath);
    mock.gets.length = 0;
    await service.pullChanged();

    const dataGets = mock.gets.filter((k) => k === "data/m/rec/raw");
    assertEquals(
      dataGets.length,
      0,
      "pullChanged must skip download when sha256 matches",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("pullChanged: falls back to size-only when index has no sha256 (swamp-club#1771)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1771-c-" });
  try {
    const mock = createMockOciClient();

    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/m/rec/raw": {
          key: "data/m/rec/raw",
          size: 4,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    mock.storage.set("data/m/rec/raw", new TextEncoder().encode("BBBB"));

    await seedFile(cachePath, "data/m/rec/raw", "AAAA");

    const service = new OciCacheSyncService(mock, cachePath);
    mock.gets.length = 0;
    await service.pullChanged();

    const dataGets = mock.gets.filter((k) => k === "data/m/rec/raw");
    assertEquals(
      dataGets.length,
      0,
      "no sha256 in index → size-only, no download",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// #1747: isRetryableError must treat 409 as retryable
// ---------------------------------------------------------------------------

Deno.test("isRetryableError: 409 is retryable (swamp-club#1747)", () => {
  assertEquals(
    isRetryableError(makeOciErr(409)),
    true,
    "409 must be retryable",
  );
});

Deno.test("retryWithBackoff: retries on 409 and succeeds (swamp-club#1747)", async () => {
  let attempts = 0;
  const result = await retryWithBackoff(
    () => {
      attempts++;
      if (attempts < 3) {
        return Promise.reject(makeOciErr(409));
      }
      return Promise.resolve("ok");
    },
    { baseDelayMs: 1, maxAttempts: 5 },
  );
  assertEquals(result, "ok");
  assertEquals(attempts, 3, "should have retried twice before succeeding");
});

// ---------------------------------------------------------------------------
// #1760: pullChanged sha256 check prevents the stale-pointer rollback
// scenario end-to-end.
// ---------------------------------------------------------------------------

Deno.test("pullChanged + pushChanged: stale latest pointer is corrected, not pushed (swamp-club#1760)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-1760-" });
  try {
    const mock = createMockOciClient();

    const newHash = await sha256Hex("8");

    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/type/model/rec/latest": {
          key: "data/type/model/rec/latest",
          size: 1,
          lastModified: new Date().toISOString(),
          sha256: newHash,
        },
      }),
    );
    mock.storage.set(
      "data/type/model/rec/latest",
      new TextEncoder().encode("8"),
    );

    await seedFile(cachePath, "data/type/model/rec/latest", "6");

    const service = new OciCacheSyncService(mock, cachePath);

    await service.pullChanged();

    const localAfterPull = await Deno.readTextFile(
      join(cachePath, "data/type/model/rec/latest"),
    );
    assertEquals(
      localAfterPull,
      "8",
      "pullChanged must re-download when sha256 differs (was '6', remote is '8')",
    );

    mock.puts.length = 0;
    await service.pushChanged();

    const latestPuts = mock.puts.filter((p) =>
      p.key === "data/type/model/rec/latest"
    );
    assertEquals(
      latestPuts.length,
      0,
      "pushChanged must not re-push the pointer after pullChanged corrected it",
    );

    const remoteAfterSync = new TextDecoder().decode(
      mock.storage.get("data/type/model/rec/latest"),
    );
    assertEquals(
      remoteAfterSync,
      "8",
      "remote pointer must not be rolled back",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#2063: stale shard entries cleaned on pullChanged 404 --------

Deno.test("swamp-club#2063: pullChanged with shard-first path removes stale entries from shards on 404", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2063-" });
  try {
    const mock = createMockOciClient();

    // Set up a v2 shard index with one valid entry and one stale entry.
    const validEntry = {
      key: "config/settings.yaml",
      size: 10,
      lastModified: new Date().toISOString(),
    };
    const staleEntry = {
      key: "config/models/_instances/gone.yaml",
      size: 20,
      lastModified: new Date().toISOString(),
    };

    const shardEntries = {
      "config/settings.yaml": validEntry,
      "config/models/_instances/gone.yaml": staleEntry,
    };
    const shardBody = new TextEncoder().encode(
      JSON.stringify({ version: 1, entries: shardEntries }),
    );
    mock.storage.set("_index/config.json", shardBody);

    const metaBody = new TextEncoder().encode(
      JSON.stringify({ version: 2, partitions: ["config"], commitSeq: 5 }),
    );
    mock.storage.set("_index/_meta.json", metaBody);

    // Seed the valid file in the remote (so pullFile succeeds for it).
    mock.storage.set(
      "config/settings.yaml",
      new TextEncoder().encode("valid: yes"),
    );
    // Do NOT seed "config/models/_instances/gone.yaml" — it will 404.

    const service = new OciCacheSyncService(mock, cachePath);
    const pulled = await service.pullChanged();

    // Only the valid file should have been pulled.
    assertEquals(pulled, 1, "only the valid file should be pulled");

    // Verify the shard was rewritten without the stale entry.
    const updatedShard = mock.storage.get("_index/config.json");
    assertExists(updatedShard, "config shard must be rewritten");
    const parsedShard = JSON.parse(new TextDecoder().decode(updatedShard));
    assertEquals(
      parsedShard.entries["config/settings.yaml"] !== undefined,
      true,
      "valid entry must survive in shard",
    );
    assertEquals(
      parsedShard.entries["config/models/_instances/gone.yaml"],
      undefined,
      "stale entry must be removed from shard",
    );

    // Verify commitSeq was bumped.
    const updatedMeta = mock.storage.get("_index/_meta.json");
    assertExists(updatedMeta, "_meta.json must be rewritten");
    const parsedMeta = JSON.parse(new TextDecoder().decode(updatedMeta));
    assertEquals(
      parsedMeta.commitSeq,
      6,
      "commitSeq must be bumped from 5 to 6",
    );

    // Second pullChanged must NOT re-request the stale key.
    mock.gets.length = 0;
    const pulled2 = await service.pullChanged();
    assertEquals(pulled2, 0, "second pull should have nothing to do");
    const staleGets = mock.gets.filter((k: string) =>
      k.includes("_instances/gone.yaml")
    );
    assertEquals(
      staleGets.length,
      0,
      "stale key must not be re-requested on second pull",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#1931: commitSeq fast path must arm after clean v2 pull -------

Deno.test("swamp-club#1931: OCI pullChanged on v2 shard-first writes commitSeq to sidecar, next pull is fast-pathed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-1931-" });
  try {
    const mock = createMockOciClient();

    const shardKey = "data--t1--m1--d1";
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [shardKey], commitSeq: 5 }),
      ),
    );
    mock.storage.set(
      `_index/${shardKey}.json`,
      new TextEncoder().encode(JSON.stringify({ version: 1, entries })),
    );
    mock.storage.set(
      "data/t1/m1/d1/1/raw",
      new TextEncoder().encode("data"),
    );

    const svc = new OciCacheSyncService(mock, cachePath);

    const pulled = await svc.pullChanged();
    assertEquals(pulled, 1);

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecar.commitSeq,
      5,
      "sidecar must have commitSeq from _meta.json",
    );

    mock.gets.length = 0;
    const result = await svc.pullChanged();
    assertEquals(result, 0, "second pull must hit fast path");
    const metaGets = mock.gets.filter((k: string) => k === "_index/_meta.json");
    assertEquals(
      metaGets.length,
      1,
      "fast path reads _meta.json once to compare commitSeq",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#2091: skip root migration when v2 shards assembled -----------

Deno.test("swamp-club#2091: OCI preparePush skips root migration when v2 shard index exists", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-2091-" });
  try {
    const mock = createMockOciClient();

    const shardKey = "data--t1--m1--d1";
    const entries = {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 4,
        lastModified: new Date().toISOString(),
      },
    };
    mock.storage.set(
      "my-ns/_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [shardKey], commitSeq: 1 }),
      ),
    );
    mock.storage.set(
      `my-ns/_index/${shardKey}.json`,
      new TextEncoder().encode(JSON.stringify({ version: 1, entries })),
    );
    mock.storage.set(
      "my-ns/data/t1/m1/d1/1/raw",
      new TextEncoder().encode("data"),
    );
    mock.storage.set(
      ".datastore-index.json",
      new TextEncoder().encode(JSON.stringify({ version: 1, entries: {} })),
    );

    await seedFile(cachePath, "my-ns/data/t1/m1/d1/1/raw", "data");

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.markDirty({ relPath: "my-ns/data/t1/m1/d1/1/raw" });
    await svc.preparePush({ namespace: "my-ns" });

    const rootIndexGets = mock.gets.filter(
      (k: string) => k === ".datastore-index.json",
    );
    assertEquals(
      rootIndexGets.length,
      0,
      "must not read root .datastore-index.json when v2 shards exist",
    );

    const sidecarPath = join(cachePath, ".datastore-sync-state.json");
    const sidecar = JSON.parse(await Deno.readTextFile(sidecarPath));
    assertEquals(
      sidecar.dataKeyMigrated,
      true,
      "dataKeyMigrated must be set when v2 shards are in place",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#2033: listing failure graceful fallback -----------------------

Deno.test("swamp-club#2033: OCI pullChanged falls back to per-file behavior when listing fails", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-2033fb-" });
  try {
    const mock = createMockOciClient();

    const indexBody = encodeIndex({
      "data/f/v1/raw": {
        key: "data/f/v1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    mock.storage.set(".datastore-index.json", indexBody);
    mock.storage.set("data/f/v1/raw", new TextEncoder().encode("hello"));

    (mock as unknown as Record<string, unknown>).listAllObjects = () => {
      return Promise.reject(
        new OciOperationError("Forbidden", {
          name: "OciOperationError",
          httpStatusCode: 403,
          code: "forbidden",
          bodyPreview: undefined,
          requestId: undefined,
        }),
      );
    };

    const svc = new OciCacheSyncService(mock, cachePath);
    const pulled = await svc.pullChanged();
    assertEquals(pulled, 1, "must still pull files when listing fails");

    const content = await Deno.readTextFile(join(cachePath, "data/f/v1/raw"));
    assertEquals(content, "hello");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2033: OCI pullChanged prunes stale entries via listing without per-file 404", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-test-2033pr-" });
  try {
    const mock = createMockOciClient();

    const indexBody = encodeIndex({
      "data/live/v1/raw": {
        key: "data/live/v1/raw",
        size: 4,
        lastModified: new Date().toISOString(),
      },
      "data/stale/v1/raw": {
        key: "data/stale/v1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
      },
    });
    mock.storage.set(".datastore-index.json", indexBody);
    mock.storage.set("data/live/v1/raw", new TextEncoder().encode("live"));

    const svc = new OciCacheSyncService(mock, cachePath);
    const pulled = await svc.pullChanged();
    assertEquals(pulled, 1, "should only pull the live file");

    const staleGets = mock.gets.filter(
      (k: string) => k === "data/stale/v1/raw",
    );
    assertEquals(
      staleGets.length,
      0,
      "stale entry must be pruned by listing, not via getObject 404",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ==========================================================================
// swamp-club#2246: pullChanged honors DatastoreSyncOptions.subdirs
// capabilities() advertises configRefresh, so serve's pollers send
// subdirs-scoped pulls. assertDatastoreExportConformance doesn't cover the
// subdirs contract, so these are direct assertions.
// ==========================================================================

/** Seeds remote objects plus a monolithic index listing them. */
function seedRemote(
  mock: ReturnType<typeof createMockOciClient>,
  files: Record<string, string>,
  prefix = "",
): void {
  const entries: Record<
    string,
    { key: string; size: number; lastModified: string }
  > = {};
  for (const [rel, body] of Object.entries(files)) {
    entries[rel] = {
      key: rel,
      size: body.length,
      lastModified: new Date().toISOString(),
    };
    mock.storage.set(`${prefix}${rel}`, new TextEncoder().encode(body));
  }
  mock.storage.set(`${prefix}.datastore-index.json`, encodeIndex(entries));
}

/** Reads the sync sidecar from disk; null if missing. */
async function readSidecar(
  cachePath: string,
): Promise<Record<string, unknown> | null> {
  try {
    return JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-sync-state.json")),
    );
  } catch {
    return null;
  }
}

async function exists(path: string): Promise<boolean> {
  return await Deno.stat(path).then(() => true).catch(() => false);
}

Deno.test("swamp-club#2246: subdirs-scoped pull only downloads in-scope files", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-scope-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, {
      "config/models/a.yaml": "a: 1\n",
      "data/@m/x/raw": "data",
    });

    const svc = new OciCacheSyncService(mock, cachePath);
    const pulled = await svc.pullChanged({ subdirs: ["config"] });

    assertEquals(pulled, 1);
    assertEquals(mock.gets.includes("data/@m/x/raw"), false);
    assert(await exists(join(cachePath, "config/models/a.yaml")));
    assertEquals(await exists(join(cachePath, "data/@m/x/raw")), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: nested subdirs match on a '/' boundary", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-nest-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, {
      "data/swamp/grant/g1/raw": "g1",
      "data/swamp/grants/g2/raw": "g2",
    });

    const svc = new OciCacheSyncService(mock, cachePath);
    const pulled = await svc.pullChanged({ subdirs: ["data/swamp/grant/"] });

    assertEquals(pulled, 1);
    assertEquals(mock.gets.includes("data/swamp/grants/g2/raw"), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: scoped pull does not arm the fast path (monolithic)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-arm-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, {
      "config/models/a.yaml": "a: 1\n",
      "data/@m/x/raw": "data",
    });

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ subdirs: ["config"] });
    assertEquals(
      (await readSidecar(cachePath))?.remoteIndexEtag ?? "",
      "",
    );

    // A fresh process must take the slow path and fetch the skipped file.
    const svc2 = new OciCacheSyncService(mock, cachePath);
    assertEquals(await svc2.pullChanged(), 1);
    assert(await exists(join(cachePath, "data/@m/x/raw")));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: scoped pull does not record commitSeq (v2 shards)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-v2-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t2/m1/d1/1/raw": {
        key: "data/t2/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));
    mock.storage.set("data/t2/m1/d1/1/raw", new TextEncoder().encode("t2\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    assertEquals(await svc.pullChanged({ subdirs: ["data/t1"] }), 1);
    assertEquals((await readSidecar(cachePath))?.commitSeq, undefined);

    const svc2 = new OciCacheSyncService(mock, cachePath);
    assertEquals(await svc2.pullChanged(), 1);
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: scoped pull does not clear lazyPullActive", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-lazy-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, {
      "config/models/a.yaml": "a: 1\n",
      "data/@m/x/1/raw": "data",
    });

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ metadataOnly: true });
    await svc.pullChanged({ subdirs: ["config"] });

    assertEquals(
      ((await readSidecar(cachePath)) as Record<string, unknown>)
        ?.lazyPullActive,
      true,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: scoped pull does not prune out-of-scope entries", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-prune-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, {
      "config/models/a.yaml": "a: 1\n",
      "data/@m/gone/raw": "gone",
    });
    mock.storage.delete("data/@m/gone/raw");

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ subdirs: ["config"] });

    assertExists(privateState(svc).index?.entries["data/@m/gone/raw"]);
    assertEquals(
      mock.puts.some((p) => p.key === ".datastore-index.json"),
      false,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: file-path subdir does not prune the file's entry", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-file-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "config/models/a.yaml": "a: 1\n" });

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ subdirs: ["config/models/a.yaml"] });

    assertExists(privateState(svc).index?.entries["config/models/a.yaml"]);
    assertEquals(
      mock.puts.some((p) => p.key === ".datastore-index.json"),
      false,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2246: namespaced scoped pull keeps pre-namespace root keys", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2246-ns-" });
  try {
    const mock = createMockOciClient();
    // Index is namespaced, but the object only exists at the root key.
    seedRemote(mock, { "config/models/a.yaml": "a: 1\n" }, "ns/");
    mock.storage.set(
      "config/models/a.yaml",
      mock.storage.get("ns/config/models/a.yaml")!,
    );
    mock.storage.delete("ns/config/models/a.yaml");

    const svc = new OciCacheSyncService(mock, cachePath);
    const pulled = await svc.pullChanged({
      subdirs: ["config"],
      namespace: "ns",
    });

    assertEquals(pulled, 1);
    assertExists(privateState(svc).index?.entries["config/models/a.yaml"]);
    assert(await exists(join(cachePath, "ns/config/models/a.yaml")));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});
// -- swamp-club#2245: shard and _meta.json writes are CAS merges ------------

/**
 * Reads the sync sidecar, failing if it is missing. The 2245 tests assert on
 * fields being absent, which a missing sidecar would satisfy vacuously.
 */
async function requireSidecar(cachePath: string) {
  const sidecar = await readSidecar(cachePath);
  assertExists(sidecar, "sync sidecar must exist");
  return sidecar;
}

/**
 * Runs `hook` before each conditional write to `key` whose 1-based call
 * number satisfies `when`, so a test can interleave a concurrent writer
 * between this writer's read and its write. Returns the call counter.
 */
function interleaveBefore(
  mock: ReturnType<typeof createMockOciClient>,
  key: string,
  when: (call: number) => boolean,
  hook: () => void,
): { calls: number } {
  const counter = { calls: 0 };
  const cas = mock.putObjectCas.bind(mock);
  const create = mock.putObjectConditional.bind(mock);
  const before = (k: string) => {
    if (k === key && when(++counter.calls)) hook();
  };
  mock.putObjectCas = (k, body, etag, signal) => {
    before(k);
    return cas(k, body, etag, signal);
  };
  mock.putObjectConditional = (k, body, signal) => {
    before(k);
    return create(k, body, signal);
  };
  return counter;
}

function indexEntry(rel: string, size = 4) {
  return { key: rel, size, lastModified: new Date().toISOString() };
}

/** Adds an entry to a stored shard, as another writer's commit would. */
function addRemoteShardEntry(
  mock: ReturnType<typeof createMockOciClient>,
  partKey: string,
  rel: string,
): void {
  const key = `_index/${partKey}.json`;
  const existing = mock.storage.get(key);
  const shard = existing
    ? decodeShard(existing)
    : { version: 1, entries: {} as Record<string, unknown> };
  shard.entries[rel] = indexEntry(rel);
  // putObject (not storage.set) so the mock bumps the etag.
  mock.putObject(key, new TextEncoder().encode(JSON.stringify(shard)));
}

/** Lists a partition and bumps commitSeq in the stored _meta.json. */
function commitRemoteMeta(
  mock: ReturnType<typeof createMockOciClient>,
  partKey: string,
  commitSeq: number,
): void {
  const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
  const partitions = new Set(meta.partitions);
  partitions.add(partKey);
  mock.putObject(
    "_index/_meta.json",
    new TextEncoder().encode(JSON.stringify({
      version: 2,
      partitions: [...partitions].sort(),
      commitSeq,
    })),
  );
}

function storedShardKeys(
  mock: ReturnType<typeof createMockOciClient>,
  partKey: string,
): string[] {
  return Object.keys(
    decodeShard(mock.storage.get(`_index/${partKey}.json`)!).entries,
  ).sort();
}

Deno.test("swamp-club#2245: pushChanged keeps a shard entry another writer adds before the write-back", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-a-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    mock.storage.set("config/models/a.yaml", new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, "config/models/a.yaml", "aaa\n");
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    const shardPuts = interleaveBefore(
      mock,
      "_index/config.json",
      (n) => n === 1,
      () => addRemoteShardEntry(mock, "config", "config/models/t1.yaml"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await service.pushChanged();

    assertEquals(storedShardKeys(mock, "config"), [
      "config/models/a.yaml",
      "config/models/b.yaml",
      "config/models/t1.yaml",
    ]);
    assert(shardPuts.calls >= 2, "the lost race must be retried");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: pushChanged with _meta.json missing the config partition keeps remote entries and does not arm commitSeq", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-b-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/t1.yaml": indexEntry("config/models/t1.yaml"),
    }, 5);
    // Stale meta: the config shard exists but is not listed.
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [], commitSeq: 5 }),
      ),
    );
    await seedFile(cachePath, "config/models/new.yaml", "new\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged();

    assertEquals(storedShardKeys(mock, "config"), [
      "config/models/new.yaml",
      "config/models/t1.yaml",
    ]);
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.partitions, ["config"]);
    assertEquals(meta.commitSeq, 6);
    // t1 was merged from the remote but is not in the local cache, so the
    // pull fast path must not be armed.
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.localDirty, false);
    assertEquals(sidecar.commitSeq, undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: pushChanged keeps a partition and commitSeq another writer commits to _meta.json concurrently", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-c-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    mock.storage.set("config/models/a.yaml", new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, "config/models/a.yaml", "aaa\n");
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    interleaveBefore(mock, "_index/_meta.json", (n) => n === 1, () => {
      addRemoteShardEntry(mock, "audit", "audit/e1.json");
      commitRemoteMeta(mock, "audit", 9);
    });

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await service.pushChanged();

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.partitions, ["audit", "config"]);
    assertEquals(meta.commitSeq, 10);
    assertEquals((await requireSidecar(cachePath)).commitSeq, undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: pushChanged delete unlists an emptied partition but keeps the empty shard object", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-d-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": indexEntry("data/t1/m1/d1/1/raw"),
      "data/t2/m2/d2/1/raw": indexEntry("data/t2/m2/d2/1/raw"),
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("aaa\n"));
    mock.storage.set("data/t2/m2/d2/1/raw", new TextEncoder().encode("bbb\n"));
    await seedFile(cachePath, "data/t2/m2/d2/1/raw", "bbb\n");
    await Deno.mkdir(join(cachePath, "data/t1/m1/d1/1"), { recursive: true });

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });
    await service.pushChanged();

    assertEquals(mock.storage.has("data/t1/m1/d1/1/raw"), false);
    assertEquals(storedShardKeys(mock, "data--t1--m1"), []);
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.partitions, ["data--t2--m2"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: an emptied shard stays listed when another writer adds to it before the meta commit", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-e-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": indexEntry("data/t1/m1/d1/1/raw"),
      "data/t2/m2/d2/1/raw": indexEntry("data/t2/m2/d2/1/raw"),
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("aaa\n"));
    mock.storage.set("data/t2/m2/d2/1/raw", new TextEncoder().encode("bbb\n"));
    await seedFile(cachePath, "data/t2/m2/d2/1/raw", "bbb\n");
    await Deno.mkdir(join(cachePath, "data/t1/m1/d1/1"), { recursive: true });

    // Another writer commits a new t1/m1 entry (shard, then meta) after
    // this push emptied the shard and before its meta write lands.
    interleaveBefore(mock, "_index/_meta.json", (n) => n === 1, () => {
      addRemoteShardEntry(mock, "data--t1--m1", "data/t1/m1/d1/2/raw");
      commitRemoteMeta(mock, "data--t1--m1", 6);
    });

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "data/t1/m1/d1/1/raw" });
    await service.pushChanged();

    assertEquals(storedShardKeys(mock, "data--t1--m1"), [
      "data/t1/m1/d1/2/raw",
    ]);
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.partitions, ["data--t1--m1", "data--t2--m2"]);
    assertEquals(meta.commitSeq, 7);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: pull 404 cleanup removes only the 404'd entries and keeps concurrent additions", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-f-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/settings.yaml": indexEntry("config/settings.yaml", 10),
      "config/models/_instances/gone.yaml": indexEntry(
        "config/models/_instances/gone.yaml",
      ),
    }, 5);
    mock.storage.set(
      "config/settings.yaml",
      new TextEncoder().encode("valid: yes"),
    );

    interleaveBefore(
      mock,
      "_index/config.json",
      (n) => n === 1,
      () => addRemoteShardEntry(mock, "config", "config/models/t1.yaml"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();

    assertEquals(storedShardKeys(mock, "config"), [
      "config/models/t1.yaml",
      "config/settings.yaml",
    ]);
    assertEquals(
      decodeMeta(mock.storage.get("_index/_meta.json")!).commitSeq,
      6,
    );
    assertEquals((await requireSidecar(cachePath)).commitSeq, undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: commitPush merges with concurrent shard and _meta.json writers", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-g-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    mock.storage.set("config/models/a.yaml", new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, "config/models/a.yaml", "aaa\n");
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    const manifest = await service.preparePush();

    const shardPuts = interleaveBefore(
      mock,
      "_index/config.json",
      (n) => n === 1,
      () => addRemoteShardEntry(mock, "config", "config/models/t1.yaml"),
    );
    interleaveBefore(mock, "_index/_meta.json", (n) => n === 1, () => {
      addRemoteShardEntry(mock, "audit", "audit/e1.json");
      commitRemoteMeta(mock, "audit", 9);
    });
    await service.commitPush(manifest);

    assertEquals(storedShardKeys(mock, "config"), [
      "config/models/a.yaml",
      "config/models/b.yaml",
      "config/models/t1.yaml",
    ]);
    assert(shardPuts.calls >= 2, "the lost shard race must be retried");
    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assertEquals(meta.partitions, ["audit", "config"]);
    assertEquals(meta.commitSeq, 10);
    assertEquals((await requireSidecar(cachePath)).commitSeq, undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: exhausting shard CAS retries fails the push and the next push commits the entry", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-h-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    mock.storage.set("config/models/a.yaml", new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, "config/models/a.yaml", "aaa\n");
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    let contended = true;
    let n = 0;
    interleaveBefore(
      mock,
      "_index/config.json",
      () => contended,
      () => addRemoteShardEntry(mock, "config", `config/models/x${n++}.yaml`),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await assertRejects(() => service.pushChanged(), Error, "compare-and-swap");
    assertEquals((await requireSidecar(cachePath)).localDirty, true);

    contended = false;
    await service.pushChanged();
    assert(
      storedShardKeys(mock, "config").includes("config/models/b.yaml"),
      "the retried push must commit the entry",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: an unrecognized _meta.json fails the push instead of unlisting every partition", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-i-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
      "logs/run.txt": indexEntry("logs/run.txt"),
    }, 5);
    // Written by a newer version this build cannot interpret.
    const future = JSON.stringify({
      version: 3,
      partitions: ["config", "logs"],
      commitSeq: 5,
    });
    await mock.putObject(
      "_index/_meta.json",
      new TextEncoder().encode(future),
    );
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await assertRejects(
      () => service.pushChanged(),
      Error,
      "not a recognized v1/v2 index meta",
    );

    assertEquals(
      new TextDecoder().decode(mock.storage.get("_index/_meta.json")!),
      future,
      "the unreadable meta must be left untouched, not rebuilt from a partial view",
    );
    assertEquals((await requireSidecar(cachePath)).localDirty, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: an unrecognized shard fails the push instead of truncating the partition", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-j-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    const future = JSON.stringify({
      version: 2,
      entries: { "config/models/a.yaml": indexEntry("config/models/a.yaml") },
    });
    await mock.putObject(
      "_index/config.json",
      new TextEncoder().encode(future),
    );
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await assertRejects(
      () => service.pushChanged(),
      Error,
      "not a recognized v1 shard",
    );

    assertEquals(
      new TextDecoder().decode(mock.storage.get("_index/config.json")!),
      future,
      "the unreadable shard must be left untouched, not truncated",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2245: a partition that exhausts CAS still leaves its committed siblings listed in _meta.json", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2245-k-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    await mock.putObject(
      "config/models/a.yaml",
      new TextEncoder().encode("aaa\n"),
    );
    await seedFile(cachePath, "config/models/a.yaml", "aaa\n");
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");
    await seedFile(cachePath, "logs/run.txt", "log\n");

    // "config" never wins its CAS; "logs" (a brand-new partition) does.
    let n = 0;
    interleaveBefore(
      mock,
      "_index/config.json",
      () => true,
      () => addRemoteShardEntry(mock, "config", `config/models/x${n++}.yaml`),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await service.markDirty({ relPath: "logs/run.txt" });
    await assertRejects(() => service.pushChanged(), Error, "compare-and-swap");

    const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    assert(
      meta.partitions.includes("logs"),
      "the sibling shard committed, so a reader must be able to find it",
    );
    assertEquals(storedShardKeys(mock, "logs"), ["logs/run.txt"]);
    assertEquals((await requireSidecar(cachePath)).localDirty, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ==========================================================================
// swamp-club#2242: the pullChanged bulk-diff listing is namespace-scoped, and
// a self-authored scoped push re-arms the commitSeq fast path instead of
// permanently disarming it. assertDatastoreExportConformance covers the
// export contract, not listing scope or index completeness, so these are
// direct assertions. Mirrors the S3 suite.
// ==========================================================================

/** Wraps listAllObjects so a test can see which prefixes were listed. */
function recordListPrefixes(
  mock: ReturnType<typeof createMockOciClient>,
): (string | undefined)[] {
  const seen: (string | undefined)[] = [];
  const inner = mock.listAllObjects.bind(mock);
  (mock as unknown as Record<string, unknown>).listAllObjects = (
    subPrefix?: string,
    signal?: AbortSignal,
  ) => {
    seen.push(subPrefix);
    return inner(subPrefix, signal);
  };
  return seen;
}

Deno.test("swamp-club#2242: pullChanged slow path lists only the namespace prefix", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-list-" });
  try {
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({
        "data/model/1/raw": {
          key: "data/model/1/raw",
          size: 5,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    mock.storage.set(
      "my-ns/data/model/1/raw",
      new TextEncoder().encode("hello"),
    );
    // A foreign namespace sharing the bucket prefix.
    for (let i = 0; i < 50; i++) {
      mock.storage.set(`other-ns/data/model/${i}/raw`, new Uint8Array([1]));
    }

    const subPrefixes = recordListPrefixes(mock);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged({ namespace: "my-ns" });

    // The namespace subtree plus the one root segment the index
    // references — never `undefined`, which lists every co-tenant.
    assertEquals([...subPrefixes].sort(), ["data/", "my-ns/"]);
    assertEquals(
      subPrefixes.filter((p) => p === undefined),
      [],
      "slow-path listing must never widen to the whole prefix",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: root-key entries survive the scoped listing", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-root-" });
  try {
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({
        "data/legacy/1/raw": {
          key: "data/legacy/1/raw",
          size: 6,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    // The object exists ONLY at the pre-namespace root key, which is what
    // the root-prefix carve-out in bulkDiffPrefixes exists to keep visible.
    mock.storage.set("data/legacy/1/raw", new TextEncoder().encode("legacy"));
    for (let i = 0; i < 20; i++) {
      mock.storage.set(`other-ns/data/x/${i}/raw`, new Uint8Array([1]));
    }

    const svc = new OciCacheSyncService(mock, cachePath);
    assertEquals(await svc.pullChanged({ namespace: "my-ns" }), 1);
    assertEquals(
      await Deno.readTextFile(join(cachePath, "my-ns/data/legacy/1/raw")),
      "legacy",
      "root-key fallback must still resolve after the listing was scoped",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: one failed prefix listing skips pruning entirely", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-partial-" });
  try {
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        "data/live/1/raw": {
          key: "data/live/1/raw",
          size: 4,
          lastModified: new Date().toISOString(),
        },
        "config/stale.yaml": {
          key: "config/stale.yaml",
          size: 5,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    mock.storage.set("data/live/1/raw", new TextEncoder().encode("live"));
    // "config/stale.yaml" is NOT in storage — the listing would prune it.

    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
      signal?: AbortSignal,
    ) =>
      subPrefix === "config/"
        ? Promise.reject(new Error("throttled"))
        : inner(subPrefix, signal);

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();

    assertEquals(
      mock.gets.filter((k: string) => k === "config/stale.yaml").length,
      1,
      "a partial listing must not prune — the entry falls back to a 404 probe",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: scoped push re-arms the sidecar commitSeq", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-push-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    // A scoped write from this same process: one dirty path, nothing else.
    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    await svc.pushChanged();

    const remoteMeta = JSON.parse(
      new TextDecoder().decode(mock.storage.get("_index/_meta.json")!),
    );
    assertEquals(
      (await readSidecar(cachePath))?.commitSeq,
      remoteMeta.commitSeq,
      "sidecar commitSeq must track the commitSeq this process just wrote",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: scoped push keeps untouched shards in the on-disk index", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-merge-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t2/m1/d1/1/raw": {
        key: "data/t2/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));
    mock.storage.set("data/t2/m1/d1/1/raw", new TextEncoder().encode("t2\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    await svc.pushChanged();

    const onDisk = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-index.json")),
    );
    assert(
      onDisk.entries["data/t2/m1/d1/1/raw"],
      "a dirty-path push must not drop the shards it never touched",
    );
    assert(onDisk.entries["data/t1/m1/d1/2/raw"], "the pushed file is indexed");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: a failed index merge leaves the fast path unarmed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-nomerge-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t2/m1/d1/1/raw": {
        key: "data/t2/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));
    mock.storage.set("data/t2/m1/d1/1/raw", new TextEncoder().encode("t2\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    // Unparseable on-disk index — not a chmod, which is a no-op for the
    // root user CI containers run as. The merge must fail, and a failed
    // merge must not arm: the next pull has to rebuild from the shards.
    await Deno.writeTextFile(
      join(cachePath, ".datastore-index.json"),
      "{ not json",
    );
    await svc.pushChanged();

    assertEquals(
      (await readSidecar(cachePath))?.commitSeq,
      5,
      "arming on an unmerged index would pin a truncated view behind a hit",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// A full push writes the index verbatim rather than merging, but a failed
// write is just as fatal: disk is missing this push's entries, and an armed
// commitSeq keeps the next pull from ever rebuilding it (swamp-club#2242).
Deno.test("swamp-club#2242: a failed full-index write leaves the fast path unarmed", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-2242-fullwrite-",
  });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    // Bulk invalidation, so the push walks everything and writes the index
    // verbatim instead of merging a scoped delta.
    await svc.markDirty();
    // A directory where the index file goes: the atomic rename fails for
    // any user, unlike a chmod on the root CI containers run as.
    await Deno.remove(join(cachePath, ".datastore-index.json"));
    await Deno.mkdir(join(cachePath, ".datastore-index.json"));
    await svc.pushChanged();

    assertEquals(
      (await readSidecar(cachePath))?.commitSeq,
      5,
      "arming after a failed index write pins a stale index behind a hit",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: pull after a scoped push hits the commitSeq fast path", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-rt-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    await svc.pushChanged();

    const listed = recordListPrefixes(mock);
    assertEquals(await svc.pullChanged(), 0);
    assertEquals(
      listed,
      [],
      "the serve's own scoped write must not disarm its next pull",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// preparePush/commitPush is the other push entry point — it commits through
// commitPushShardFirst, not the pushChanged writeback, so the merge and the
// re-arm need their own coverage here (swamp-club#2242).
Deno.test("swamp-club#2242: scoped commitPush keeps untouched shards and re-arms", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-commit-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t2/m1/d1/1/raw": {
        key: "data/t2/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));
    mock.storage.set("data/t2/m1/d1/1/raw", new TextEncoder().encode("t2\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    const manifest = await svc.preparePush();
    await svc.commitPush(manifest);

    const onDisk = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-index.json")),
    );
    assert(
      onDisk.entries["data/t2/m1/d1/1/raw"],
      "commitPush must not drop the shards the scoped push never touched",
    );

    const remoteMeta = JSON.parse(
      new TextDecoder().decode(mock.storage.get("_index/_meta.json")!),
    );
    assertEquals(
      (await readSidecar(cachePath))?.commitSeq,
      remoteMeta.commitSeq,
      "a self-authored scoped commitPush must re-arm the fast path",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// The seq-equality re-arm above is a shortcut past the
// `localHasAllRemoteEntries()` stat walk. It is only sound when this push
// is genuinely the sole delta since the sidecar was armed — these two cover
// the ways that stops being true (swamp-club#2242).
Deno.test("swamp-club#2242: a concurrent commit must not re-arm through a stale index merge", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-stale-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    // Another writer commits a whole new shard. The on-disk index — the
    // baseline a scoped push merges its delta into — predates it, so the
    // merged result is stale no matter how well the merge itself works.
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t3/m1/d1/1/raw": {
        key: "data/t3/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
    }, 6);
    mock.storage.set("data/t3/m1/d1/1/raw", new TextEncoder().encode("t3\n"));

    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "t1-v2\n");
    await svc.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    await svc.pushChanged();

    await svc.pullChanged();
    assertEquals(
      await Deno.readTextFile(join(cachePath, "data/t3/m1/d1/1/raw")),
      "t3\n",
      "arming over a stale merge baseline strands the other writer's shard " +
        "behind a commitSeq fast-path hit",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2242: a bulk-invalidated push must not re-arm over missing local files", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2242-bulk-" });
  try {
    const mock = createMockOciClient();
    const ts = new Date().toISOString();
    seedV2Repo(mock, {
      "data/t1/m1/d1/1/raw": {
        key: "data/t1/m1/d1/1/raw",
        size: 3,
        lastModified: ts,
      },
      "data/t1/m1/d1/2/raw": {
        key: "data/t1/m1/d1/2/raw",
        size: 3,
        lastModified: ts,
      },
    }, 5);
    mock.storage.set("data/t1/m1/d1/1/raw", new TextEncoder().encode("t1\n"));
    mock.storage.set("data/t1/m1/d1/2/raw", new TextEncoder().encode("t2\n"));

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals((await readSidecar(cachePath))?.commitSeq, 5);

    // Drop a file locally and signal it with a bare markDirty(). That is a
    // modification signal, not a deletion signal, so the bulk walk keeps the
    // remote copy — the local cache is now a strict subset of the index, and
    // only the stat walk can see it.
    await Deno.remove(join(cachePath, "data/t1/m1/d1/2/raw"));
    await seedFile(cachePath, "data/t2/m1/d1/1/raw", "t3\n");
    await svc.markDirty();
    await svc.pushChanged();

    assert(
      mock.storage.has("data/t1/m1/d1/2/raw"),
      "a bare markDirty() push preserves remote files by design",
    );
    assertEquals(
      await Deno.readTextFile(join(cachePath, "data/t2/m1/d1/1/raw")),
      "t3\n",
      "the unrelated upload still had to go through for this to be the " +
        "writeback branch",
    );

    await svc.pullChanged();
    assertEquals(
      await Deno.readTextFile(join(cachePath, "data/t1/m1/d1/2/raw")),
      "t2\n",
      "arming after a push that never reconciled the deletion leaves the " +
        "file unfetchable",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ==========================================================================
// swamp-club#2353: scoped push must read every shard a dirty directory's
// files live in. Core marks version directories dirty on gc, prune and
// data delete; a version directory maps to the type shard, but its files
// live in the model shard.
// ==========================================================================

/** Type segment layouts the #2353 tests run against. */
const TYPE_DEPTHS: string[][] = [
  ["echo"],
  ["swamp", "echo"],
  ["@swamp", "aws", "ec2"],
];

/**
 * Seeds data name `d1` of each model with `versions` versions (raw +
 * metadata.yaml each) plus `latest`, both remotely (objects and shards)
 * and in the local cache. Returns each model's data name directory and
 * every seeded file.
 */
async function seedDataName2353(
  mock: ReturnType<typeof createMockOciClient>,
  cachePath: string,
  type: string[],
  models: string[],
  versions: number,
): Promise<{ dirs: Map<string, string>; files: string[] }> {
  const ts = new Date().toISOString();
  const entries: Record<
    string,
    { key: string; size: number; lastModified: string }
  > = {};
  const dirs = new Map<string, string>();
  const add = (rel: string) => {
    entries[rel] = { key: rel, size: 4, lastModified: ts };
  };
  for (const model of models) {
    const dir = ["data", ...type, model, "d1"].join("/");
    dirs.set(model, dir);
    for (let v = 1; v <= versions; v++) {
      add(`${dir}/${v}/raw`);
      add(`${dir}/${v}/metadata.yaml`);
    }
    add(`${dir}/latest`);
  }
  seedV2Repo(mock, entries, 5);
  for (const rel of Object.keys(entries)) {
    mock.storage.set(rel, new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, rel, "aaa\n");
  }
  return { dirs, files: Object.keys(entries) };
}

/** Entries of a remote shard, or an empty object if it does not exist. */
function shardEntries2353(
  mock: ReturnType<typeof createMockOciClient>,
  key: string,
): Record<string, unknown> {
  const body = mock.storage.get(`_index/${key}.json`);
  return body ? decodeShard(body).entries : {};
}

/** Distinct shard keys read from the remote, excluding `_meta.json`. */
function shardsRead2353(
  mock: ReturnType<typeof createMockOciClient>,
): Set<string> {
  return new Set(
    mock.gets
      .filter((k) => k.startsWith("_index/") && k !== "_index/_meta.json")
      .map((k) => k.slice("_index/".length, -".json".length)),
  );
}

/** Pulls into a fresh cache and returns which of `rels` came back. */
async function pullFresh2353(
  mock: ReturnType<typeof createMockOciClient>,
  rels: string[],
): Promise<string[]> {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-pull-" });
  try {
    await new OciCacheSyncService(mock, cachePath).pullChanged();
    const present: string[] = [];
    for (const rel of rels) {
      try {
        await Deno.stat(join(cachePath, rel));
        present.push(rel);
      } catch (err) {
        if (!(err instanceof Deno.errors.NotFound)) throw err;
      }
    }
    return present;
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
}

for (const type of TYPE_DEPTHS) {
  const typeName = type.join("/");

  Deno.test(`swamp-club#2353: gc of version directories deletes their objects and shard entries (type ${typeName})`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-gc-" });
    try {
      const mock = createMockOciClient();
      const { dirs, files } = await seedDataName2353(
        mock,
        cachePath,
        type,
        ["m1"],
        3,
      );
      const dir = dirs.get("m1")!;
      const modelShard = OciCacheSyncService.partitionKeyFromPath(
        `${dir}/1/raw`,
      )!;

      // What `swamp data gc` does: remove each excess version directory
      // and mark the directory (not its files) dirty.
      const svc = new OciCacheSyncService(mock, cachePath);
      for (const v of [1, 2]) {
        await Deno.remove(join(cachePath, `${dir}/${v}`), { recursive: true });
        await svc.markDirty({ relPath: `${dir}/${v}` });
      }
      await svc.pushChanged();

      const gone = [
        `${dir}/1/raw`,
        `${dir}/1/metadata.yaml`,
        `${dir}/2/raw`,
        `${dir}/2/metadata.yaml`,
      ];
      for (const rel of gone) {
        assert(!mock.storage.has(rel), `${rel} must be deleted remotely`);
        assert(
          !(rel in shardEntries2353(mock, modelShard)),
          `${rel} must be removed from shard ${modelShard}`,
        );
      }
      const kept = files.filter((rel) => !gone.includes(rel));
      for (const rel of kept) {
        assert(mock.storage.has(rel), `${rel} must survive gc`);
      }
      assertEquals(await pullFresh2353(mock, files), kept);
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });

  Deno.test(`swamp-club#2353: data delete of a whole data name removes every object (type ${typeName})`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-del-" });
    try {
      const mock = createMockOciClient();
      const { dirs, files } = await seedDataName2353(
        mock,
        cachePath,
        type,
        ["m1"],
        5,
      );
      const dir = dirs.get("m1")!;

      // What `swamp data delete` does: mark each version directory and
      // `latest` dirty, then remove the data name.
      const svc = new OciCacheSyncService(mock, cachePath);
      for (let v = 1; v <= 5; v++) {
        await svc.markDirty({ relPath: `${dir}/${v}` });
      }
      await svc.markDirty({ relPath: `${dir}/latest` });
      await Deno.remove(join(cachePath, dir), { recursive: true });
      await svc.pushChanged();

      assertEquals(files.length, 11);
      for (const rel of files) {
        assert(!mock.storage.has(rel), `${rel} must be deleted remotely`);
      }
      const meta = decodeMeta(mock.storage.get("_index/_meta.json")!);
      for (const key of meta.partitions) {
        for (const rel of Object.keys(shardEntries2353(mock, key))) {
          assert(!files.includes(rel), `${rel} still indexed in ${key}`);
        }
      }
      assertEquals(await pullFresh2353(mock, files), []);
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });
}

Deno.test("swamp-club#2353: a model id that extends another at a segment boundary is not read", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-bound-" });
  try {
    const mock = createMockOciClient();
    const { dirs, files } = await seedDataName2353(
      mock,
      cachePath,
      ["swamp", "echo"],
      ["m1", "m10"],
      2,
    );
    const dir = dirs.get("m1")!;

    const svc = new OciCacheSyncService(mock, cachePath);
    await Deno.remove(join(cachePath, `${dir}/1`), { recursive: true });
    await svc.markDirty({ relPath: `${dir}/1` });
    mock.gets.length = 0;
    await svc.pushChanged();

    assert(!mock.storage.has(`${dir}/1/raw`));
    assert(!mock.storage.has(`${dir}/1/metadata.yaml`));
    assert(
      !shardsRead2353(mock).has("data--swamp--echo--m10"),
      "data--swamp--echo--m1 must not select data--swamp--echo--m10",
    );
    for (const rel of files.filter((r) => r.includes("/m10/"))) {
      assert(mock.storage.has(rel), `${rel} must be untouched`);
    }
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2353: a dirty type directory does not read a type that extends its name", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-type-" });
  try {
    const mock = createMockOciClient();
    const echo = await seedDataName2353(
      mock,
      cachePath,
      ["swamp", "echo"],
      ["m1"],
      1,
    );
    // Each seed writes its own _meta.json, so merge both partition lists.
    const echoMeta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    const echoes = await seedDataName2353(
      mock,
      cachePath,
      ["swamp", "echoes"],
      ["m1"],
      1,
    );
    const echoesMeta = decodeMeta(mock.storage.get("_index/_meta.json")!);
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(JSON.stringify({
        version: 2,
        partitions: [...echoMeta.partitions, ...echoesMeta.partitions].sort(),
        commitSeq: 5,
      })),
    );

    const svc = new OciCacheSyncService(mock, cachePath);
    await Deno.remove(join(cachePath, "data/swamp/echo"), { recursive: true });
    await svc.markDirty({ relPath: "data/swamp/echo" });
    mock.gets.length = 0;
    await svc.pushChanged();

    for (const rel of echo.files) {
      assert(!mock.storage.has(rel), `${rel} must be deleted remotely`);
    }
    for (const rel of echoes.files) {
      assert(mock.storage.has(rel), `${rel} must be untouched`);
    }
    for (const key of shardsRead2353(mock)) {
      assert(
        !key.startsWith("data--swamp--echoes"),
        `data/swamp/echo must not select ${key}`,
      );
    }
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2353: deleting one version reads only its type and model shards (#1913)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2353-reads-" });
  try {
    const mock = createMockOciClient();
    const models = Array.from({ length: 50 }, (_, i) => `m${i}`);
    const { dirs } = await seedDataName2353(
      mock,
      cachePath,
      ["swamp", "echo"],
      models,
      2,
    );
    const dir = dirs.get("m7")!;

    const svc = new OciCacheSyncService(mock, cachePath);
    await Deno.remove(join(cachePath, `${dir}/1`), { recursive: true });
    await svc.markDirty({ relPath: `${dir}/1` });
    mock.gets.length = 0;
    await svc.pushChanged();

    assert(!mock.storage.has(`${dir}/1/raw`));
    assertEquals(
      [...shardsRead2353(mock)].sort(),
      ["data--swamp--echo", "data--swamp--echo--m7"],
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- Doubled namespace path (swamp-club#2404) ------------------------------
//
// assertDatastoreExportConformance covers the export shape only; these
// assertions pin the cache-relative vs namespace-relative path conventions
// between core's hydrateFile hook and the sync walks.

Deno.test("isStrayNamespacePath: matches only doubled data paths for ordinary namespaces", () => {
  assertEquals(isStrayNamespacePath("my-ns/data/m/1/raw", "my-ns"), true);
  assertEquals(isStrayNamespacePath("data/m/1/raw", "my-ns"), false);
  assertEquals(isStrayNamespacePath("my-ns/outputs/x", "my-ns"), false);
  assertEquals(isStrayNamespacePath("my-ns/data/m/1/raw", undefined), false);
  assertEquals(isStrayNamespacePath("other/data/m/1/raw", "my-ns"), false);
  // Layout subdirectory names are ambiguous and never treated as stray.
  assertEquals(isStrayNamespacePath("data/data/m/1/raw", "data"), false);
  assertEquals(isStrayNamespacePath("files/data/report.csv", "files"), false);
  assertEquals(isStrayNamespacePath("outputs/data/x", "outputs"), false);
});

Deno.test("hydrateFile with namespace: writes where core reads, one GET (swamp-club#2404)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-hydrate-ns-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "my-ns/data/m/1/raw",
      new TextEncoder().encode("file-content"),
    );
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "my-ns" });
    mock.gets.length = 0;

    // Core passes the cache-relative path, which includes the namespace.
    const result = await service.hydrateFile("my-ns/data/m/1/raw");
    assertEquals(result, true);

    assertEquals(
      await Deno.readTextFile(join(cachePath, "my-ns/data/m/1/raw")),
      "file-content",
    );
    assertEquals(await exists(join(cachePath, "my-ns/my-ns")), false);
    assertEquals(mock.gets, ["my-ns/data/m/1/raw"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("hydrateFile with a namespace named data: writes where core reads (swamp-club#2404)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-hydrate-dns-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/data/m/1/raw",
      new TextEncoder().encode("file-content"),
    );
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ namespace: "data" });
    mock.gets.length = 0;

    const result = await service.hydrateFile("data/data/m/1/raw");
    assertEquals(result, true);
    assertEquals(
      await Deno.readTextFile(join(cachePath, "data/data/m/1/raw")),
      "file-content",
    );
    assertEquals(mock.gets, ["data/data/m/1/raw"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

/**
 * Pulls a namespace whose index holds `data/m/1/raw` ("hello"), then seeds a
 * stray copy under the doubled `<ns>/<ns>/` tree.
 */
async function setupStray(opts: {
  withSha: boolean;
  strayRel: string;
  strayContent: string;
}): Promise<{
  mock: ReturnType<typeof createMockOciClient>;
  cachePath: string;
  service: OciCacheSyncService;
  strayPath: string;
}> {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-stray-" });
  const mock = createMockOciClient();
  mock.storage.set(
    "my-ns/.datastore-index.json",
    encodeIndex({
      "data/m/1/raw": {
        key: "data/m/1/raw",
        size: 5,
        lastModified: new Date().toISOString(),
        ...(opts.withSha ? { sha256: await sha256Hex("hello") } : {}),
      },
    }),
  );
  mock.storage.set("my-ns/data/m/1/raw", new TextEncoder().encode("hello"));
  await seedFile(
    cachePath,
    "my-ns/.namespace.json",
    JSON.stringify({
      namespace: "my-ns",
      repoId: "test",
      registeredAt: "2026-01-01T00:00:00Z",
    }),
  );
  const service = new OciCacheSyncService(mock, cachePath);
  await service.pullChanged({ namespace: "my-ns" });
  await seedFile(cachePath, `my-ns/${opts.strayRel}`, opts.strayContent);
  mock.puts.length = 0;
  return {
    mock,
    cachePath,
    service,
    strayPath: join(cachePath, "my-ns", opts.strayRel),
  };
}

const strayCases = [
  {
    name: "removes a stray whose sha256 matches the real entry",
    withSha: true,
    strayRel: "my-ns/data/m/1/raw",
    strayContent: "hello",
    removed: true,
  },
  {
    name: "removes a stray whose size matches when the entry has no sha256",
    withSha: false,
    strayRel: "my-ns/data/m/1/raw",
    strayContent: "hello",
    removed: true,
  },
  {
    name: "keeps a stray whose sha256 differs from the real entry",
    withSha: true,
    strayRel: "my-ns/data/m/1/raw",
    strayContent: "HELLO",
    removed: false,
  },
  {
    name: "keeps a stray with no real index entry",
    withSha: true,
    strayRel: "my-ns/data/other/1/raw",
    strayContent: "hello",
    removed: false,
  },
];

for (const mode of ["pushChanged", "preparePush"] as const) {
  for (const c of strayCases) {
    Deno.test(`${mode} stray (swamp-club#2404): ${c.name}, never uploads it`, async () => {
      const { mock, cachePath, service, strayPath } = await setupStray(c);
      try {
        if (mode === "pushChanged") {
          await service.pushChanged({ namespace: "my-ns" });
        } else {
          await service.preparePush({ namespace: "my-ns" });
        }
        const strayPuts = mock.puts.filter((p) =>
          p.key.startsWith("my-ns/my-ns/")
        );
        assertEquals(strayPuts, []);
        assertEquals(await exists(strayPath), !c.removed);
        // The real file is untouched either way.
        assertEquals(
          await Deno.readTextFile(join(cachePath, "my-ns/data/m/1/raw")),
          "hello",
        );
      } finally {
        await Deno.remove(cachePath, { recursive: true });
      }
    });
  }
}

for (const ns of ["files", "data"]) {
  Deno.test(`pushChanged with a namespace named ${ns}: real ${ns}/data/... paths still push (swamp-club#2404)`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-layout-ns-" });
    try {
      const mock = createMockOciClient();
      await seedFile(
        cachePath,
        `${ns}/.namespace.json`,
        JSON.stringify({
          namespace: ns,
          repoId: "test",
          registeredAt: "2026-01-01T00:00:00Z",
        }),
      );
      // Real layout: <cachePath>/<ns>/<subdir>/data/..., where the subdir
      // shares the namespace's name.
      const rel = `${ns}/${ns}/data/m/1/raw`;
      await seedFile(cachePath, rel, "hello");
      const service = new OciCacheSyncService(mock, cachePath);
      await service.pushChanged({ namespace: ns });

      assert(
        mock.puts.some((p) => p.key === rel),
        "real file under a layout-named namespace must be pushed",
      );
      assertEquals(await exists(join(cachePath, rel)), true);
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });
}

Deno.test("pullChanged ignores stray index entries pushed by the bug (swamp-club#2404)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-stray-pull-" });
  try {
    const mock = createMockOciClient();
    const now = new Date().toISOString();
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({
        "data/m/1/raw": { key: "data/m/1/raw", size: 5, lastModified: now },
        "my-ns/data/m/1/raw": {
          key: "my-ns/data/m/1/raw",
          size: 5,
          lastModified: now,
        },
      }),
    );
    mock.storage.set("my-ns/data/m/1/raw", new TextEncoder().encode("hello"));
    mock.storage.set(
      "my-ns/my-ns/data/m/1/raw",
      new TextEncoder().encode("hello"),
    );
    const service = new OciCacheSyncService(mock, cachePath);
    const pulled = await service.pullChanged({ namespace: "my-ns" });

    assertEquals(pulled, 1);
    assertEquals(
      mock.gets.filter((k) => k.startsWith("my-ns/my-ns/")),
      [],
    );
    assertEquals(await exists(join(cachePath, "my-ns/my-ns")), false);
    assertEquals(
      await Deno.readTextFile(join(cachePath, "my-ns/data/m/1/raw")),
      "hello",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#2888: a failed push survives an unscoped pull ---------------
//
// A push fails, another writer changes the bucket, and an unscoped pull
// runs before the retry. The pull used to mark the sidecar clean while
// leaving the failed push's dirty paths listed, so the retry's markDirty
// returned early and its push took the zero-diff fast path: it reported
// success and sent nothing.

async function writeV2Sidecar(
  cachePath: string,
  state: {
    localDirty: boolean;
    dirtyPaths: string[];
    bulkInvalidated: boolean;
  },
): Promise<void> {
  await Deno.mkdir(cachePath, { recursive: true });
  await Deno.writeTextFile(
    join(cachePath, ".datastore-sync-state.json"),
    JSON.stringify({
      version: 2,
      remoteIndexEtag: "",
      lastVerifiedAt: new Date().toISOString(),
      lazyPullActive: false,
      ...state,
    }),
  );
}

Deno.test("swamp-club#2888: markDirty re-dirties a path still listed under a clean sidecar", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2888-a-" });
  try {
    await writeV2Sidecar(cachePath, {
      localDirty: false,
      dirtyPaths: ["config/lock.json"],
      bulkInvalidated: false,
    });
    const service = new OciCacheSyncService(createMockOciClient(), cachePath);
    await service.markDirty({ relPath: "config/lock.json" });

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.localDirty, true);
    assertEquals(sidecar.dirtyPaths, ["config/lock.json"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2888: markDirty re-dirties a bulk-invalidated clean sidecar", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2888-b-" });
  try {
    await writeV2Sidecar(cachePath, {
      localDirty: false,
      dirtyPaths: [],
      bulkInvalidated: true,
    });
    const service = new OciCacheSyncService(createMockOciClient(), cachePath);
    await service.markDirty({ relPath: "config/lock.json" });

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.localDirty, true);
    assertEquals(sidecar.bulkInvalidated, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2888: a shard-first unscoped pull keeps unpushed changes dirty", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2888-c-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {
      "config/models/a.yaml": indexEntry("config/models/a.yaml"),
    }, 5);
    mock.storage.set("config/models/a.yaml", new TextEncoder().encode("aaa\n"));
    await seedFile(cachePath, "config/models/b.yaml", "bbb\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "config/models/b.yaml" });
    await service.pullChanged();

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.localDirty, true);
    assertEquals(sidecar.dirtyPaths, ["config/models/b.yaml"]);
    assertEquals(sidecar.commitSeq, 5);

    await service.pushChanged();
    assert(
      mock.storage.has("config/models/b.yaml"),
      "the next push must send the change the pull kept dirty",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2888: a monolithic-index unscoped pull keeps unpushed changes dirty", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2888-d-" });
  try {
    const mock = createMockOciClient();
    // Written through putObject so the index has a etag to record.
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    await seedFile(cachePath, "data/local.yaml", "local\n");

    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: "data/local.yaml" });
    await service.pullChanged();

    const sidecar = await requireSidecar(cachePath);
    assert(
      sidecar.remoteIndexEtag,
      "the pull records the verified index",
    );
    assertEquals(sidecar.localDirty, true);
    assertEquals(sidecar.dirtyPaths, ["data/local.yaml"]);

    await service.pushChanged();
    assert(
      mock.storage.has("data/local.yaml"),
      "the next push must send the change the pull kept dirty",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2888: a change whose push failed is sent after a peer's write and an unscoped pull", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2888-e-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2888-e-b-" });
  try {
    const lock = "config/upstream_extensions.json";
    const mock = createMockOciClient();
    seedV2Repo(mock, { [lock]: indexEntry(lock, 2) }, 1);
    mock.storage.set(lock, new TextEncoder().encode("{}"));
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    // A's push fails: the bucket refuses the lockfile write.
    mock.putFailures.set(lock, makeOciErr(403));
    // Each copy has its own size: the pull skips a same-size file whose
    // mtime matches the index, which same-millisecond writes can hit.
    await Deno.writeTextFile(join(cacheA, lock), "local");
    await a.markDirty({ relPath: lock });
    await assertRejects(() => a.pushChanged());
    mock.putFailures.delete(lock);

    // A peer publishes, then an unscoped pull on A (`datastore sync
    // --pull`, a serve restart) fetches the peer's copy.
    await Deno.writeTextFile(join(cacheB, lock), "peer");
    await b.markDirty({ relPath: lock });
    await b.pushChanged();
    await a.pullChanged();
    assertEquals(await Deno.readTextFile(join(cacheA, lock)), "peer");

    // A replays its change onto the fetched copy and publishes again.
    await Deno.writeTextFile(join(cacheA, lock), "peer+local");
    await a.markDirty({ relPath: lock });
    const pushed = await a.pushChanged();

    assert((pushed ?? 0) > 0, "the push must report what it sent");
    assertEquals(
      new TextDecoder().decode(mock.storage.get(lock)),
      "peer+local",
    );
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

// -- swamp-club #2999: a peer's deletions stay deleted ----------------------
//
// No conformance helper covers how two peers' caches reconcile, so these
// assert it directly.

const DIR_2999 = "data/@t/m/id1";
const GONE_2999 = `${DIR_2999}/old/1/raw`;
const KEPT_2999 = `${DIR_2999}/cur/1/raw`;
const FRESH_2999 = `${DIR_2999}/new/1/raw`;

/**
 * Seeds shard-first index entries that carry a sha256, as a real push
 * records them, and stores each file's object.
 */
async function seedSynced2999(
  mock: ReturnType<typeof createMockOciClient>,
  files: Record<string, string>,
  options?: { namespace?: string; commitSeq?: number },
): Promise<void> {
  const entries: Record<
    string,
    { key: string; size: number; lastModified: string; sha256: string }
  > = {};
  for (const [rel, body] of Object.entries(files)) {
    entries[rel] = {
      ...indexEntry(rel, body.length),
      sha256: await sha256Hex(body),
    };
    const key = options?.namespace ? `${options.namespace}/${rel}` : rel;
    mock.storage.set(key, new TextEncoder().encode(body));
  }
  const commitSeq = options?.commitSeq ?? 1;
  if (options?.namespace) {
    seedV2RepoNamespaced(mock, options.namespace, entries, commitSeq);
  } else {
    seedV2Repo(mock, entries, commitSeq);
  }
}

/** Peer A deletes `rel` from its cache and pushes the deletion. */
async function peerDeletes2999(
  a: OciCacheSyncService,
  cacheA: string,
  rel: string,
): Promise<void> {
  await Deno.remove(join(cacheA, rel));
  await a.markDirty({ relPath: rel });
  await a.pushChanged();
}

/** Writes a new version under DIR_2999 in `cache` and marks the dir dirty. */
async function writeFresh2999(
  svc: OciCacheSyncService,
  cache: string,
): Promise<void> {
  await Deno.mkdir(join(cache, DIR_2999, "new/1"), { recursive: true });
  await Deno.writeTextFile(join(cache, FRESH_2999), "new!");
  await svc.markDirty({ relPath: DIR_2999 });
}

Deno.test("swamp-club#2999: a pull drops a file a peer deleted, and the next push does not restore it", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-pull-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-pull-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);
    assertEquals(mock.storage.has(GONE_2999), false);

    await b.pullChanged();
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    // The emptied version directory goes too; the data name's other
    // versions stay.
    assertEquals(await exists(join(cacheB, DIR_2999, "old")), false);
    assertEquals(await Deno.readTextFile(join(cacheB, KEPT_2999)), "kept");

    await writeFresh2999(b, cacheB);
    await b.pushChanged();

    assertEquals(mock.storage.has(GONE_2999), false);
    assertEquals(
      new TextDecoder().decode(mock.storage.get(FRESH_2999)),
      "new!",
    );
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a push with no pull since a peer's delete does not restore the file", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-push-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-push-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    await writeFresh2999(b, cacheB);
    await b.pushChanged();

    assertEquals(mock.storage.has(GONE_2999), false);
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await Deno.readTextFile(join(cacheB, KEPT_2999)), "kept");
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a bulk-walk push does not restore a file a peer deleted", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-bulk-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-bulk-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    await Deno.mkdir(join(cacheB, DIR_2999, "new/1"), { recursive: true });
    await Deno.writeTextFile(join(cacheB, FRESH_2999), "new!");
    await b.markDirty();
    await b.pushChanged();

    assertEquals(mock.storage.has(GONE_2999), false);
    assertEquals(mock.storage.has(FRESH_2999), true);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a file a peer deleted but this cache changed is kept and pushed", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-mod-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-mod-b-" });
  try {
    const resized = `${DIR_2999}/older/1/raw`;
    const mock = createMockOciClient();
    await seedSynced2999(mock, {
      [GONE_2999]: "gone",
      [resized]: "older",
      [KEPT_2999]: "kept",
    });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await Deno.remove(join(cacheA, GONE_2999));
    await Deno.remove(join(cacheA, resized));
    await a.markDirty({ relPath: DIR_2999 });
    await a.pushChanged();

    // Same size with new content, and a new size.
    await Deno.writeTextFile(join(cacheB, GONE_2999), "GONE");
    await Deno.writeTextFile(join(cacheB, resized), "older, edited");
    await b.pullChanged();

    assertEquals(await Deno.readTextFile(join(cacheB, GONE_2999)), "GONE");
    assertEquals(
      await Deno.readTextFile(join(cacheB, resized)),
      "older, edited",
    );

    await b.markDirty({ relPath: DIR_2999 });
    await b.pushChanged();
    assertEquals(
      new TextDecoder().decode(mock.storage.get(GONE_2999)),
      "GONE",
    );
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a subdir-scoped pull drops peer deletions outside its subdirs too", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-sub-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-sub-b-" });
  try {
    const config = "config/settings.json";
    const mock = createMockOciClient();
    await seedSynced2999(mock, {
      [GONE_2999]: "gone",
      [KEPT_2999]: "kept",
      [config]: "{}",
      "config/other.json": "{}",
    });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await Deno.remove(join(cacheA, GONE_2999));
    await Deno.remove(join(cacheA, config));
    await a.markDirty({ relPath: GONE_2999 });
    await a.markDirty({ relPath: config });
    await a.pushChanged();

    // The scoped pull reads and saves the whole index, so leaving the
    // data deletion for a later pull would strand the file with no entry.
    await b.pullChanged({ subdirs: ["config"] });
    assertEquals(await exists(join(cacheB, config)), false);
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await exists(join(cacheB, "config/other.json")), true);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a dirty-path push only drops peer deletions in the shards it read", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-shard-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-shard-b-" });
  try {
    const other = "data/@t/other/id2/old/1/raw";
    const mock = createMockOciClient();
    await seedSynced2999(mock, {
      [KEPT_2999]: "kept",
      [other]: "othr",
      "data/@t/other/id2/cur/1/raw": "cur!",
    });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, other);

    // B's push reads only the model shard holding DIR_2999.
    await writeFresh2999(b, cacheB);
    await b.pushChanged();

    assertEquals(await exists(join(cacheB, other)), true);
    assertEquals(mock.storage.has(other), false);

    // The scoped push merged its delta into the saved index, so the
    // entry it did not read is still there for the next pull to drop.
    await b.pullChanged();
    assertEquals(await exists(join(cacheB, other)), false);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a pull keeps the local copy when the index lists an object that is gone", async () => {
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-prune-" });
  try {
    const files = { [GONE_2999]: "gone", [KEPT_2999]: "kept" };
    const mock = createMockOciClient();
    await seedSynced2999(mock, files);
    const b = new OciCacheSyncService(mock, cacheB);
    await b.pullChanged();

    // The object vanished while the index still lists it: an expiry rule
    // or a manual delete, not a peer's GC (a GC removes the entry too). The
    // unchanged local copy may be the last one, so the pull keeps it for
    // the next push to restore. Another commit moves _meta.json on, so B's
    // pull takes the slow path.
    await seedSynced2999(mock, files, { commitSeq: 2 });
    mock.storage.delete(GONE_2999);
    await b.pullChanged();

    assertEquals(await Deno.readTextFile(join(cacheB, GONE_2999)), "gone");
    assertEquals(await Deno.readTextFile(join(cacheB, KEPT_2999)), "kept");
  } finally {
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a metadata-only pull drops a file a peer deleted", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-lazy-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-lazy-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    await b.pullChanged({ metadataOnly: true });
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await exists(join(cacheB, KEPT_2999)), true);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a namespaced pull and push keep a peer's deletion", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-ns-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-ns-b-" });
  try {
    const ns = "team";
    const mock = createMockOciClient();
    await seedSynced2999(
      mock,
      { [GONE_2999]: "gone", [KEPT_2999]: "kept" },
      { namespace: ns },
    );
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged({ namespace: ns });
    await b.pullChanged({ namespace: ns });

    await Deno.remove(join(cacheA, ns, GONE_2999));
    await a.markDirty({ relPath: `${ns}/${GONE_2999}` });
    await a.pushChanged({ namespace: ns });
    assertEquals(mock.storage.has(`${ns}/${GONE_2999}`), false);

    await b.pullChanged({ namespace: ns });
    assertEquals(await exists(join(cacheB, ns, GONE_2999)), false);

    await Deno.mkdir(join(cacheB, ns, DIR_2999, "new/1"), { recursive: true });
    await Deno.writeTextFile(join(cacheB, ns, FRESH_2999), "new!");
    await b.markDirty({ relPath: `${ns}/${DIR_2999}` });
    await b.pushChanged({ namespace: ns });

    assertEquals(mock.storage.has(`${ns}/${GONE_2999}`), false);
    assertEquals(mock.storage.has(`${ns}/${FRESH_2999}`), true);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a missing remote index removes nothing from the cache", async () => {
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-empty-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const b = new OciCacheSyncService(mock, cacheB);
    await b.pullChanged();

    // No _meta.json and no monolith: pullIndex falls back to discovery
    // over an empty bucket, which says nothing about what peers deleted.
    mock.storage.clear();
    await b.pullChanged();

    assertEquals(await exists(join(cacheB, GONE_2999)), true);
    assertEquals(await exists(join(cacheB, KEPT_2999)), true);
  } finally {
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: an empty remote index removes nothing from the cache", async () => {
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-zero-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const b = new OciCacheSyncService(mock, cacheB);
    await b.pullChanged();

    // A readable _meta.json that lists no shards reads the same as a
    // wiped index.
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(
        JSON.stringify({ version: 2, partitions: [], commitSeq: 5 }),
      ),
    );
    await b.pullChanged();

    assertEquals(await exists(join(cacheB, GONE_2999)), true);
    assertEquals(await exists(join(cacheB, KEPT_2999)), true);
  } finally {
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a monolith-index pull drops a file a peer deleted", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-v1-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-v1-b-" });
  try {
    const files = { [GONE_2999]: "gone", [KEPT_2999]: "kept" };
    const entries: Record<
      string,
      { key: string; size: number; lastModified: string; sha256: string }
    > = {};
    const mock = createMockOciClient();
    for (const [rel, body] of Object.entries(files)) {
      entries[rel] = {
        ...indexEntry(rel, body.length),
        sha256: await sha256Hex(body),
      };
      mock.storage.set(rel, new TextEncoder().encode(body));
    }
    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);
    assertEquals(mock.storage.has(GONE_2999), false);

    await b.pullChanged();
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await Deno.readTextFile(join(cacheB, KEPT_2999)), "kept");
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: pullIndex reports only an index it fetched as remote", async () => {
  const cache = await Deno.makeTempDir({ prefix: "ocisync-2999-flag-" });
  const emptyCache = await Deno.makeTempDir({ prefix: "ocisync-2999-flag-e-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { [KEPT_2999]: "kept" });

    const fetched = new OciCacheSyncService(mock, cache);
    const fetchedReport = { fromRemote: false };
    assertEquals(
      await fetched.pullIndex({ forceRemote: true, report: fetchedReport }) !==
        null,
      true,
    );
    assertEquals(fetchedReport.fromRemote, true);

    // TTL hit on the local copy: null, like a NotFound, but no remote read.
    const cached = new OciCacheSyncService(mock, cache);
    const cachedReport = { fromRemote: true };
    assertEquals(await cached.pullIndex({ report: cachedReport }), null);
    assertEquals(cachedReport.fromRemote, false);

    // NotFound, then discovery over an empty bucket.
    const discovered = new OciCacheSyncService(
      createMockOciClient(),
      emptyCache,
    );
    const discoveredReport = { fromRemote: true };
    assertEquals(
      await discovered.pullIndex({
        forceRemote: true,
        report: discoveredReport,
      }),
      null,
    );
    assertEquals(discoveredReport.fromRemote, false);
  } finally {
    await Deno.remove(cache, { recursive: true });
    await Deno.remove(emptyCache, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a models-scoped pull that falls back to the whole index drops a file a peer deleted", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-models-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-models-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    // A model with no shard sends the scoped pull to the whole index.
    await b.pullChanged(
      {
        context: { models: [{ modelType: "@t/none", modelId: "id9" }] },
      } as Parameters<typeof b.pullChanged>[0],
    );
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await Deno.readTextFile(join(cacheB, KEPT_2999)), "kept");

    await writeFresh2999(b, cacheB);
    await b.pushChanged();
    assertEquals(mock.storage.has(GONE_2999), false);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: a pull drops every file of a model whose shard a peer emptied", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-emptied-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-emptied-b-" });
  try {
    const config = "config/settings.json";
    const mock = createMockOciClient();
    await seedSynced2999(mock, {
      [GONE_2999]: "gone",
      [KEPT_2999]: "kept",
      [config]: "{}",
    });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    // Deleting all of a model's data empties its shard, which unlists it
    // from _meta.json. That is a deletion, not a shard the pull missed.
    await Deno.remove(join(cacheA, DIR_2999), { recursive: true });
    await a.markDirty({ relPath: DIR_2999 });
    await a.pushChanged();
    assertEquals(mock.storage.has(KEPT_2999), false);

    await b.pullChanged();
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
    assertEquals(await exists(join(cacheB, KEPT_2999)), false);
    assertEquals(await exists(join(cacheB, config)), true);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: the next pull finishes removals an interrupted pull left", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-abort-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-abort-b-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [GONE_2999]: "gone", [KEPT_2999]: "kept" });
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    // B's pull is cancelled once it has read the shards, before it removes
    // anything.
    const controller = new AbortController();
    const get = mock.getObject.bind(mock);
    mock.getObject = async (key, signal) => {
      const result = await get(key, signal);
      if (key.startsWith("_index/data--")) controller.abort();
      return result;
    };
    try {
      await assertRejects(() => b.pullChanged({ signal: controller.signal }));
    } finally {
      mock.getObject = get;
    }
    assertEquals(await exists(join(cacheB, GONE_2999)), true);

    await b.pullChanged();
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

Deno.test("swamp-club#2999: the next pull finishes removals an interrupted monolith-index pull left", async () => {
  const cacheA = await Deno.makeTempDir({ prefix: "ocisync-2999-v1abort-a-" });
  const cacheB = await Deno.makeTempDir({ prefix: "ocisync-2999-v1abort-b-" });
  try {
    const files = { [GONE_2999]: "gone", [KEPT_2999]: "kept" };
    const entries: Record<
      string,
      { key: string; size: number; lastModified: string; sha256: string }
    > = {};
    const mock = createMockOciClient();
    for (const [rel, body] of Object.entries(files)) {
      entries[rel] = {
        ...indexEntry(rel, body.length),
        sha256: await sha256Hex(body),
      };
      mock.storage.set(rel, new TextEncoder().encode(body));
    }
    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    const a = new OciCacheSyncService(mock, cacheA);
    const b = new OciCacheSyncService(mock, cacheB);
    await a.pullChanged();
    await b.pullChanged();

    await peerDeletes2999(a, cacheA, GONE_2999);

    // B's pull is cancelled once it has fetched the index, before it
    // removes anything.
    const controller = new AbortController();
    const get = mock.getObject.bind(mock);
    mock.getObject = async (key, signal) => {
      const result = await get(key, signal);
      if (key === ".datastore-index.json") controller.abort();
      return result;
    };
    try {
      await assertRejects(() => b.pullChanged({ signal: controller.signal }));
    } finally {
      mock.getObject = get;
    }
    assertEquals(await exists(join(cacheB, GONE_2999)), true);

    await b.pullChanged();
    assertEquals(await exists(join(cacheB, GONE_2999)), false);
  } finally {
    await Deno.remove(cacheA, { recursive: true });
    await Deno.remove(cacheB, { recursive: true });
  }
});

// -- fetchContent (swamp-club#3161) ------------------------------------------

/** The migration read cases, each run plain and namespaced. */
const MIGRATION_READ_CASES = [
  "read-only-methods-make-no-writes",
  "remote-index-matches-push",
  "remote-index-reports-missing-object",
  "remote-index-version-changes",
  "remote-index-reads-the-listing",
  "local-sync-state-dirty",
  "local-sync-state-file-record",
  "local-sync-state-persists",
  "local-sync-state-writes-nothing",
  "internal-paths",
];

Deno.test("fetchContent: passes core's round-trip conformance suite (swamp-club#3161)", async () => {
  const result = await assertSyncServiceRoundTripConformance(async () => {
    const mock = createMockOciClient();
    const firstCache = await Deno.makeTempDir({ prefix: "ocisync-conf-a-" });
    const secondCache = await Deno.makeTempDir({ prefix: "ocisync-conf-b-" });
    // 403 is not retried, so one denial fails the whole call.
    const failOnce = (method: "putObject" | "getObject") => {
      const original = mock[method];
      mock[method] = (() => {
        mock[method] = original as never;
        return Promise.reject(makeOciErr(403));
      }) as never;
    };
    // A first pull of an empty bucket leaves no sidecar, so the next push
    // walks the whole cache. The repair cases need a cache that has synced
    // and is clean, which takes one pull more than the suite's warm-up. A
    // separate service, because a pull binds the namespace.
    await new OciCacheSyncService(mock, firstCache).pullChanged();
    // Counts every mutating call, whichever method makes it.
    let writes = 0;
    for (
      const method of [
        "putObject",
        "putObjectConditional",
        "putObjectCas",
        "deleteObject",
        "copyObject",
      ] as const
    ) {
      const inner = (mock[method] as (...args: unknown[]) => unknown).bind(
        mock,
      );
      (mock as unknown as Record<string, unknown>)[method] = (
        ...args: unknown[]
      ) => {
        writes++;
        return inner(...args);
      };
    }
    const first = {
      service: new OciCacheSyncService(mock, firstCache),
      cacheDir: firstCache,
    };
    return {
      first,
      second: {
        service: new OciCacheSyncService(mock, secondCache),
        cacheDir: secondCache,
      },
      failNextPush: () => failOnce("putObject"),
      failNextFetch: () => failOnce("getObject"),
      namespace: "conf-ns",
      remoteWrites: () => writes,
      removeRemoteObject: (key) => {
        mock.storage.delete(key);
      },
      // Through the client, so the etag moves as a real overwrite's does.
      replaceRemoteObject: async (key, bytes) => {
        await mock.putObject(key, bytes);
      },
      putRootKeyObject: async (ns, relPath, bytes) => {
        const cacheFile = join(firstCache, ns, ...relPath.split("/"));
        await Deno.mkdir(dirname(cacheFile), { recursive: true });
        await Deno.writeFile(cacheFile, bytes);
        await first.service.markDirty({ namespace: ns });
        await first.service.pushChanged({ namespace: ns });
        const moved = mock.storage.get(`${ns}/${relPath}`);
        if (!moved) throw new Error(`push stored no ${ns}/${relPath}`);
        mock.storage.delete(`${ns}/${relPath}`);
        await mock.putObject(relPath, moved);
      },
      md5: "content-digest",
      reconnectSecond: () => new OciCacheSyncService(mock, secondCache),
      putControlPlaneObject: async (ns, key, bytes) => {
        await mock.putObject(
          ns ? `${ns}/_control/${key}` : `_control/${key}`,
          bytes,
        );
      },
      putFormatMarker: async (bytes) => {
        await mock.putObject("_control/datastore-format", bytes);
      },
      cleanup: async () => {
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
      "mark-between-prepare-and-commit",
      "remark-between-prepare-and-commit",
      "bulk-between-prepare-and-commit",
      "vanish-during-walk",
      "repair-unpushed",
      "repair-unpushed-keeps-pending",
      "repair-unpushed-keeps-fingerprint",
      "repair-unpushed-classifies",
      "repair-unpushed-peer-deleted",
      "repair-unpushed-already-present",
      ...MIGRATION_READ_CASES,
      ...MIGRATION_READ_CASES.map((name) => `${name}-namespaced`),
      "remote-index-object-keys-namespaced",
      "control-plane-read-scopes",
      "control-plane-read-never-binds",
      "control-plane-read-makes-no-writes",
      "control-plane-read-skips",
      "control-plane-versions-move",
      "control-plane-candidates-not-merged",
      "index-versions-move",
      "migration-nonce-remote-index",
      "migration-nonce-control-plane",
      "migration-nonce-fetch",
    ]
  ) {
    assert(result.passed.includes(name), `${name} did not run`);
  }
  for (const { name, reason } of result.skipped) {
    console.log(`skipped ${name}: ${reason}`);
  }
});

const RAW_3161 = "data/m/1/raw";

Deno.test("fetchContent: reads the cache-relative path as the key and never adds the namespace again", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    mock.storage.set(RAW_3161, new TextEncoder().encode("root"));
    mock.storage.set(`ns/${RAW_3161}`, new TextEncoder().encode("namespaced"));

    const root = await service.fetchContent(RAW_3161);
    assertEquals(new TextDecoder().decode(root!), "root");
    // An empty namespace is no namespace.
    await service.fetchContent(RAW_3161, { namespace: "" });
    assertEquals(mock.gets, [RAW_3161, RAW_3161]);

    mock.gets.length = 0;
    const namespaced = await service.fetchContent(`ns/${RAW_3161}`, {
      namespace: "ns",
    });
    assertEquals(new TextDecoder().decode(namespaced!), "namespaced");
    assertEquals(mock.gets, [`ns/${RAW_3161}`], "the namespaced object wins");
    assertEquals(mock.bucketCheck.checks, 0, "a hit never checks the bucket");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: rejects a path outside the namespace or the datastore without a request", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    mock.storage.set(RAW_3161, new TextEncoder().encode("root"));
    mock.storage.set(`other/${RAW_3161}`, new TextEncoder().encode("other"));
    mock.storage.set("/x", new TextEncoder().encode("slash"));

    for (
      const relPath of [RAW_3161, `other/${RAW_3161}`, "ns", "ns/", "ns//x"]
    ) {
      await assertRejects(
        () => service.fetchContent(relPath, { namespace: "ns" }),
        Error,
        'is not a file in namespace "ns"',
      );
    }
    for (
      const relPath of [
        "",
        `/${RAW_3161}`,
        `\\${RAW_3161}`,
        `C:/${RAW_3161}`,
        "c:\\data\\raw",
        "data/../data/m/1/raw",
        "data\\..\\raw",
        "..",
      ]
    ) {
      await assertRejects(
        () => service.fetchContent(relPath),
        Error,
        "Path traversal rejected",
      );
    }
    await assertRejects(
      () => service.fetchContent("ns/../other/raw", { namespace: "ns" }),
      Error,
      "Path traversal rejected",
    );
    assertEquals(mock.gets, []);
    assertEquals(mock.bucketCheck.checks, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: with a namespace, never reads the pre-namespace root key", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    // Only at the root: another tenant's object, or a migration leftover.
    mock.storage.set(RAW_3161, new TextEncoder().encode("root"));

    assertEquals(
      await service.fetchContent(`ns/${RAW_3161}`, { namespace: "ns" }),
      null,
    );
    assertEquals(mock.gets, [`ns/${RAW_3161}`]);
    assertEquals(mock.bucketCheck.checks, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: a 404 is null only once the bucket is confirmed", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);

    assertEquals(await service.fetchContent(RAW_3161), null);
    assertEquals(mock.gets, [RAW_3161]);
    assertEquals(mock.bucketCheck.checks, 1);

    mock.gets.length = 0;
    assertEquals(
      await service.fetchContent(`ns/${RAW_3161}`, { namespace: "ns" }),
      null,
    );
    assertEquals(mock.gets, [`ns/${RAW_3161}`]);
    assertEquals(mock.bucketCheck.checks, 2);

    // A bucket that is not there either: the 404 says nothing about the file.
    const noBucket = new NotFoundError("OCI listObjects not found (404)");
    mock.bucketCheck.failure = noBucket;
    const error = await assertRejects(
      () => service.fetchContent(RAW_3161),
      Error,
      "the bucket could not be confirmed",
    );
    assertEquals(error.cause, noBucket);

    // Any other failure of the check reaches the caller as it is, so its
    // name and HTTP status still say whether to retry.
    for (const failure of [makeOciErr(403), new TypeError("network down")]) {
      mock.bucketCheck.failure = failure;
      const thrown = await assertRejects(() => service.fetchContent(RAW_3161));
      assertEquals(thrown, failure);
    }

    // A signal that aborts between the object read and the bucket check.
    mock.bucketCheck.failure = null;
    const controller = new AbortController();
    const get = mock.getObject.bind(mock);
    mock.getObject = (key, signal) => {
      const result = get(key, signal);
      controller.abort();
      return result;
    };
    const aborted = await assertRejects(
      () => service.fetchContent(RAW_3161, { signal: controller.signal }),
    );
    assertEquals((aborted as Error).name, "AbortError");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: retries a transient failure of the read and of the bucket check", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    mock.storage.set(RAW_3161, new TextEncoder().encode("root"));

    // One 503 on the read, then the object.
    let reads = 0;
    const get = mock.getObject.bind(mock);
    mock.getObject = (key, signal) =>
      key === RAW_3161 && ++reads === 1
        ? Promise.reject(makeOciErr(503))
        : get(key, signal);
    const fetched = await service.fetchContent(RAW_3161);
    assertEquals(new TextDecoder().decode(fetched!), "root");
    assertEquals(reads, 2);
    mock.getObject = get;

    // One 503 on the bucket check of a missing file, then the listing.
    const list = mock.listObjects.bind(mock);
    mock.listObjects = (subPrefix, pageToken, signal) =>
      mock.bucketCheck.checks === 0
        ? (mock.bucketCheck.checks++, Promise.reject(makeOciErr(503)))
        : list(subPrefix, pageToken, signal);
    assertEquals(await service.fetchContent("data/m/1/missing"), null);
    assertEquals(mock.bucketCheck.checks, 2);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: honors an aborted signal", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    mock.storage.set(RAW_3161, new TextEncoder().encode("root"));
    const controller = new AbortController();
    controller.abort();
    const error = await assertRejects(
      () => service.fetchContent(RAW_3161, { signal: controller.signal }),
    );
    assertEquals((error as Error).name, "AbortError");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

/** Every file under `dir` with its bytes and mtime, keyed by relative path. */
async function snapshotDir3161(
  dir: string,
  rel = "",
): Promise<Record<string, string>> {
  const out: Record<string, string> = {};
  for await (const entry of Deno.readDir(join(dir, rel))) {
    const child = rel ? `${rel}/${entry.name}` : entry.name;
    if (entry.isDirectory) {
      Object.assign(out, await snapshotDir3161(dir, child));
    } else {
      const path = join(dir, child);
      const stat = await Deno.stat(path);
      out[child] = `${stat.mtime?.getTime()}:${await sha256Hex(
        await Deno.readTextFile(path),
      )}`;
    }
  }
  return out;
}

Deno.test("fetchContent: changes nothing in the cache and binds no namespace", async () => {
  const mock = createMockOciClient();
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  const freshCache = await Deno.makeTempDir({ prefix: "ocisync-fetch-" });
  try {
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    await service.markDirty({ relPath: RAW_3161 });
    await seedFile(cachePath, RAW_3161, "local");
    await service.pushChanged();
    // A pending change that differs from the remote copy.
    await service.markDirty({ relPath: RAW_3161 });
    await seedFile(cachePath, RAW_3161, "local, not pushed");
    const before = await snapshotDir3161(cachePath);

    const fetched = await service.fetchContent(RAW_3161);
    assertEquals(new TextDecoder().decode(fetched!), "local");
    assertEquals(await service.fetchContent("data/m/1/missing"), null);

    assertEquals(await snapshotDir3161(cachePath), before);
    // The pending change is still pending.
    await service.pushChanged();
    assertEquals(
      new TextDecoder().decode(mock.storage.get(RAW_3161)),
      "local, not pushed",
    );

    // A service that has not synced yet stays unbound.
    const fresh = new OciCacheSyncService(mock, freshCache);
    await fresh.fetchContent(`ns/${RAW_3161}`, { namespace: "ns" });
    assertEquals(await snapshotDir3161(freshCache), {});
    await fresh.pullChanged();
  } finally {
    await Deno.remove(cachePath, { recursive: true });
    await Deno.remove(freshCache, { recursive: true });
  }
});

/**
 * A local stand-in for the OCI JSON API that answers object reads from
 * `objects` and the object listing that confirms the bucket from `listing`,
 * and records the decoded object names requested. The 404 bodies are the
 * ones real OCI and fake-oci-server 1.56.1 were measured to send.
 */
function startFetchServer3161(opts: {
  objects?: Record<string, string>;
  objectMiss?: () => Response;
  listing?: () => Response;
}): {
  url: string;
  shutdown: () => Promise<void>;
  objectNames: string[];
  listings: string[];
} {
  const objectNames: string[] = [];
  const listings: string[] = [];
  const server = startIntegrationServer((req) => {
    const url = new URL(req.url);
    const object = url.pathname.match(/\/b\/b\/o\/(.+)$/);
    // The sync service's one read of the format marker (swamp-club#3549):
    // no marker, answered apart so the records show only fetchContent's own
    // requests.
    const requested = object ? decodeURIComponent(object[1]) : null;
    if (requested?.endsWith(DATASTORE_FORMAT_MARKER_KEY)) {
      return OCI_NO_SUCH_OBJECT_3161(requested);
    }
    if (
      !object &&
      url.searchParams.get("prefix")?.endsWith(DATASTORE_FORMAT_MARKER_KEY)
    ) {
      return Response.json({ kind: "storage#objects" });
    }
    if (!object) {
      listings.push(url.searchParams.get("prefix") ?? "");
      return opts.listing?.() ?? Response.json({ kind: "storage#objects" });
    }
    const name = decodeURIComponent(object[1]);
    objectNames.push(name);
    const body = opts.objects?.[name];
    if (body !== undefined) return new Response(body);
    return opts.objectMiss?.() ?? OCI_NO_SUCH_OBJECT_3161(name);
  });
  return { ...server, objectNames, listings };
}

const OCI_NO_SUCH_OBJECT_3161 = (name: string) =>
  new Response(`No such object: b/${name}`, {
    status: 404,
    headers: { "content-type": "text/html; charset=UTF-8" },
  });
const OCI_NO_SUCH_BUCKET_OBJECT_3161 = () =>
  new Response("The specified bucket does not exist.", {
    status: 404,
    headers: { "content-type": "text/html; charset=UTF-8" },
  });
const OCI_NO_SUCH_BUCKET_LISTING_3161 = () =>
  Response.json({
    error: { code: 404, message: "The specified bucket does not exist." },
  }, { status: 404 });
const HTML_PAGE_3161 = (status: number) => () =>
  new Response("<html><body>Blocked by gateway</body></html>", {
    status,
    headers: { "content-type": "text/html" },
  });

async function withFetchService3161(
  server: { url: string; shutdown: () => Promise<void> },
  prefix: string | undefined,
  fn: (service: OciCacheSyncService) => Promise<void>,
): Promise<void> {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-fetch-http-" });
  try {
    const client = new OciClient({
      bucket: "b",
      prefix,
      namespace: "testns",
      endpoint: server.url,
      defaultRequestTimeoutMs: 2000,
    }, null);
    await fn(new OciCacheSyncService(client, cachePath));
  } finally {
    await server.shutdown();
    await Deno.remove(cachePath, { recursive: true });
  }
}

// sanitizeResources: false in the tests below because the OciClient's fetch
// keeps pooled connections to the local server open past the test.
for (const prefix of [undefined, "swamp"]) {
  const label = prefix ? `bucket prefix "${prefix}"` : "no bucket prefix";
  const full = (key: string) => prefix ? `${prefix}/${key}` : key;

  Deno.test({
    name: `fetchContent over HTTP, ${label}: requests the exact object name`,
    sanitizeResources: false,
    fn: async () => {
      const server = startFetchServer3161({
        objects: {
          [full(RAW_3161)]: "root",
          [full(`ns/${RAW_3161}`)]: "namespaced",
          [full("data/root-only/raw")]: "root only",
        },
      });
      await withFetchService3161(server, prefix, async (service) => {
        const text = async (relPath: string, namespace?: string) =>
          new TextDecoder().decode(
            (await service.fetchContent(relPath, { namespace }))!,
          );
        assertEquals(await text(RAW_3161), "root");
        assertEquals(await text(`ns/${RAW_3161}`, "ns"), "namespaced");
        assertEquals(
          await service.fetchContent("ns/data/root-only/raw", {
            namespace: "ns",
          }),
          null,
          "the pre-namespace root key is not read",
        );
        assertEquals(server.objectNames, [
          full(RAW_3161),
          full(`ns/${RAW_3161}`),
          full("ns/data/root-only/raw"),
        ]);
        assertEquals(server.listings.length, 1);
      });
    },
  });

  Deno.test({
    name:
      `fetchContent over HTTP, ${label}: a missing object in an existing bucket is null`,
    sanitizeResources: false,
    fn: async () => {
      for (
        const objectMiss of [
          undefined,
          // fake-oci-server answers a bare text/plain body.
          () => new Response("Not Found", { status: 404 }),
        ]
      ) {
        const server = startFetchServer3161({ objectMiss });
        await withFetchService3161(server, prefix, async (service) => {
          assertEquals(await service.fetchContent(RAW_3161), null);
          assertEquals(server.objectNames, [full(RAW_3161)]);
          // One listing, scoped to the file that was asked for.
          assertEquals(server.listings, [full(RAW_3161)]);
        });
      }
    },
  });

  Deno.test({
    name:
      `fetchContent over HTTP, ${label}: a 404 that is not a missing object rejects`,
    sanitizeResources: false,
    fn: async () => {
      // No such bucket, as real OCI and as fake-oci-server answer it.
      for (
        const [objectMiss, listing] of [
          [OCI_NO_SUCH_BUCKET_OBJECT_3161, OCI_NO_SUCH_BUCKET_LISTING_3161],
          [
            () => new Response("Not Found", { status: 404 }),
            () =>
              Response.json({ error: { code: 404, message: "Not Found" } }, {
                status: 404,
              }),
          ],
          // Something answering 404 to everything in place of OCI.
          [HTML_PAGE_3161(404), HTML_PAGE_3161(404)],
        ] as const
      ) {
        const server = startFetchServer3161({ objectMiss, listing });
        await withFetchService3161(server, prefix, async (service) => {
          await assertRejects(
            () => service.fetchContent(RAW_3161),
            Error,
            "the bucket could not be confirmed",
          );
          assertEquals(server.listings.length, 1);
        });
      }

      // A listing that is refused keeps its own error and status.
      const denied = startFetchServer3161({ listing: HTML_PAGE_3161(403) });
      await withFetchService3161(denied, prefix, async (service) => {
        const error = await assertRejects(
          () => service.fetchContent(RAW_3161),
          OciOperationError,
        );
        assertEquals(error.httpStatusCode, 403);
      });

      // A page served with 200 in place of the listing is not a listing.
      const page = startFetchServer3161({ listing: HTML_PAGE_3161(200) });
      await withFetchService3161(page, prefix, async (service) => {
        await assertRejects(() => service.fetchContent(RAW_3161));
      });
    },
  });

  Deno.test({
    name:
      `fetchContent over HTTP, ${label}: an unreadable remote rejects, never null`,
    sanitizeResources: false,
    fn: async () => {
      for (
        const objectMiss of [
          HTML_PAGE_3161(403),
          () => new Response(null, { status: 401 }),
          () => new Response("{not json", { status: 400 }),
        ]
      ) {
        const server = startFetchServer3161({ objectMiss });
        await withFetchService3161(server, prefix, async (service) => {
          await assertRejects(
            () => service.fetchContent(RAW_3161),
            OciOperationError,
          );
          assertEquals(server.objectNames.length, 1);
          assertEquals(server.listings, []);
        });
      }
    },
  });
}

// One run, not one per prefix: each case waits out the retry backoff.
Deno.test({
  name:
    "fetchContent over HTTP: a remote that stays down rejects after its retries",
  sanitizeResources: false,
  fn: async () => {
    const down = startFetchServer3161({
      objectMiss: () => new Response("upstream down", { status: 500 }),
    });
    await withFetchService3161(down, undefined, async (service) => {
      const error = await assertRejects(
        () => service.fetchContent(RAW_3161),
        OciOperationError,
      );
      assertEquals(error.httpStatusCode, 500);
      assertEquals(down.objectNames.length, 3, "three attempts");
      assertEquals(down.listings, []);
    });

    // Nothing listening at all.
    const gone = startFetchServer3161({});
    await gone.shutdown();
    await withFetchService3161(gone, undefined, async (service) => {
      const error = await assertRejects(
        () => service.fetchContent(RAW_3161),
        OciOperationError,
      );
      assertEquals(error.httpStatusCode, null);
    });
  },
});

// -- swamp-club#3395: datastore-wide control-plane records stay at the root --

Deno.test("isDatastoreWideControlKey: writer/, lineage/ and datastore-format only", () => {
  assert(isDatastoreWideControlKey("_control/writer/lease"));
  // v3 replication lineage (swamp-club#3482).
  assert(isDatastoreWideControlKey("_control/lineage/7/started.json"));
  assert(isDatastoreWideControlKey("_control/lineage/7/head-3.json"));
  assert(isDatastoreWideControlKey("_control/lineage/7/confirmed.json"));
  assert(!isDatastoreWideControlKey("_control/lineage"));
  assert(!isDatastoreWideControlKey("_control/lineagex/7/started.json"));
  assert(isDatastoreWideControlKey("_control/writer/fence/1"));
  assert(isDatastoreWideControlKey("_control/datastore-format"));
  assert(!isDatastoreWideControlKey("_control/writer"));
  assert(!isDatastoreWideControlKey("_control/writerx/lease"));
  assert(!isDatastoreWideControlKey("_control/datastore-format-old"));
  assert(!isDatastoreWideControlKey("_control/datastore-format/x"));
  assert(!isDatastoreWideControlKey("_control/heartbeats/inst-1"));
  assert(!isDatastoreWideControlKey("my-ns/_control/writer/lease"));
});

Deno.test("controlPlaneStore: migration leaves writer/, lineage/ and datastore-format at the root (swamp-club#3395)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-cp-wide-" });
  try {
    const mock = createMockOciClient();
    // A namespace upgraded from solo: the legacy namespaced index exists.
    mock.storage.set("my-ns/.datastore-index.json", encodeIndex({}));
    mock.storage.set(
      "_control/writer/lease",
      new TextEncoder().encode("lease"),
    );
    mock.storage.set(
      "_control/datastore-format",
      new TextEncoder().encode(JSON.stringify({ format: 2 })),
    );
    mock.storage.set(
      "_control/lineage/7/started.json",
      new TextEncoder().encode("lineage"),
    );
    mock.storage.set(
      "_control/heartbeats/inst-1",
      new TextEncoder().encode("beat"),
    );
    mock.storage.set(
      "my-ns/.namespace.json",
      new TextEncoder().encode(JSON.stringify({
        namespace: "my-ns",
        repoId: "repo-1",
        registeredAt: new Date().toISOString(),
      })),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged({ namespace: "my-ns" });

    for (
      const key of [
        "_control/writer/lease",
        "_control/lineage/7/started.json",
        "_control/datastore-format",
      ]
    ) {
      assertEquals(
        mock.storage.has(key),
        true,
        `a datastore-wide record must stay at the root: ${key}`,
      );
      assertEquals(
        mock.storage.has(`my-ns/${key}`),
        false,
        `a datastore-wide record must never be copied into a namespace: ${key}`,
      );
    }
    assertEquals(
      new TextDecoder().decode(mock.storage.get("_control/writer/lease")),
      "lease",
    );
    // Every other root record still moves, as before.
    assertEquals(mock.storage.has("my-ns/_control/heartbeats/inst-1"), true);
    assertEquals(mock.storage.has("_control/heartbeats/inst-1"), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("isInternalCacheFile excludes _blobs/ chunk storage (swamp-club#3492)", () => {
  assert(isInternalCacheFile("_blobs"));
  assert(isInternalCacheFile("_blobs/_default/sha256/ab/" + "ab".repeat(32)));
  assert(!isInternalCacheFile("data/_blobs/file.yaml"));
  assert(!isInternalCacheFile("_blobsx/file.yaml"));
});

Deno.test("pullIndex discovery: leaves _blobs/ chunks out of a synthesized index (swamp-club#3492)", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-blobs-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@org/m/legit.yaml",
      new TextEncoder().encode("ok\n"),
    );
    mock.storage.set(
      "_blobs/_default/sha256/ab/" + "ab".repeat(32),
      new TextEncoder().encode("chunk"),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    await (service as unknown as {
      pullIndex: (
        opts: { forceRemote: boolean },
      ) => Promise<string | null>;
    }).pullIndex({ forceRemote: true });

    const indexPut = mock.puts.find((p) => p.key === ".datastore-index.json");
    assertExists(indexPut);
    const synthesized = JSON.parse(new TextDecoder().decode(indexPut.body));
    assertEquals(
      Object.keys(synthesized.entries).sort(),
      ["data/@org/m/legit.yaml"],
      "chunks under _blobs/ must never enter the file index",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#3546: only this copy's own mtime record skips the hash -------
//
// An index entry's localMtime is the mtime on whichever machine pushed it.
// No conformance helper covers sync change detection, so these assert it
// directly.

const OWN_3546 = ".datastore-local-mtimes.json";
const REL_3546 = "data/m/rec/raw";
/** An mtime well over a second old, so the coarse-mtime guard is clear. */
const OLD_MTIME_3546 = new Date(Date.UTC(2026, 0, 1));

/** Seeds a local file and sets its mtime to OLD_MTIME_3546. */
async function seedOld3546(
  cachePath: string,
  rel: string,
  body: string,
): Promise<void> {
  await seedFile(cachePath, rel, body);
  await Deno.utime(join(cachePath, rel), OLD_MTIME_3546, OLD_MTIME_3546);
}

async function readOwn3546(
  cachePath: string,
): Promise<
  Record<string, { mtime: string; size: number; sha256?: string }>
> {
  return JSON.parse(await Deno.readTextFile(join(cachePath, OWN_3546))).files;
}

Deno.test("swamp-club#3546: pullChanged replaces a same-size file whose mtime only matches the pusher's localMtime", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-pull-" });
  try {
    const mock = createMockOciClient();
    await seedOld3546(cachePath, REL_3546, "AAAA");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 4,
          lastModified: new Date().toISOString(),
          // The pusher's mtime, identical by coincidence (cp -p, restore).
          localMtime: OLD_MTIME_3546.toISOString(),
          sha256: await sha256Hex("BBBB"),
        },
      }),
    );
    mock.storage.set(REL_3546, new TextEncoder().encode("BBBB"));

    await new OciCacheSyncService(mock, cachePath).pullChanged();

    assertEquals(
      await Deno.readTextFile(join(cachePath, REL_3546)),
      "BBBB",
      "a foreign localMtime must not vouch for this copy's bytes",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: an unchanged same-size file is not re-downloaded, and is recorded as this copy's own", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-keep-" });
  try {
    const mock = createMockOciClient();
    const sha256 = await sha256Hex("AAAA");
    await seedOld3546(cachePath, REL_3546, "AAAA");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 4,
          lastModified: new Date().toISOString(),
          sha256,
        },
      }),
    );
    mock.storage.set(REL_3546, new TextEncoder().encode("AAAA"));

    const service = new OciCacheSyncService(mock, cachePath);
    mock.gets.length = 0;
    await service.pullChanged();
    await new OciCacheSyncService(mock, cachePath).pullChanged();

    assertEquals(mock.gets.filter((k) => k === REL_3546).length, 0);
    assertEquals((await readOwn3546(cachePath))[REL_3546], {
      mtime: OLD_MTIME_3546.toISOString(),
      size: 4,
      sha256,
    });
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: pushChanged uploads a same-size edit whose mtime only matches the pusher's localMtime", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-push-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 4,
          lastModified: new Date().toISOString(),
          localMtime: OLD_MTIME_3546.toISOString(),
          sha256: await sha256Hex("AAAA"),
        },
      }),
    );
    mock.storage.set(REL_3546, new TextEncoder().encode("AAAA"));
    await seedOld3546(cachePath, REL_3546, "BBBB");

    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(
      new TextDecoder().decode(mock.storage.get(REL_3546)),
      "BBBB",
      "the local edit must be pushed",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: pushChanged uploads a same-size hashless entry this copy never recorded, and the entry gains a sha256", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-hless-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 4,
          lastModified: new Date().toISOString(),
          localMtime: OLD_MTIME_3546.toISOString(),
        },
      }),
    );
    mock.storage.set(REL_3546, new TextEncoder().encode("AAAA"));
    await seedOld3546(cachePath, REL_3546, "BBBB");

    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(new TextDecoder().decode(mock.storage.get(REL_3546)), "BBBB");
    const local = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-index.json")),
    );
    assertEquals(local.entries[REL_3546].sha256, await sha256Hex("BBBB"));
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: once recorded, a peer's deletion does not remove a locally edited hashless file whose mtime only matches the pusher's", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-gone-" });
  try {
    const mock = createMockOciClient();
    // Remote: a peer deleted GONE_2999; KEPT_2999 remains.
    await seedSynced2999(mock, { [KEPT_2999]: "kept" });
    // This copy's last-synced index still lists GONE_2999, hashless, with
    // the pusher's mtime.
    await seedFile(
      cachePath,
      ".datastore-index.json",
      new TextDecoder().decode(encodeIndex({
        [GONE_2999]: {
          ...indexEntry(GONE_2999, 4),
          localMtime: OLD_MTIME_3546.toISOString(),
        },
      })),
    );
    await seedOld3546(cachePath, GONE_2999, "edit");
    // An own record already exists, so nothing is seeded from the index
    // (that happens only once, on upgrade — swamp-club#3550).
    await seedFile(
      cachePath,
      OWN_3546,
      JSON.stringify({ version: 1, files: {} }),
    );

    await new OciCacheSyncService(mock, cachePath).pullChanged();

    assertEquals(
      await Deno.readTextFile(join(cachePath, GONE_2999)),
      "edit",
      "only this copy's own record may authorise removing the file",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: a namespaced cache records its files under the index key", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-ns-" });
  try {
    const mock = createMockOciClient();
    const sha256 = await sha256Hex("hello");
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 5,
          lastModified: new Date().toISOString(),
          sha256,
        },
      }),
    );
    mock.storage.set(`my-ns/${REL_3546}`, new TextEncoder().encode("hello"));
    await seedFile(
      cachePath,
      "my-ns/.namespace.json",
      JSON.stringify({
        namespace: "my-ns",
        repoId: "test",
        registeredAt: "2026-01-01T00:00:00Z",
      }),
    );
    await seedOld3546(cachePath, `my-ns/${REL_3546}`, "hello");

    await new OciCacheSyncService(mock, cachePath).pullChanged({
      namespace: "my-ns",
    });

    const own = await readOwn3546(cachePath);
    assertEquals(own[REL_3546]?.sha256, sha256);
    assertEquals(own[`my-ns/${REL_3546}`], undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: the own mtime record is internal and never uploaded", async () => {
  assert(isInternalCacheFile(OWN_3546));
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-int-" });
  try {
    const mock = createMockOciClient();
    await seedFile(cachePath, REL_3546, "AAAA");
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pushChanged();
    await Deno.writeTextFile(join(cachePath, REL_3546), "BBBB");
    await service.markDirty({ relPath: REL_3546 });
    await service.pushChanged();

    assert(await exists(join(cachePath, OWN_3546)));
    assertEquals(mock.puts.filter((p) => p.key.endsWith(OWN_3546)).length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3546: a corrupt own mtime record falls back to hashing", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3546-bad-" });
  try {
    const mock = createMockOciClient();
    await seedOld3546(cachePath, REL_3546, "AAAA");
    await seedFile(cachePath, OWN_3546, "{not json");
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [REL_3546]: {
          key: REL_3546,
          size: 4,
          lastModified: new Date().toISOString(),
          sha256: await sha256Hex("BBBB"),
        },
      }),
    );
    mock.storage.set(REL_3546, new TextEncoder().encode("BBBB"));

    await new OciCacheSyncService(mock, cachePath).pullChanged();

    assertEquals(await Deno.readTextFile(join(cachePath, REL_3546)), "BBBB");
    assertEquals((await readOwn3546(cachePath))[REL_3546]?.size, 4);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club#3550: a cache upgraded from before #3546 has no own record. Its
// hashless (legacy) entries are seeded once from the index it last synced, so
// they are trusted as before #3546; entries with a sha256 are not seeded.
// No conformance helper covers sync change detection, so these assert it
// directly.

const LEGACY_3550 = "data/m/legacy/raw";

/** Writes a hashless entry for each file, with this copy's mtime. */
function legacyIndex3550(
  files: Record<string, string>,
): Record<string, ReturnType<typeof indexEntry> & { localMtime: string }> {
  const entries: Record<
    string,
    ReturnType<typeof indexEntry> & { localMtime: string }
  > = {};
  for (const [rel, body] of Object.entries(files)) {
    entries[rel] = {
      ...indexEntry(rel, body.length),
      localMtime: OLD_MTIME_3546.toISOString(),
    };
  }
  return entries;
}

/**
 * An upgraded cache: the local files with OLD_MTIME_3546, an on-disk index
 * listing them hashless with that mtime, and no own record.
 */
async function seedUpgraded3550(
  cachePath: string,
  files: Record<string, string>,
): Promise<void> {
  for (const [rel, body] of Object.entries(files)) {
    await seedOld3546(cachePath, rel, body);
  }
  await seedFile(
    cachePath,
    ".datastore-index.json",
    new TextDecoder().decode(encodeIndex(legacyIndex3550(files))),
  );
}

/** Puts `files` on the remote under a hashless monolith index. */
function seedLegacyRemote3550(
  mock: ReturnType<typeof createMockOciClient>,
  files: Record<string, string>,
): void {
  mock.storage.set(
    ".datastore-index.json",
    encodeIndex(legacyIndex3550(files)),
  );
  for (const [rel, body] of Object.entries(files)) {
    mock.storage.set(rel, new TextEncoder().encode(body));
  }
}

/** The private own-record loader, bound to the root namespace first. */
function ownLoader3550(
  service: OciCacheSyncService,
): () => Promise<
  Map<string, { mtime: string; size: number; sha256?: string }>
> {
  const s = service as unknown as {
    bindNamespace(ns: string | undefined): void;
    loadOwnMtimes(): Promise<
      Map<string, { mtime: string; size: number; sha256?: string }>
    >;
  };
  s.bindNamespace(undefined);
  return () => s.loadOwnMtimes();
}

Deno.test("swamp-club#3550: after upgrading, a pull drops an unchanged legacy file a peer deleted, and a push does not restore it", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-gone-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [KEPT_2999]: "kept" });
    await seedUpgraded3550(cachePath, { [GONE_2999]: "gone" });

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    assertEquals(await exists(join(cachePath, GONE_2999)), false);

    await service.pushChanged();
    assertEquals(mock.storage.has(GONE_2999), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: after upgrading, a push does not re-upload an unchanged legacy file", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-push-" });
  try {
    const mock = createMockOciClient();
    seedLegacyRemote3550(mock, { [LEGACY_3550]: "AAAA" });
    await seedUpgraded3550(cachePath, { [LEGACY_3550]: "AAAA" });

    mock.puts.length = 0;
    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(mock.puts.filter((p) => p.key === LEGACY_3550).length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: only hashless entries are seeded; a hashed one whose localMtime matches is still replaced on pull", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-hash-" });
  try {
    const mock = createMockOciClient();
    const hashed = {
      key: REL_3546,
      size: 4,
      lastModified: new Date().toISOString(),
      // Matches the local file's mtime, so only the sha256 stops the seed.
      localMtime: OLD_MTIME_3546.toISOString(),
      sha256: await sha256Hex("BBBB"),
    };
    const entries = {
      ...legacyIndex3550({ [LEGACY_3550]: "keep" }),
      [REL_3546]: hashed,
    };
    mock.storage.set(".datastore-index.json", encodeIndex(entries));
    mock.storage.set(LEGACY_3550, new TextEncoder().encode("keep"));
    mock.storage.set(REL_3546, new TextEncoder().encode("BBBB"));
    await seedOld3546(cachePath, LEGACY_3550, "keep");
    await seedOld3546(cachePath, REL_3546, "AAAA");
    await seedFile(
      cachePath,
      ".datastore-index.json",
      new TextDecoder().decode(encodeIndex(entries)),
    );

    const service = new OciCacheSyncService(mock, cachePath);
    const seeded = await ownLoader3550(service)();
    assertEquals(seeded.has(LEGACY_3550), true);
    assertEquals(seeded.has(REL_3546), false);

    await service.pullChanged();
    assertEquals(await Deno.readTextFile(join(cachePath, REL_3546)), "BBBB");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: a corrupt own record is not seeded, so a legacy file is pushed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-bad-" });
  try {
    const mock = createMockOciClient();
    seedLegacyRemote3550(mock, { [LEGACY_3550]: "AAAA" });
    await seedUpgraded3550(cachePath, { [LEGACY_3550]: "AAAA" });
    await seedFile(cachePath, OWN_3546, "{not json");

    mock.puts.length = 0;
    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(mock.puts.filter((p) => p.key === LEGACY_3550).length, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: seeding happens once per cache", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-once-" });
  try {
    const mock = createMockOciClient();
    seedLegacyRemote3550(mock, { [LEGACY_3550]: "AAAA" });
    await seedUpgraded3550(cachePath, { [LEGACY_3550]: "AAAA" });

    await ownLoader3550(new OciCacheSyncService(mock, cachePath))();
    assertEquals((await readOwn3546(cachePath))[LEGACY_3550]?.size, 4);

    // Dropping the entry means "not verified", never "seed again".
    await seedFile(
      cachePath,
      OWN_3546,
      JSON.stringify({ version: 1, files: {} }),
    );
    mock.puts.length = 0;
    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(mock.puts.filter((p) => p.key === LEGACY_3550).length, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: seeding reads the last-synced index even when a pullIndex replaces it first", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-first-" });
  try {
    const mock = createMockOciClient();
    // The remote entry carries the pusher's mtime, not this copy's.
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [LEGACY_3550]: {
          ...indexEntry(LEGACY_3550, 4),
          localMtime: new Date(Date.UTC(2025, 5, 1)).toISOString(),
        },
      }),
    );
    mock.storage.set(LEGACY_3550, new TextEncoder().encode("AAAA"));
    await seedUpgraded3550(cachePath, { [LEGACY_3550]: "AAAA" });

    const service = new OciCacheSyncService(mock, cachePath);
    ownLoader3550(service); // binds the namespace, as a sync call would
    await service.pullIndex({ forceRemote: true });
    mock.puts.length = 0;
    await service.pushChanged();

    assertEquals(mock.puts.filter((p) => p.key === LEGACY_3550).length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: a hydrate before the namespace is bound does not use up the seed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-hyd-" });
  try {
    const mock = createMockOciClient();
    await seedSynced2999(mock, { [KEPT_2999]: "kept" });
    await seedUpgraded3550(cachePath, { [GONE_2999]: "gone" });

    const service = new OciCacheSyncService(mock, cachePath);
    assertEquals(await service.hydrateFile(KEPT_2999), true);
    await service.pullChanged();

    assertEquals(await exists(join(cachePath, GONE_2999)), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: concurrent first loads share one seed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-conc-" });
  try {
    const mock = createMockOciClient();
    await seedUpgraded3550(cachePath, { [LEGACY_3550]: "AAAA" });

    const load = ownLoader3550(new OciCacheSyncService(mock, cachePath));
    const [first, second] = await Promise.all([load(), load()]);

    assertEquals(first === second, true);
    assertEquals(first.get(LEGACY_3550), {
      mtime: OLD_MTIME_3546.toISOString(),
      size: 4,
    });
    assertEquals(Object.keys(await readOwn3546(cachePath)), [LEGACY_3550]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3550: an upgraded repo with many legacy files uploads none on its first full-walk push", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3550-many-" });
  try {
    const mock = createMockOciClient();
    const files: Record<string, string> = {};
    for (let i = 0; i < 50; i++) files[`data/m/legacy${i}/raw`] = `body${i}`;
    seedLegacyRemote3550(mock, files);
    await seedUpgraded3550(cachePath, files);

    mock.puts.length = 0;
    // With no sync-state sidecar, the first push walks every file.
    await new OciCacheSyncService(mock, cachePath).pushChanged();

    assertEquals(mock.puts.filter((p) => p.key in files).length, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#3193: a model-scoped pull never arms commitSeq ---------------
//
// assertDatastoreExportConformance does not cover sync-state arming, so these
// assert on the sidecar directly.

const VPC_3193 = "data/vpc/m1/d1/1/raw";
const CONSUMER_3193 = "data/consumer/m2/d2/1/raw";
const CONSUMER_MODEL_3193 = { modelType: "consumer", modelId: "m2" };

/** A clean sidecar at commitSeq 0, then a peer commits vpc and consumer. */
async function seed3193(
  mock: ReturnType<typeof createMockOciClient>,
  cachePath: string,
  service: OciCacheSyncService,
): Promise<void> {
  seedV2Repo(mock, {}, 0);
  await service.pullChanged();
  assertEquals((await readSidecar3193(cachePath)).commitSeq, 0);
  const ts = new Date().toISOString();
  seedV2Repo(mock, {
    [VPC_3193]: { key: VPC_3193, size: 4, lastModified: ts },
    [CONSUMER_3193]: { key: CONSUMER_3193, size: 4, lastModified: ts },
  }, 2);
  mock.storage.set(VPC_3193, new TextEncoder().encode("vpc\n"));
  mock.storage.set(CONSUMER_3193, new TextEncoder().encode("con\n"));
}

async function readSidecar3193(
  cachePath: string,
): Promise<{ commitSeq?: number; localDirty: boolean }> {
  return JSON.parse(
    await Deno.readTextFile(join(cachePath, ".datastore-sync-state.json")),
  );
}

Deno.test("swamp-club#3193: a no-op push after a model-scoped pull keeps the sidecar commitSeq", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3193-" });
  try {
    const mock = createMockOciClient();
    await seed3193(mock, cachePath, new OciCacheSyncService(mock, cachePath));

    // A fresh process: the lock pull reads only consumer's shard, then the
    // sync push finds nothing to send.
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged({ context: { models: [CONSUMER_MODEL_3193] } });
    await service.commitPush(await service.preparePush());

    const sidecar = await readSidecar3193(cachePath);
    assertEquals(sidecar.localDirty, false);
    assertEquals(sidecar.commitSeq, 0);

    // The next full pull must not take the fast path: vpc arrives.
    await new OciCacheSyncService(mock, cachePath).pullChanged();
    assertEquals(
      await Deno.readTextFile(join(cachePath, VPC_3193)),
      "vpc\n",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3193: a model-scoped pull marks the index partial for a no-op commit", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3193-same-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    await seed3193(mock, cachePath, service);
    await service.pullChanged({ context: { models: [CONSUMER_MODEL_3193] } });

    // A no-op manifest that did not come from the preparePush fast path, so
    // only the partial-index flag set by the scoped pull stops the arm.
    const noop = {
      newEntries: {},
      deletedKeys: [],
      pushed: 0,
      deleted: 0,
      dirtyPartitionKeys: [],
    } as unknown as Parameters<OciCacheSyncService["commitPush"]>[0];
    await service.commitPush(noop);

    assertEquals((await readSidecar3193(cachePath)).commitSeq, 0);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3193: after a later full pull, a no-op push arms commitSeq again", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3193-clear-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    await seed3193(mock, cachePath, service);
    await service.pullChanged({ context: { models: [CONSUMER_MODEL_3193] } });
    await service.pullChanged();
    assertEquals((await readSidecar3193(cachePath)).commitSeq, 2);

    // A peer commits without changing these entries. A bulk-dirty sidecar
    // sends preparePush down the full assembly, which finds nothing to push;
    // the no-op commit must arm the new commitSeq. preparePush resets the
    // partial flag itself, so this guards the end-to-end behaviour of a
    // long-lived process rather than the reset in readWholeIndex alone.
    const meta = JSON.parse(
      new TextDecoder().decode(mock.storage.get("_index/_meta.json")),
    );
    meta.commitSeq = 3;
    mock.storage.set(
      "_index/_meta.json",
      new TextEncoder().encode(JSON.stringify(meta)),
    );
    await service.markDirty();
    const manifest = await service.preparePush();
    assertEquals(
      (manifest as unknown as { pushed: number }).pushed,
      0,
      "nothing local changed",
    );
    await service.commitPush(manifest);

    const sidecar = await readSidecar3193(cachePath);
    assertEquals(sidecar.localDirty, false);
    assertEquals(sidecar.commitSeq, 3);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});
// =========================================================================
// swamp-club#3549: the v2 file sync keeps off a v3 bucket. `_litestream/`
// is never a file to sync, and a format-3 (or garbled) marker at the
// datastore-wide root refuses every remote data operation before it writes
// anything, unnamespaced and namespaced alike.
//
// These are direct assertions: no @swamp-club/swamp-testing conformance
// helper covers a sync service refusing a datastore by its format marker.
// The provider's export contract is unchanged, and
// assertDatastoreExportConformance still runs in the provider's own test.
// =========================================================================

const LTX_3549 =
  "_litestream/000000000007/0/0000000000000001-0000000000000001.ltx";

Deno.test("swamp-club#3549: isInternalCacheFile excludes _litestream/", () => {
  assert(isInternalCacheFile("_litestream"));
  assert(isInternalCacheFile("_litestream/"));
  assert(isInternalCacheFile(LTX_3549));
  assert(!isInternalCacheFile("_litestreamx/a"));
  assert(!isInternalCacheFile("data/_litestream/a"));
});

Deno.test("swamp-club#3549: a pull never downloads or indexes Litestream objects, and a push never uploads them", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-ltx-" });
  try {
    const mock = createMockOciClient();
    // No index: the pull discovers the bucket by listing it whole.
    mock.storage.set("data/a.yaml", new TextEncoder().encode("a: 1\n"));
    mock.storage.set(LTX_3549, new TextEncoder().encode("ltx"));

    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    assertEquals(await exists(join(cachePath, "data/a.yaml")), true);
    assertEquals(await exists(join(cachePath, "_litestream")), false);

    await seedFile(cachePath, "data/b.yaml", "b: 1\n");
    await seedFile(cachePath, "_litestream/000000000008/0/x.ltx", "local");
    await service.markDirty();
    await service.pushChanged();

    const decoder = new TextDecoder();
    for (const put of mock.puts) {
      assert(
        !put.key.startsWith("_litestream/"),
        `a push must never upload ${put.key}`,
      );
      assert(
        !decoder.decode(put.body).includes("_litestream/"),
        `no index may list a Litestream object: ${put.key}`,
      );
    }
    assert(mock.puts.some((p) => p.key === "data/b.yaml"));
    // Litestream's own object is left as it was.
    assertEquals(mock.storage.has(LTX_3549), true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

const MARKER_3549 = "_control/datastore-format";

function v3Marker(extra: Record<string, unknown> = {}): Uint8Array {
  return new TextEncoder().encode(
    JSON.stringify({ format: 3, writtenBy: "20261016.120000.0", ...extra }),
  );
}

/** Local files a sync writes into its cache as bookkeeping. */
const SYNC_BOOKKEEPING_3549 = [
  ".datastore-index.json",
  ".datastore-sync-state.json",
  ".datastore-local-mtimes.json",
];

/** Counts the full listings a sync makes; the mock records none itself. */
function countListings3549(
  mock: ReturnType<typeof createMockOciClient>,
): { count: number } {
  const counter = { count: 0 };
  const listAll = mock.listAllObjects.bind(mock);
  mock.listAllObjects = (subPrefix, signal) => {
    counter.count++;
    return listAll(subPrefix, signal);
  };
  return counter;
}

async function assertNothingSynced3549(
  mock: ReturnType<typeof createMockOciClient>,
  listings: { count: number },
  cachePath: string,
  namespace: string | undefined,
): Promise<void> {
  assertEquals(mock.puts, [], "a refused sync must write nothing remote");
  assertEquals(mock.deletes, [], "a refused sync must delete nothing");
  assertEquals(listings.count, 0, "a refused sync must list nothing");
  assertEquals(mock.bucketCheck.checks, 0, "nor check the bucket");
  assertEquals(
    mock.gets,
    [],
    "a refused sync must read nothing but the marker",
  );
  assertEquals(mock.markerReads, [MARKER_3549]);
  for (const file of SYNC_BOOKKEEPING_3549) {
    for (const rel of namespace ? [file, `${namespace}/${file}`] : [file]) {
      assertEquals(
        await exists(join(cachePath, rel)),
        false,
        `a refused sync must leave no ${rel}`,
      );
    }
  }
}

for (const namespace of [undefined, "team-a"]) {
  const label = namespace ? "namespaced" : "unnamespaced";
  const ns = namespace ? `${namespace}/` : "";

  for (
    const [method, run] of [
      ["pullChanged", (s: OciCacheSyncService) => s.pullChanged({ namespace })],
      ["pushChanged", (s: OciCacheSyncService) => s.pushChanged({ namespace })],
      ["preparePush", (s: OciCacheSyncService) => s.preparePush({ namespace })],
      [
        "commitPush",
        (s: OciCacheSyncService) =>
          s.commitPush(
            {
              newEntries: {},
              deletedKeys: [],
              pushed: 0,
              deleted: 0,
              dirtyPartitionKeys: [],
            } as unknown as Parameters<OciCacheSyncService["commitPush"]>[0],
            { namespace },
          ),
      ],
    ] as const
  ) {
    Deno.test(`swamp-club#3549: ${method} refuses a format-3 marker at the root (${label}), writing nothing`, async () => {
      const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-v3-" });
      try {
        const mock = createMockOciClient();
        seedRemote(mock, { "data/a.yaml": "a: 1\n" }, ns);
        mock.storage.set(MARKER_3549, v3Marker());
        await seedFile(cachePath, `${ns}data/local.yaml`, "local\n");
        mock.puts.length = 0;
        const listings = countListings3549(mock);
        // Building the service makes no request and does not refuse.
        const service = new OciCacheSyncService(mock, cachePath);

        const error = await assertRejects(
          () => run(service),
          DatastoreFormatUnsupportedError,
        );
        assertEquals(error.code, "datastore_format_unsupported");
        assertEquals(
          error.message,
          "This datastore uses format 3 (written by swamp 20261016.120000.0), " +
            "which this swamp release can't open. Upgrade swamp to the " +
            "latest release (`swamp update`). Nothing was synced.",
        );
        await assertNothingSynced3549(mock, listings, cachePath, namespace);
      } finally {
        await Deno.remove(cachePath, { recursive: true });
      }
    });
  }

  Deno.test(`swamp-club#3549: the marker is read at the root, never under the namespace (${label})`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-root-" });
    try {
      const mock = createMockOciClient();
      seedRemote(mock, { "data/a.yaml": "a: 1\n" }, ns);
      if (namespace) {
        // A marker under the namespace is not the datastore's marker.
        mock.storage.set(`${ns}${MARKER_3549}`, v3Marker());
      }
      const service = new OciCacheSyncService(mock, cachePath);
      await service.pullChanged({ namespace });
      assertEquals(await exists(join(cachePath, `${ns}data/a.yaml`)), true);
      assertEquals(mock.markerReads[0], MARKER_3549);
      assertEquals(mock.gets.filter((k) => k.endsWith(MARKER_3549)), []);
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });

  Deno.test(`swamp-club#3549: a minReaderFormat-3 marker refuses (${label})`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-min-" });
    try {
      const mock = createMockOciClient();
      seedRemote(mock, { "data/a.yaml": "a: 1\n" }, ns);
      mock.storage.set(
        MARKER_3549,
        new TextEncoder().encode(
          JSON.stringify({ format: 4, minReaderFormat: 3 }),
        ),
      );
      const error = await assertRejects(
        () =>
          new OciCacheSyncService(mock, cachePath).pullChanged({ namespace }),
        DatastoreFormatUnsupportedError,
      );
      assertEquals(
        error.message,
        "This datastore uses format 4, which this swamp release can't open. " +
          "Upgrade swamp to the latest release (`swamp update`). Nothing was " +
          "synced.",
      );
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });

  Deno.test(`swamp-club#3549: a garbled marker refuses (${label})`, async () => {
    for (const body of ["marker", '{"format":"3"}', '{"format":0}']) {
      const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-bad-" });
      try {
        const mock = createMockOciClient();
        seedRemote(mock, { "data/a.yaml": "a: 1\n" }, ns);
        mock.storage.set(MARKER_3549, new TextEncoder().encode(body));
        mock.puts.length = 0;
        const listings = countListings3549(mock);
        const error = await assertRejects(
          () =>
            new OciCacheSyncService(mock, cachePath).pullChanged({ namespace }),
          DatastoreFormatUnsupportedError,
        );
        assertEquals(error.code, "datastore_format_unsupported");
        await assertNothingSynced3549(mock, listings, cachePath, namespace);
      } finally {
        await Deno.remove(cachePath, { recursive: true });
      }
    }
  });

  Deno.test(`swamp-club#3549: no marker, a format-2 marker and an unreadable marker sync as today (${label})`, async () => {
    const debug = console.debug;
    console.debug = () => {};
    try {
      for (
        const marker of [
          "absent",
          "format-2",
          "403",
          "500",
        ] as const
      ) {
        const cachePath = await Deno.makeTempDir({
          prefix: "ocisync-3549-open-",
        });
        try {
          const mock = createMockOciClient();
          seedRemote(mock, { "data/a.yaml": "a: 1\n" }, ns);
          if (marker === "format-2") {
            mock.storage.set(
              MARKER_3549,
              new TextEncoder().encode(JSON.stringify({ format: 2 })),
            );
          } else if (marker !== "absent") {
            const status = marker === "403" ? 403 : 500;
            mock.storage.set(MARKER_3549, v3Marker());
            const getObject = mock.getObject.bind(mock);
            mock.getObject = (key: string, signal?: AbortSignal) => {
              if (key !== MARKER_3549) return getObject(key, signal);
              mock.markerReads.push(key);
              return Promise.reject(makeOciErr(status));
            };
          }
          const service = new OciCacheSyncService(mock, cachePath);
          await service.pullChanged({ namespace });
          assertEquals(
            await exists(join(cachePath, `${ns}data/a.yaml`)),
            true,
            `the pull must go ahead with the marker ${marker}`,
          );
          await seedFile(cachePath, `${ns}data/b.yaml`, "b\n");
          await service.markDirty({ namespace });
          await service.pushChanged({ namespace });
          assert(mock.puts.some((p) => p.key === `${ns}data/b.yaml`));
        } finally {
          await Deno.remove(cachePath, { recursive: true });
        }
      }
    } finally {
      console.debug = debug;
    }
  });
}

Deno.test("swamp-club#3549: one marker GET per service, across pulls and pushes", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-once-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/a.yaml": "a: 1\n" });
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    await service.pullChanged();
    await seedFile(cachePath, "data/b.yaml", "b\n");
    await service.markDirty();
    await service.pushChanged();
    await service.fetchContent("data/a.yaml");
    assertEquals(mock.markerReads.filter((k) => k === MARKER_3549).length, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: the marker GET starts alongside the credentials preflight", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-par-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/a.yaml": "a: 1\n" });
    let releasePreflight!: () => void;
    mock.preflightCredentials = () =>
      new Promise<void>((resolve) => releasePreflight = resolve);
    const service = new OciCacheSyncService(mock, cachePath);
    const pull = service.pullChanged();
    // Let the pull run up to its awaits; the preflight is still held.
    await new Promise((resolve) => setTimeout(resolve, 0));
    assertEquals(mock.markerReads[0], MARKER_3549);
    assertEquals(mock.gets, []);
    releasePreflight();
    await pull;
    assertEquals(await exists(join(cachePath, "data/a.yaml")), true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: an aborted hydrateFile does not fail a concurrent one or the next call", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-abort-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/a.yaml": "a: 1\n", "data/b.yaml": "b: 1\n" });
    let releaseMarker!: () => void;
    const markerHeld = new Promise<void>((resolve) => releaseMarker = resolve);
    const getObject = mock.getObject.bind(mock);
    mock.getObject = async (key: string, signal?: AbortSignal) => {
      if (key === MARKER_3549) await markerHeld;
      return await getObject(key, signal);
    };
    const service = new OciCacheSyncService(mock, cachePath);

    const controller = new AbortController();
    const aborted = service.hydrateFile("data/a.yaml", {
      signal: controller.signal,
    });
    const waiting = service.hydrateFile("data/b.yaml");
    controller.abort(new Error("caller gave up"));
    await assertRejects(() => aborted, Error, "caller gave up");

    releaseMarker();
    assertEquals(await waiting, true);
    assertEquals(await service.hydrateFile("data/a.yaml"), true);
    assertEquals(mock.markerReads.filter((k) => k === MARKER_3549).length, 1);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: the control-plane store still reads the marker on a v3 bucket", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-cp-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(MARKER_3549, v3Marker());
    const service = new OciCacheSyncService(mock, cachePath);
    const bytes = await service.controlPlaneStore().get("datastore-format");
    assertEquals(bytes, v3Marker());
    await service.markDirty();
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

/** Fails the first `failures` reads of the marker with a 403. */
function failMarkerReads3549(
  mock: ReturnType<typeof createMockOciClient>,
  failures: number,
): { reads: number } {
  const counter = { reads: 0 };
  const getObject = mock.getObject.bind(mock);
  mock.getObject = (key: string, signal?: AbortSignal) => {
    if (key === MARKER_3549 && ++counter.reads <= failures) {
      // A cold process: the read fails, as one past its deadline would.
      return Promise.reject(makeOciErr(403));
    }
    return getObject(key, signal);
  };
  return counter;
}

Deno.test("swamp-club#3549: a failed marker read does not turn the check off for later operations", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-retry-" });
  const debug = console.debug;
  console.debug = () => {};
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/a.yaml": "a: 1\n" });
    mock.storage.set(MARKER_3549, v3Marker());
    const marker = failMarkerReads3549(mock, 1);
    const service = new OciCacheSyncService(mock, cachePath);
    // The first operation fails open, as core's guard does.
    assertEquals(
      new TextDecoder().decode((await service.fetchContent("data/a.yaml"))!),
      "a: 1\n",
    );
    // The next one reads the marker again and refuses.
    mock.puts.length = 0;
    await assertRejects(
      () => service.pushChanged(),
      DatastoreFormatUnsupportedError,
    );
    await assertRejects(
      () => service.pullChanged(),
      DatastoreFormatUnsupportedError,
    );
    assertEquals(marker.reads, 2);
    assertEquals(mock.puts, []);
  } finally {
    console.debug = debug;
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: a pull whose marker read fails goes ahead in full, reading the marker once; the next operation refuses", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-onceop-" });
  const debug = console.debug;
  console.debug = () => {};
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/a.yaml": "a: 1\n" });
    mock.storage.set(MARKER_3549, v3Marker());
    const marker = failMarkerReads3549(mock, 1);
    const service = new OciCacheSyncService(mock, cachePath);
    // Its inner steps (pullIndex, pullFile) reuse the failed-open outcome:
    // one deadline at most, and no refusal partway through.
    await service.pullChanged();
    assertEquals(await exists(join(cachePath, "data/a.yaml")), true);
    assertEquals(marker.reads, 1);
    await assertRejects(
      () => service.pullChanged(),
      DatastoreFormatUnsupportedError,
    );
    assertEquals(marker.reads, 2);
  } finally {
    console.debug = debug;
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: a push whose marker read fails completes, and so does its commit phase", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-onceop-" });
  const debug = console.debug;
  console.debug = () => {};
  try {
    const mock = createMockOciClient();
    mock.storage.set(MARKER_3549, v3Marker());
    const marker = failMarkerReads3549(mock, 1);
    await seedFile(cachePath, "data/b.yaml", "b\n");
    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty();
    // pushFile and commitPush run inside preparePush's operation.
    const manifest = await service.preparePush();
    await service.commitPush(manifest);
    assert(mock.puts.some((p) => p.key === "data/b.yaml"));
    assertEquals(marker.reads, 1);
    // The next operation core starts reads the marker again and refuses.
    await assertRejects(
      () => service.pushChanged(),
      DatastoreFormatUnsupportedError,
    );
    assertEquals(marker.reads, 2);
  } finally {
    console.debug = debug;
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3549: a push let in after a failed read commits even when another operation refuses in between", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3549-overlap-" });
  const debug = console.debug;
  console.debug = () => {};
  try {
    const mock = createMockOciClient();
    mock.storage.set(MARKER_3549, v3Marker());
    const marker = failMarkerReads3549(mock, 1);
    await seedFile(cachePath, "data/b.yaml", "b\n");
    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty();
    const manifest = await service.preparePush();
    assert(mock.puts.some((p) => p.key === "data/b.yaml"));
    // Another operation starts between the two phases, re-reads the marker
    // and is refused.
    await assertRejects(
      () => service.fetchContent("data/b.yaml"),
      DatastoreFormatUnsupportedError,
    );
    assertEquals(marker.reads, 2);
    // The push it interrupted still commits its index, so the uploaded file
    // is not left unindexed.
    await service.commitPush(manifest);
    assert(
      mock.puts.some((p) =>
        p.key.startsWith("_index/") || p.key === ".datastore-index.json"
      ),
      "commitPush must write the index",
    );
  } finally {
    console.debug = debug;
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club #3860: a push clears only the marks it handled --------------
//
// The parallel steps of one run share one sync service, so a sibling's push
// can finish while this step's marks are newer than its walk. A push takes a
// snapshot of the marks before it reads anything and clears only snapshot
// entries nobody re-marked since. A file that vanishes mid-walk is skipped
// with its mark kept: never a failed push, never a delete of its siblings.

const DIR_3860 = "data/@t/m/id1";
const A_3860 = `${DIR_3860}/a/1/raw`;
const B_3860 = `${DIR_3860}/b/1/raw`;
const TEMP_3860 = ".0b0c6f5e-8a1d-4c39-9f0e-2d7b5c4a1e3f.tmp";

async function withCache3860(
  fn: (
    cachePath: string,
    mock: ReturnType<typeof createMockOciClient>,
  ) => Promise<void>,
): Promise<void> {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3860-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {}, 1);
    await fn(cachePath, mock);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
}

function text3860(bytes: Uint8Array | undefined): string | undefined {
  return bytes ? new TextDecoder().decode(bytes) : undefined;
}

/** Runs `hook` once, before the first upload of `key`. */
function beforePut3860(
  mock: ReturnType<typeof createMockOciClient>,
  key: string,
  hook: () => Promise<void>,
): void {
  const put = mock.putObject.bind(mock);
  let fired = false;
  mock.putObject = async (k, body, signal) => {
    if (k === key && !fired) {
      fired = true;
      await hook();
    }
    return await put(k, body, signal);
  };
}

Deno.test("isInternalCacheFile: excludes atomic-write temp files at any depth (swamp-club #3860)", () => {
  assert(isInternalCacheFile(TEMP_3860));
  assert(isInternalCacheFile(`${DIR_3860}/${TEMP_3860}`));
  assert(isInternalCacheFile(`ns/${DIR_3860}/a/${TEMP_3860}`));
  // Only the exact `.<lowercase uuid>.tmp` basename.
  assert(!isInternalCacheFile(`${DIR_3860}/report.tmp`));
  assert(!isInternalCacheFile(`${DIR_3860}/.notauuid.tmp`));
  assert(!isInternalCacheFile(`${DIR_3860}/${TEMP_3860.slice(1)}`));
  assert(!isInternalCacheFile(`${DIR_3860}/${TEMP_3860.toUpperCase()}`));
  assert(!isInternalCacheFile(`${DIR_3860}/x${TEMP_3860}`));
  assert(!isInternalCacheFile(`${DIR_3860}/${TEMP_3860}.yaml`));
});

Deno.test("swamp-club#3860: a mark made after preparePush survives commitPush", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty({ relPath: A_3860 });
    const manifest = await service.preparePush();

    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty({ relPath: B_3860 });
    await service.commitPush(manifest);

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.dirtyPaths, [B_3860]);
    assertEquals(sidecar.localDirty, true);
    assertEquals(text3860(mock.storage.get(B_3860)), undefined);

    await service.pushChanged();
    assertEquals(text3860(mock.storage.get(B_3860)), "b1");
    const after = await requireSidecar(cachePath);
    assertEquals(after.dirtyPaths, []);
    assertEquals(after.localDirty, false);
  });
});

Deno.test("swamp-club#3860: a re-mark of a path the push handled survives commitPush", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty({ relPath: A_3860 });
    const manifest = await service.preparePush();
    assertEquals(text3860(mock.storage.get(A_3860)), "a1");

    await seedFile(cachePath, A_3860, "a2-longer");
    await service.markDirty({ relPath: A_3860 });
    await service.commitPush(manifest);

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.dirtyPaths, [A_3860]);
    assertEquals(sidecar.localDirty, true);

    await service.pushChanged();
    assertEquals(text3860(mock.storage.get(A_3860)), "a2-longer");
    assertEquals((await requireSidecar(cachePath)).localDirty, false);
  });
});

Deno.test("swamp-club#3860: a bulk mark made while a push runs survives its commit", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty({ relPath: A_3860 });
    const manifest = await service.preparePush();
    await service.markDirty();
    await service.commitPush(manifest);

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, true);
    assertEquals(sidecar.localDirty, true);
  });
});

Deno.test("swamp-club#3860: a path mark made while a bulk push runs keeps the bulk flag", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty();
    const manifest = await service.preparePush();

    // Not listed while the bulk flag stands, so only the flag carries it.
    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty({ relPath: B_3860 });
    await service.commitPush(manifest);

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, true);
    assertEquals(sidecar.localDirty, true);
    await service.pushChanged();
    assertEquals(text3860(mock.storage.get(B_3860)), "b1");
    const after = await requireSidecar(cachePath);
    assertEquals(after.bulkInvalidated, false);
    assertEquals(after.localDirty, false);
  });
});

Deno.test("swamp-club#3860: a mark made while pushChanged uploads survives it", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty({ relPath: A_3860 });
    beforePut3860(mock, A_3860, async () => {
      // A re-mark of the path being uploaded, and a new one.
      await service.markDirty({ relPath: A_3860 });
      await seedFile(cachePath, B_3860, "b1");
      await service.markDirty({ relPath: B_3860 });
    });
    await service.pushChanged();

    const sidecar = await requireSidecar(cachePath);
    assertEquals(
      [...(sidecar.dirtyPaths as string[] | undefined ?? [])].sort(),
      [A_3860, B_3860],
    );
    assertEquals(sidecar.bulkInvalidated, false);
    assertEquals(sidecar.localDirty, true);
  });
});

Deno.test("swamp-club#3860: pushChanged's own uploads do not bulk-mark the cache", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await service.markDirty({ relPath: A_3860 });
    let bulkDuringUpload: boolean | undefined;
    beforePut3860(mock, A_3860, () => {
      bulkDuringUpload =
        (service as unknown as { bulkInvalidated: boolean }).bulkInvalidated;
      return Promise.resolve();
    });
    await service.pushChanged();
    assertEquals(bulkDuringUpload, false);
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, false);
    assertEquals(sidecar.localDirty, false);
  });
});

Deno.test("swamp-club#3860: a failed push keeps its marks and does not turn them into a bulk mark", async () => {
  for (const phase of ["pushChanged", "preparePush"] as const) {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      await service.markDirty({ relPath: A_3860 });
      const put = mock.putObject.bind(mock);
      mock.putObject = (key, body, signal) =>
        key === A_3860
          ? Promise.reject(makeOciErr(403))
          : put(key, body, signal);
      await assertRejects(() =>
        phase === "pushChanged" ? service.pushChanged() : service.preparePush()
      );
      mock.putObject = put;

      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.dirtyPaths, [A_3860], phase);
      assertEquals(sidecar.bulkInvalidated, false, phase);
      assertEquals(sidecar.localDirty, true, phase);

      await service.pushChanged();
      assertEquals(text3860(mock.storage.get(A_3860)), "a1", phase);
    });
  }
});

Deno.test("swamp-club#3860: a failed whole-cache push with no marks leaves the cache bulk-dirty", async () => {
  await withCache3860(async (cachePath, mock) => {
    await seedFile(cachePath, A_3860, "a1");
    const service = new OciCacheSyncService(mock, cachePath);
    const put = mock.putObject.bind(mock);
    mock.putObject = (key, body, signal) =>
      key === A_3860 ? Promise.reject(makeOciErr(403)) : put(key, body, signal);
    await assertRejects(() => service.pushChanged());
    mock.putObject = put;

    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, true);
    assertEquals(sidecar.localDirty, true);
  });
});

Deno.test({
  name:
    "swamp-club#3860: a dangling symlink inside a marked directory is skipped, its siblings are pushed and kept, and the mark clears",
  // Windows needs a privilege to create a symlink.
  ignore: Deno.build.os === "windows",
  fn: async () => {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      await seedFile(cachePath, B_3860, "b1");
      await service.markDirty({ relPath: DIR_3860 });
      await service.pushChanged();
      assertEquals(text3860(mock.storage.get(B_3860)), "b1");

      await seedFile(cachePath, B_3860, "b2-longer");
      await Deno.symlink(
        join(cachePath, "nowhere"),
        join(cachePath, DIR_3860, "ghost"),
        { type: "file" },
      );
      await service.markDirty({ relPath: DIR_3860 });
      mock.deletes.length = 0;
      await service.pushChanged();

      assertEquals(mock.deletes, [], "no sibling may be deleted");
      assertEquals(text3860(mock.storage.get(A_3860)), "a1");
      assertEquals(text3860(mock.storage.get(B_3860)), "b2-longer");
      assert(
        !mock.puts.some((p) => p.key.endsWith("/ghost")),
        "a dangling symlink is never uploaded",
      );
      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.dirtyPaths, [], "the mark clears");
      assertEquals(sidecar.localDirty, false);

      const puts = mock.puts.length;
      assertEquals(await service.pushChanged(), 0, "the next push is a no-op");
      assertEquals(mock.puts.length, puts);
      assertEquals(mock.deletes, []);
    });
  },
});

Deno.test({
  name:
    "swamp-club#3860: a dangling symlink in a whole-cache walk is skipped and the bulk mark clears",
  ignore: Deno.build.os === "windows",
  fn: async () => {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      await Deno.symlink(
        join(cachePath, "nowhere"),
        join(cachePath, DIR_3860, "ghost"),
        { type: "file" },
      );
      await service.markDirty();
      await service.pushChanged();

      assertEquals(text3860(mock.storage.get(A_3860)), "a1");
      assert(!mock.puts.some((p) => p.key.endsWith("/ghost")));
      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.bulkInvalidated, false);
      assertEquals(sidecar.localDirty, false);
    });
  },
});

/**
 * Removes `rel` from the cache the first time the push walk checks it,
 * after the directory listing named it and before its stat: a file that
 * really vanishes mid-walk.
 */
function vanishAtWalk3860(
  service: OciCacheSyncService,
  cachePath: string,
  rel: string,
): void {
  const internals = service as unknown as {
    fileChanged: (absPath: string, rel: string) => Promise<boolean>;
  };
  const original = internals.fileChanged.bind(service);
  let fired = false;
  internals.fileChanged = async (absPath, fileRel) => {
    if (!fired && fileRel === rel) {
      fired = true;
      await Deno.remove(join(cachePath, rel));
    }
    return await original(absPath, fileRel);
  };
}

Deno.test("swamp-club#3860: a file that vanishes during the walk of a marked directory neither fails the push nor deletes its siblings, and keeps the mark", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty({ relPath: DIR_3860 });
    await service.pushChanged();

    await seedFile(cachePath, A_3860, "a2-longer");
    await seedFile(cachePath, B_3860, "b2-longer");
    await service.markDirty({ relPath: DIR_3860 });
    vanishAtWalk3860(service, cachePath, B_3860);
    mock.deletes.length = 0;
    await service.pushChanged();

    assertEquals(mock.deletes, [], "no sibling may be deleted");
    assertEquals(text3860(mock.storage.get(A_3860)), "a2-longer");
    assertEquals(text3860(mock.storage.get(B_3860)), "b1");
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.dirtyPaths, [DIR_3860], "the mark stays");
    assertEquals(sidecar.localDirty, true);

    // The next push sees the file gone and reconciles it.
    await service.pushChanged();
    assertEquals(mock.deletes, [B_3860]);
    const after = await requireSidecar(cachePath);
    assertEquals(after.dirtyPaths, []);
    assertEquals(after.localDirty, false);
  });
});

Deno.test("swamp-club#3860: a file that vanishes during a whole-cache walk keeps the bulk mark", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty();
    vanishAtWalk3860(service, cachePath, B_3860);
    await service.pushChanged();

    assertEquals(text3860(mock.storage.get(A_3860)), "a1");
    assertEquals(mock.storage.has(B_3860), false);
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, true);
    assertEquals(sidecar.localDirty, true);
  });
});

Deno.test("swamp-club#3860: a file removed between the walk and its upload is skipped and keeps its mark", async () => {
  for (const phase of ["pushChanged", "preparePush"] as const) {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath, {
        pushConcurrency: 1,
      });
      await seedFile(cachePath, A_3860, "a1");
      await seedFile(cachePath, B_3860, "b1");
      await service.markDirty({ relPath: DIR_3860 });
      // Whichever file uploads first removes the other.
      const put = mock.putObject.bind(mock);
      let removed: string | undefined;
      mock.putObject = async (key, body, signal) => {
        if (!removed && (key === A_3860 || key === B_3860)) {
          removed = key === A_3860 ? B_3860 : A_3860;
          await Deno.remove(join(cachePath, removed));
        }
        return await put(key, body, signal);
      };
      if (phase === "pushChanged") {
        await service.pushChanged();
      } else {
        await service.commitPush(await service.preparePush());
      }
      mock.putObject = put;

      assertExists(removed);
      assertEquals(mock.storage.has(removed), false, phase);
      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.dirtyPaths, [DIR_3860], phase);
      assertEquals(sidecar.localDirty, true, phase);
    });
  }
});

Deno.test("swamp-club#3860: an atomic-write temp file is never uploaded", async () => {
  for (const scoped of [true, false]) {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      await seedFile(cachePath, `${DIR_3860}/a/${TEMP_3860}`, "half");
      if (scoped) await service.markDirty({ relPath: DIR_3860 });
      else await service.markDirty();
      await service.pushChanged();

      assertEquals(text3860(mock.storage.get(A_3860)), "a1");
      assert(
        !mock.puts.some((p) => p.key.endsWith(TEMP_3860)),
        `temp file uploaded (scoped=${scoped})`,
      );
      assertEquals((await requireSidecar(cachePath)).localDirty, false);
    });
  }
});

Deno.test({
  name:
    "swamp-club#3860: a whole-cache walk that cannot read a directory fails the push instead of truncating",
  // chmod has no effect on Windows.
  ignore: Deno.build.os === "windows",
  fn: async () => {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      await seedFile(cachePath, "data/@t/locked/x", "x");
      const locked = join(cachePath, "data/@t/locked");
      await service.markDirty();
      await Deno.chmod(locked, 0o000);
      try {
        await assertRejects(() => service.pushChanged());
      } finally {
        await Deno.chmod(locked, 0o755);
      }
      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.bulkInvalidated, true);
      assertEquals(sidecar.localDirty, true);
    });
  },
});

Deno.test("swamp-club#3860: a whole-cache push of a cache directory that does not exist is a no-op", async () => {
  const parent = await Deno.makeTempDir({ prefix: "ocisync-3860-missing-" });
  try {
    const mock = createMockOciClient();
    seedV2Repo(mock, {}, 1);
    const service = new OciCacheSyncService(mock, join(parent, "absent"));
    assertEquals(await service.pushChanged(), 0);
  } finally {
    await Deno.remove(parent, { recursive: true });
  }
});

Deno.test("swamp-club#3860: a mark made while a monolithic-index pull records its etag survives the pull", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3860-pull-" });
  try {
    const mock = createMockOciClient();
    // Written through putObject so the index has a etag to record.
    await mock.putObject(".datastore-index.json", encodeIndex({}));
    const service = new OciCacheSyncService(mock, cachePath);
    // The window between the pull's verdict and its sidecar write.
    const internals = service as unknown as {
      localIndexMtimeMs: () => Promise<number | null>;
    };
    const original = internals.localIndexMtimeMs.bind(service);
    internals.localIndexMtimeMs = async () => {
      await seedFile(cachePath, A_3860, "a1");
      await service.markDirty({ relPath: A_3860 });
      return await original();
    };
    await service.pullChanged();

    const sidecar = await requireSidecar(cachePath);
    assert(sidecar.remoteIndexEtag, "the pull records its index");
    assertEquals(sidecar.dirtyPaths, [A_3860]);
    assertEquals(sidecar.localDirty, true);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3860: a push that migrates root data first leaves its marks dirty", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-3860-migr-" });
  try {
    const mock = createMockOciClient();
    const entry = {
      key: "data/@my-model/payload.yaml",
      size: 7,
      lastModified: new Date().toISOString(),
    };
    mock.storage.set(
      "my-ns/.datastore-index.json",
      encodeIndex({ [entry.key]: entry }),
    );
    mock.storage.set(entry.key, new TextEncoder().encode("my data"));
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({ [entry.key]: entry }),
    );
    const rel = "my-ns/data/@my-model/fresh.yaml";
    await seedFile(cachePath, rel, "fresh");
    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: rel });

    const migrated = await service.pushChanged({ namespace: "my-ns" });
    assert((migrated ?? 0) > 0, "the push must migrate the root data");
    assertEquals(mock.storage.has("my-ns/data/@my-model/fresh.yaml"), false);
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.localDirty, true);
    assertEquals(sidecar.dirtyPaths, [rel]);

    await service.pushChanged({ namespace: "my-ns" });
    assertEquals(
      text3860(mock.storage.get("my-ns/data/@my-model/fresh.yaml")),
      "fresh",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#3860: the sidecar still lists dirty paths as strings, once each", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: A_3860 });
    await service.markDirty({ relPath: A_3860 });
    await service.markDirty({ relPath: B_3860 });
    const raw = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-sync-state.json")),
    );
    assertEquals(raw.version, 2);
    assertEquals(raw.dirtyPaths, [A_3860, B_3860]);

    // A fresh process (or the released version) reads the same file, and
    // a push clears the loaded marks.
    const fresh = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await seedFile(cachePath, B_3860, "b1");
    await fresh.pushChanged();
    const after = await requireSidecar(cachePath);
    assertEquals(after.dirtyPaths, []);
    assertEquals(after.localDirty, false);
    assertEquals(text3860(mock.storage.get(B_3860)), "b1");
  });
});

// -- swamp-club #3860: the persisted sidecar keeps every live mark ----------

/** Runs `hook` once, when a commit site checks the cache is complete. */
function beforeCompletenessCheck3860(
  service: OciCacheSyncService,
  hook: () => Promise<void>,
): void {
  const internals = service as unknown as {
    localHasAllRemoteEntries: () => Promise<boolean>;
  };
  const original = internals.localHasAllRemoteEntries.bind(service);
  let fired = false;
  internals.localHasAllRemoteEntries = async () => {
    if (!fired) {
      fired = true;
      await hook();
    }
    return await original();
  };
}

Deno.test("swamp-club#3860: a mark made while a commit checks the cache is complete survives in the persisted sidecar", async () => {
  for (const phase of ["pushChanged", "commitPush"] as const) {
    await withCache3860(async (cachePath, mock) => {
      const service = new OciCacheSyncService(mock, cachePath);
      await seedFile(cachePath, A_3860, "a1");
      // A bulk mark walks the whole cache, so the commit checks it is
      // complete before it decides whether to arm commitSeq.
      await service.markDirty();
      beforeCompletenessCheck3860(service, async () => {
        await seedFile(cachePath, B_3860, "b1");
        await service.markDirty({ relPath: B_3860 });
      });
      if (phase === "pushChanged") {
        await service.pushChanged();
      } else {
        await service.commitPush(await service.preparePush());
      }
      assertEquals(text3860(mock.storage.get(A_3860)), "a1", phase);

      // The new mark arrived under the push's bulk mark, which therefore
      // stays set and carries it.
      const sidecar = await requireSidecar(cachePath);
      assertEquals(sidecar.bulkInvalidated, true, phase);
      assertEquals(sidecar.localDirty, true, phase);

      // A fresh process reads only the persisted sidecar.
      await new OciCacheSyncService(mock, cachePath).pushChanged();
      assertEquals(text3860(mock.storage.get(B_3860)), "b1", phase);
    });
  }
});

Deno.test("swamp-club#3860: overlapping sidecar writes land in order, with the newest marks", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await service.markDirty({ relPath: A_3860 });
    const internals = service as unknown as {
      syncStateWrites: Promise<void>;
      syncState: unknown;
      writeSyncState: (state: unknown) => Promise<void>;
      buildV2State: (o?: { localDirty?: boolean }) => unknown;
    };
    // Hold the write queue, so both writes below are pending together.
    let release!: () => void;
    internals.syncStateWrites = new Promise<void>((r) => release = r);
    // A clean view built before the mark below, as a push's commit is.
    const stale = internals.writeSyncState(
      internals.buildV2State({ localDirty: false }),
    );
    const mark = service.markDirty({ relPath: B_3860 });
    release();
    await Promise.all([stale, mark]);

    const raw = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-sync-state.json")),
    );
    assertEquals(raw.dirtyPaths, [A_3860, B_3860]);
    assertEquals(raw.localDirty, true);
    assertEquals(JSON.parse(JSON.stringify(internals.syncState)), raw);
  });
});

Deno.test("swamp-club#3860: a push never uploads a path outside the cache", async () => {
  await withCache3860(async (cachePath, mock) => {
    const outside = await Deno.makeTempFile({ prefix: "sync-3860-out-" });
    try {
      const service = new OciCacheSyncService(mock, cachePath);
      const internals = service as unknown as {
        uploadWalkedFile: (rel: string, localPath: string) => Promise<unknown>;
      };
      await assertRejects(
        () => internals.uploadWalkedFile("data/x", outside),
        Error,
        "Path traversal detected",
      );
      assertEquals(mock.puts.length, 0);
    } finally {
      await Deno.remove(outside);
    }
  });
});

Deno.test("swamp-club#3860: a sidecar dirty path that escapes the cache is dropped on load", async () => {
  await withCache3860(async (cachePath, mock) => {
    await Deno.writeTextFile(
      join(cachePath, ".datastore-sync-state.json"),
      JSON.stringify({
        version: 2,
        remoteIndexETag: "",
        remoteIndexEtag: "",
        lastVerifiedAt: new Date().toISOString(),
        localDirty: true,
        dirtyPaths: ["../outside", A_3860, "data/../../escape", 7],
        bulkInvalidated: false,
        lazyPullActive: false,
      }),
    );
    const service = new OciCacheSyncService(mock, cachePath);
    const internals = service as unknown as {
      loadSyncState: () => Promise<unknown>;
      dirtyPaths: Map<string, number>;
    };
    await internals.loadSyncState();
    assertEquals([...internals.dirtyPaths.keys()], [A_3860]);
  });
});

// -- swamp-club #3860: a directory removed mid-walk is skipped --------------

const DIR_A_3860 = `${DIR_3860}/a`;
const DIR_B_3860 = `${DIR_3860}/b`;

/**
 * The first time the push walk checks a file under one of `dirs`, removes
 * the other one, which the walk has listed but not yet read: a directory a
 * peer step's GC prunes while this push walks. Returns the removed one.
 */
function vanishDirAtWalk3860(
  service: OciCacheSyncService,
  cachePath: string,
  dirs: [string, string],
): { removed?: string } {
  const internals = service as unknown as {
    fileChanged: (absPath: string, rel: string) => Promise<boolean>;
  };
  const original = internals.fileChanged.bind(service);
  const state: { removed?: string } = {};
  internals.fileChanged = async (absPath, fileRel) => {
    if (state.removed === undefined) {
      const other = fileRel.startsWith(`${dirs[0]}/`) ? dirs[1] : dirs[0];
      state.removed = other;
      await Deno.remove(join(cachePath, other), { recursive: true });
    }
    return await original(absPath, fileRel);
  };
  return state;
}

Deno.test("swamp-club#3860: a directory removed during a whole-cache walk is skipped, and the cache stays bulk-dirty", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty();
    await service.pushChanged();

    await seedFile(cachePath, A_3860, "a2-longer");
    await seedFile(cachePath, B_3860, "b2-longer");
    await service.markDirty();
    const vanished = vanishDirAtWalk3860(service, cachePath, [
      DIR_A_3860,
      DIR_B_3860,
    ]);
    mock.deletes.length = 0;
    await service.pushChanged();

    assertExists(vanished.removed);
    const kept = vanished.removed === DIR_A_3860 ? B_3860 : A_3860;
    const gone = vanished.removed === DIR_A_3860 ? A_3860 : B_3860;
    assertEquals(
      text3860(mock.storage.get(kept)),
      kept === A_3860 ? "a2-longer" : "b2-longer",
    );
    assertEquals(mock.deletes, [], "nothing is deleted remotely");
    assertEquals(
      text3860(mock.storage.get(gone)),
      gone === A_3860 ? "a1" : "b1",
    );
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.bulkInvalidated, true);
    assertEquals(sidecar.localDirty, true);

    // The next push still walks: a change written without a mark is sent.
    await Deno.writeTextFile(join(cachePath, kept), "third-version");
    await service.pushChanged();
    assertEquals(text3860(mock.storage.get(kept)), "third-version");
  });
});

Deno.test("swamp-club#3860: a directory removed during the walk of a marked directory keeps the mark and deletes nothing", async () => {
  await withCache3860(async (cachePath, mock) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await seedFile(cachePath, A_3860, "a1");
    await seedFile(cachePath, B_3860, "b1");
    await service.markDirty({ relPath: DIR_3860 });
    await service.pushChanged();

    await seedFile(cachePath, A_3860, "a2-longer");
    await seedFile(cachePath, B_3860, "b2-longer");
    await service.markDirty({ relPath: DIR_3860 });
    const vanished = vanishDirAtWalk3860(service, cachePath, [
      DIR_A_3860,
      DIR_B_3860,
    ]);
    mock.deletes.length = 0;
    await service.pushChanged();

    assertExists(vanished.removed);
    const kept = vanished.removed === DIR_A_3860 ? B_3860 : A_3860;
    assertEquals(
      text3860(mock.storage.get(kept)),
      kept === A_3860 ? "a2-longer" : "b2-longer",
    );
    assertEquals(
      mock.deletes,
      [],
      "nothing under the marked directory is deleted",
    );
    const sidecar = await requireSidecar(cachePath);
    assertEquals(sidecar.dirtyPaths, [DIR_3860], "the mark stays");
    assertEquals(sidecar.localDirty, true);
  });
});

// ==========================================================================
// swamp-club#4192: migrate-index merges shards into a monolith with no v2 meta.
// The request-level cases need a mock; the rest are in oci_repair_unpushed_test.ts.
// assertDatastoreExportConformance does not cover migrate-index, so these are
// direct assertions.
// ==========================================================================

Deno.test("swamp-club#4192: a failed bucket listing stops the migration and writes nothing", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-list-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/t1/m1/d1/1/raw": "aaa" });
    const shard = new TextEncoder().encode('{"version":1,"entries":{}}');
    mock.storage.set("_index/data--t1--m1.json", shard);
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      if (subPrefix === "_index/") return inner(subPrefix);
      return Promise.reject(
        new OciOperationError("Forbidden", {
          name: "OciOperationError",
          httpStatusCode: 403,
          code: "forbidden",
          bodyPreview: undefined,
          requestId: undefined,
        }),
      );
    };

    const service = new OciCacheSyncService(mock, cachePath);
    await assertRejects(
      () => service.migrateMonolithToShards(),
      Error,
      "Forbidden",
    );
    assertEquals(mock.storage.get("_index/data--t1--m1.json"), shard);
    assertEquals(mock.storage.has("_index/_meta.json"), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a monolith with no shards migrates with no bucket listing", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-noshard-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/t1/m1/d1/1/raw": "aaa" });
    const seen: (string | undefined)[] = [];
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      seen.push(subPrefix);
      return inner(subPrefix);
    };

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards();

    assertEquals(seen, ["_index/"]);
    assertEquals(decodeMeta(mock.storage.get("_index/_meta.json")!).version, 2);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a merge lists only the prefixes its entries use, never the whole bucket", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-prefix-" });
  try {
    const mock = createMockOciClient();
    const rel = "data/t1/m1/d1/1/raw";
    seedRemote(mock, { [rel]: "aaa" }, "ns/");
    mock.storage.set(
      "ns/_index/data--t1--m1.json",
      new TextEncoder().encode('{"version":1,"entries":{}}'),
    );
    mock.storage.set("sibling/data/t2/m2/d2/1/raw", new Uint8Array(1));
    const seen: (string | undefined)[] = [];
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      seen.push(subPrefix);
      return inner(subPrefix);
    };

    const service = new OciCacheSyncService(mock, cachePath);
    await service.migrateMonolithToShards({ namespace: "ns" });

    assertEquals(seen.sort(), ["data/", "ns/", "ns/_index/"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a credential scoped to its namespace still migrates, dropping nothing", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-scoped-" });
  try {
    const mock = createMockOciClient();
    const encode = (text: string) => new TextEncoder().encode(text);
    const kept = "data/t1/m1/d1/1/raw";
    const unconfirmed = "data/t1/m1/d1/2/raw";
    const shardOnly = "data/t1/m1/d1/3/raw";
    seedRemote(mock, { [kept]: "aaa", [unconfirmed]: "bbb" }, "ns/");
    mock.storage.delete(`ns/${unconfirmed}`);
    mock.storage.set(`ns/${shardOnly}`, encode("ccc"));
    mock.storage.set(
      "ns/_index/data--t1--m1--d1.json",
      encode(JSON.stringify({
        version: 1,
        entries: {
          [shardOnly]: {
            key: shardOnly,
            size: 3,
            lastModified: "2026-01-01T00:00:00Z",
          },
        },
      })),
    );
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      if (subPrefix?.startsWith("ns/")) return inner(subPrefix);
      return Promise.reject(
        new OciOperationError("Forbidden", {
          name: "OciOperationError",
          httpStatusCode: 403,
          code: "forbidden",
          bodyPreview: undefined,
          requestId: undefined,
        }),
      );
    };

    const service = new OciCacheSyncService(mock, cachePath);
    const rebuilt = await service.migrateMonolithToShards({ namespace: "ns" });

    const entries: Record<string, unknown> = {};
    for (const key of rebuilt.partitions) {
      const body = mock.storage.get(`ns/_index/${key}.json`)!;
      Object.assign(
        entries,
        JSON.parse(new TextDecoder().decode(body)).entries,
      );
    }
    assertEquals(Object.keys(entries).sort(), [kept, unconfirmed, shardOnly]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a denied shard read stops the migration and does not advise removing it", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-denied-" });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/t1/m1/d1/1/raw": "aaa" });
    const shardKey = "_index/data--t1--m1.json";
    const shard = new TextEncoder().encode('{"version":1,"entries":{}}');
    mock.storage.set(shardKey, shard);
    const inner = mock.getObject.bind(mock);
    (mock as unknown as Record<string, unknown>).getObject = (
      key: string,
      signal?: AbortSignal,
    ) =>
      key === shardKey
        ? Promise.reject(
          new OciOperationError("Forbidden", {
            name: "OciOperationError",
            httpStatusCode: 403,
            code: "forbidden",
            bodyPreview: undefined,
            requestId: undefined,
          }),
        )
        : inner(key, signal);

    const service = new OciCacheSyncService(mock, cachePath);
    const err = await assertRejects(
      () => service.migrateMonolithToShards(),
      Error,
      "data--t1--m1",
    );
    assertEquals(err.message.includes("remove"), false);
    assertEquals(mock.storage.get(shardKey), shard);
    assertEquals(mock.storage.has("_index/_meta.json"), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a root listing failure other than a denial stops the migration", async () => {
  const cachePath = await Deno.makeTempDir({
    prefix: "ocisync-4192-rootfail-",
  });
  try {
    const mock = createMockOciClient();
    seedRemote(mock, { "data/t1/m1/d1/1/raw": "aaa" }, "ns/");
    const shardKey = "ns/_index/data--t1--m1.json";
    const shard = new TextEncoder().encode('{"version":1,"entries":{}}');
    mock.storage.set(shardKey, shard);
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      if (subPrefix?.startsWith("ns/")) return inner(subPrefix);
      return Promise.reject(
        new OciOperationError("Bad Request", {
          name: "OciOperationError",
          httpStatusCode: 400,
          code: "badRequest",
          bodyPreview: undefined,
          requestId: undefined,
        }),
      );
    };

    const service = new OciCacheSyncService(mock, cachePath);
    await assertRejects(
      () => service.migrateMonolithToShards({ namespace: "ns" }),
      Error,
      "Bad Request",
    );
    assertEquals(mock.storage.get(shardKey), shard);
    assertEquals(mock.storage.has("ns/_index/_meta.json"), false);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#4192: a very large root listing does not stop the migration", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4192-large-" });
  try {
    const mock = createMockOciClient();
    const rel = "data/t1/m1/d1/1/raw";
    seedRemote(mock, { [rel]: "aaa" }, "ns/");
    mock.storage.set(
      "ns/_index/data--t1--m1.json",
      new TextEncoder().encode('{"version":1,"entries":{}}'),
    );
    const inner = mock.listAllObjects.bind(mock);
    (mock as unknown as Record<string, unknown>).listAllObjects = (
      subPrefix?: string,
    ) => {
      if (subPrefix?.startsWith("ns/")) return inner(subPrefix);
      return Promise.resolve(
        Array.from({ length: 500_000 }, (_, i) => ({
          key: `data/legacy/${i}`,
          size: 1,
          lastModified: new Date(0),
        })),
      );
    };

    const service = new OciCacheSyncService(mock, cachePath);
    const rebuilt = await service.migrateMonolithToShards({ namespace: "ns" });
    assertEquals(rebuilt.partitions, ["data--t1--m1"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club#4102: one serve must not fall off the pull fast path, and then
// invalidate its catalog, over its own overlapping pushes. These run against
// the emulator because the compare-and-swap and the listing are what they test;
// neither conformance helper covers arming or which entries a pull walks.

function readJson4102(
  objects: Map<string, { body: Uint8Array }>,
  key: string,
): Record<string, unknown> {
  const stored = objects.get(key);
  assertExists(stored, `${key} was never written`);
  return JSON.parse(new TextDecoder().decode(stored.body));
}

const MODEL_A_4102 = { modelType: "@t/foo", modelId: "a" };
const MODEL_B_4102 = { modelType: "@t/foo", modelId: "b" };
const WORKER_4102 = "data/swamp/worker/w-1/state-main/latest";
const version4102 = (id: string, v: number, file = "metadata.yaml") =>
  `data/@t/foo/${id}/out/${v}/${file}`;
const latest4102 = (id: string) => `data/@t/foo/${id}/out/latest`;

interface Gate4102 {
  oci: OciClient;
  state: OciEmulatorState;
  cachePath: string;
  /**
   * Holds the first request matching `method` and `key`, after `skip` others,
   * until `release`. The emulator's own hooks are synchronous and cannot hold.
   */
  hold: (
    method: string,
    key: (key: string) => boolean,
    skip?: number,
  ) => { arrived: Promise<void>; release: () => void };
  /** Another copy on the same bucket. */
  peer: () => Promise<{ service: OciCacheSyncService; cachePath: string }>;
}

async function withGate4102(fn: (g: Gate4102) => Promise<void>): Promise<void> {
  const { handler, state } = createOciEmulatorHandler({});
  const holds: Array<{
    method: string;
    key: (key: string) => boolean;
    skip: number;
    arrive: () => void;
    released: Promise<void>;
    used: boolean;
  }> = [];
  const releases: Array<() => void> = [];
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen() {} },
    async (req) => {
      const url = new URL(req.url);
      const key = url.searchParams.get("name") ??
        decodeURIComponent(url.pathname.split("/o/")[1] ?? "");
      for (const hold of holds) {
        if (hold.used || hold.method !== req.method || !hold.key(key)) continue;
        if (hold.skip-- > 0) continue;
        hold.used = true;
        hold.arrive();
        await hold.released;
        break;
      }
      return handler(req);
    },
  );
  const { port } = server.addr as Deno.NetAddr;
  const dirs = [await Deno.makeTempDir({ prefix: "ocisync-4102-" })];
  const client = () =>
    new OciClient({
      bucket: "test-bucket",
      namespace: "testns",
      endpoint: `http://127.0.0.1:${port}`,
    }, null);
  try {
    await fn({
      oci: client(),
      state,
      cachePath: dirs[0],
      hold: (method, key, skip = 0) => {
        let arrive!: () => void;
        let release!: () => void;
        const arrived = new Promise<void>((r) => arrive = r);
        const released = new Promise<void>((r) => release = r);
        holds.push({ method, key, skip, arrive, released, used: false });
        releases.push(release);
        return { arrived, release };
      },
      peer: async () => {
        const cachePath = await Deno.makeTempDir({
          prefix: "ocisync-4102-peer-",
        });
        dirs.push(cachePath);
        const service = new OciCacheSyncService(client(), cachePath);
        await service.pullChanged();
        return { service, cachePath };
      },
    });
  } finally {
    releases.forEach((release) => release());
    await server.shutdown();
    for (const dir of dirs) await Deno.remove(dir, { recursive: true });
  }
}

/** Two models with shards and a record serve rewrites, synced and armed. */
async function seed4102(
  service: OciCacheSyncService,
  cachePath: string,
): Promise<void> {
  await service.pullChanged();
  for (const id of ["a", "b"]) {
    await seedFile(cachePath, version4102(id, 1), `v1 ${id}\n`);
    await seedFile(cachePath, latest4102(id), "1");
  }
  await seedFile(cachePath, WORKER_4102, "1");
  await service.markDirty();
  await service.pushChanged();
  await service.pullChanged();
}

async function write4102(
  service: OciCacheSyncService,
  cachePath: string,
  rel: string,
  text: string,
): Promise<void> {
  await seedFile(cachePath, rel, text);
  await service.markDirty({ relPath: rel });
}

/** The commitSeq the fast path compares, on disk and in the bucket. */
async function seqs4102(
  g: Gate4102,
): Promise<{ armed: unknown; remote: unknown }> {
  const sidecar = JSON.parse(
    await Deno.readTextFile(join(g.cachePath, ".datastore-sync-state.json")),
  );
  return {
    armed: sidecar.commitSeq,
    remote: readJson4102(g.state.objects, "_index/_meta.json").commitSeq,
  };
}

/** Runs `pull`, and asserts it read nothing past the fast path's probe. */
async function assertFastPull4102(
  g: Gate4102,
  pull: () => Promise<number | void>,
): Promise<void> {
  const before = g.state.requests.length;
  assertEquals(await pull(), 0);
  const reads = g.state.requests.slice(before).filter((r) =>
    r.kind === "list" ||
    (r.name.startsWith("_index/") && r.name !== "_index/_meta.json")
  );
  assertEquals(reads.map((r) => r.name), []);
}

/** A commit by another copy: the sidecar is rightly behind after it. */
async function peerCommit4102(g: Gate4102): Promise<void> {
  const peer = await g.peer();
  await write4102(
    peer.service,
    peer.cachePath,
    version4102("b", 9),
    "peer b\n",
  );
  await peer.service.pushChanged();
}

const scopedA4102 = { context: { models: [MODEL_A_4102] } };

Deno.test({
  name:
    "swamp-club#4102: overlapping pushChanged calls keep the sidecar with the remote, so the next scoped pull hits the fast path",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const held = g.hold("PUT", (k) => k === version4102("a", 2));
      const first = service.pushChanged();
      await held.arrived;
      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      await service.pushChanged();
      held.release();
      await first;

      const { armed, remote } = await seqs4102(g);
      assertEquals(armed, remote);
      await assertFastPull4102(g, () => service.pullChanged(scopedA4102));
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a two-phase commit keeps the fast path when a later prepare replaced the shared index",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      const scopedB = { context: { models: [MODEL_B_4102] } };

      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      const slow = await service.preparePush(scopedB);
      // Another run's push handles b's mark, so the next prepare reads only
      // a's shard into the shared index.
      await service.commitPush(await service.preparePush(scopedB));
      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const last = await service.preparePush(scopedA4102);
      await service.commitPush(slow);
      await service.commitPush(last);

      const { armed, remote } = await seqs4102(g);
      assertEquals(armed, remote);
      await assertFastPull4102(g, () => service.pullChanged(scopedA4102));
    }),
});

Deno.test({
  name:
    "swamp-club#4102: an upload in an overlapped pushChanged reaches its shard even when the other push never commits",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath, {
        pushConcurrency: 1,
      });
      await seed4102(service, g.cachePath);

      const one = version4102("a", 2);
      const two = version4102("a", 2, "raw");
      await write4102(service, g.cachePath, one, "v2 a\n");
      await write4102(service, g.cachePath, two, "raw a\n");
      // The second upload: the first has reached the shared index by then.
      const held = g.hold("PUT", (k) => k === one || k === two, 1);
      const first = service.pushChanged();
      await held.arrived;
      // A second push replaces the shared index, and its commit never comes.
      await service.preparePush(scopedA4102);
      held.release();
      await first;

      const shard = readJson4102(
        g.state.objects,
        "_index/data--@t--foo--a.json",
      );
      const entries = shard.entries as Record<string, unknown>;
      assertExists(entries[one], "first upload is missing from the shard");
      assertExists(entries[two], "second upload is missing from the shard");
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a scoped pull leaves another model's unpushed write alone, and the next push sends it",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);

      await write4102(service, g.cachePath, WORKER_4102, "2");
      assertEquals(await service.pullChanged(scopedA4102), 0);
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, WORKER_4102)),
        "2",
      );

      await service.pushChanged();
      assertEquals(
        new TextDecoder().decode(g.state.objects.get(WORKER_4102)!.body),
        "2",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a scoped pull lists only the prefixes of the entries it walks, and keeps an entry outside the model's directory",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      // A row a computed model path would miss, so a listing built from one
      // would read it as deleted and remove it from the shard.
      const outside = "outputs/@t/foo/run/elsewhere.log";
      const shardKey = "_index/data--@t--foo--a.json";
      const shard = readJson4102(g.state.objects, shardKey);
      const body = new TextEncoder().encode("elsewhere\n");
      (shard.entries as Record<string, unknown>)[outside] = {
        key: outside,
        size: body.length,
        lastModified: new Date().toISOString(),
      };
      g.state.objects.set(outside, {
        body,
        etag: 900,
        updated: new Date(),
      });
      g.state.objects.set(shardKey, {
        body: new TextEncoder().encode(JSON.stringify(shard)),
        etag: 901,
        updated: new Date(),
      });
      await peerCommit4102(g);

      const before = g.state.requests.length;
      await service.pullChanged(scopedA4102);
      const prefixes = g.state.requests.slice(before)
        .flatMap((r) => r.kind === "list" ? [r.name] : []);
      assert(prefixes.length > 0, "the pull listed nothing");
      for (const prefix of prefixes) {
        assert(
          prefix.startsWith("data/@t/foo/a/") || prefix.startsWith("outputs/"),
          `listed outside the walked entries: ${prefix}`,
        );
      }
      const after = readJson4102(g.state.objects, shardKey);
      assertExists((after.entries as Record<string, unknown>)[outside]);
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, outside)),
        "elsewhere\n",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a scoped pull receives a peer's latest marker for its model from the type-level shard, and no other model's",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      const peer = await g.peer();
      for (const id of ["a", "b"]) {
        await write4102(
          peer.service,
          peer.cachePath,
          version4102(id, 3),
          `v3 ${id}\n`,
        );
        await write4102(peer.service, peer.cachePath, latest4102(id), "3");
      }
      await peer.service.pushChanged();

      assertEquals(await service.pullChanged(scopedA4102), 2);
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, latest4102("a"))),
        "3",
      );
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, latest4102("b"))),
        "1",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a scoped pull refuses an unrecognized latest-marker shard, as other shard readers do",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);
      g.state.objects.set("_index/data--@t--foo.json", {
        body: new TextEncoder().encode('{"version":99}'),
        etag: 902,
        updated: new Date(),
      });
      await assertRejects(
        () => service.pullChanged(scopedA4102),
        Error,
        "data--@t--foo",
      );

      // What a proxy's error page would leave: not JSON at all.
      g.state.objects.set("_index/data--@t--foo.json", {
        body: new TextEncoder().encode("<Error>not a shard</Error>"),
        etag: 903,
        updated: new Date(),
      });
      await assertRejects(() => service.pullChanged(scopedA4102));
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a scoped pull does without an absent latest-marker shard and does not read the whole index",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);
      g.state.objects.delete("_index/data--@t--foo.json");

      const before = g.state.requests.length;
      const warnings: string[] = [];
      const warn = console.warn;
      console.warn = (...args: unknown[]) => warnings.push(args.join(" "));
      try {
        await service.pullChanged(scopedA4102);
      } finally {
        console.warn = warn;
      }
      // swamp-club#2349: still read as empty, but named once
      assertEquals(
        warnings.filter((w) => w.includes("_index/data--@t--foo.json")).length,
        1,
      );
      const shardReads = g.state.requests.slice(before).flatMap((r) =>
        r.method === "GET" && r.name.startsWith("_index/data--") ? [r.name] : []
      );
      assertEquals(shardReads.includes("_index/data--@t--foo--b.json"), false);
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a subdir-scoped pull keeps a marked file and still replaces an unmarked one",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);

      await write4102(service, g.cachePath, WORKER_4102, "2");
      await seedFile(g.cachePath, version4102("a", 1), "xx a\n");

      assertEquals(await service.pullChanged({ subdirs: ["data"] }), 2);
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, WORKER_4102)),
        "2",
      );
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, version4102("a", 1))),
        "v1 a\n",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a subdir-scoped pull keeps a file under a marked directory, as core marks a data version",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);

      const rel = version4102("a", 1);
      await seedFile(g.cachePath, rel, "xx a\n");
      await service.markDirty({ relPath: dirname(rel) });

      await service.pullChanged({ subdirs: ["data"] });
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, rel)),
        "xx a\n",
      );
    }),
});

Deno.test({
  name: "swamp-club#4102: a namespaced subdir-scoped pull keeps a marked file",
  fn: () =>
    withGate4102(async (g) => {
      const ns = { namespace: "ns" };
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await service.pullChanged(ns);
      const rel = `ns/${version4102("a", 1)}`;
      await seedFile(g.cachePath, rel, "v1 a\n");
      await service.markDirty(ns);
      await service.pushChanged(ns);
      await service.pullChanged(ns);

      const peerPath = await Deno.makeTempDir({ prefix: "ocisync-4102-ns-" });
      try {
        const peer = new OciCacheSyncService(g.oci, peerPath);
        await peer.pullChanged(ns);
        await write4102(peer, peerPath, `ns/${version4102("b", 1)}`, "b\n");
        await peer.pushChanged(ns);
      } finally {
        await Deno.remove(peerPath, { recursive: true });
      }

      await write4102(service, g.cachePath, rel, "xx a\n");
      await service.pullChanged({ ...ns, subdirs: ["data"] });
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, rel)),
        "xx a\n",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a namespaced scoped pull lists its entries at both roots and prunes none of them",
  fn: () =>
    withGate4102(async (g) => {
      const ns = { namespace: "ns" };
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await service.pullChanged(ns);
      const rel = `ns/${version4102("a", 1)}`;
      await seedFile(g.cachePath, rel, "v1 a\n");
      await seedFile(g.cachePath, `ns/${latest4102("a")}`, "1");
      await service.markDirty(ns);
      await service.pushChanged(ns);
      await service.pullChanged(ns);

      const peerPath = await Deno.makeTempDir({ prefix: "ocisync-4102-ns-" });
      try {
        const peer = new OciCacheSyncService(g.oci, peerPath);
        await peer.pullChanged(ns);
        await write4102(peer, peerPath, `ns/${version4102("b", 1)}`, "b\n");
        await peer.pushChanged(ns);
      } finally {
        await Deno.remove(peerPath, { recursive: true });
      }

      const before = g.state.requests.length;
      assertEquals(await service.pullChanged({ ...ns, ...scopedA4102 }), 0);
      const prefixes = g.state.requests.slice(before)
        .flatMap((r) => r.kind === "list" ? [r.name] : []);
      assert(prefixes.includes("ns/data/@t/foo/a/out/"), prefixes.join());
      assert(prefixes.includes("data/@t/foo/a/out/"), prefixes.join());
      const shard = readJson4102(
        g.state.objects,
        "ns/_index/data--@t--foo--a.json",
      );
      assertExists(
        (shard.entries as Record<string, unknown>)[version4102("a", 1)],
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a bulk mark names no path, so a subdir-scoped pull still replaces a changed file",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      await peerCommit4102(g);

      const rel = version4102("a", 1);
      await seedFile(g.cachePath, rel, "xx a\n");
      await service.markDirty();

      await service.pullChanged({ subdirs: ["data"] });
      assertEquals(
        await Deno.readTextFile(join(g.cachePath, rel)),
        "v1 a\n",
      );
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a real peer commit inside a push's window still refuses to arm",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const held = g.hold("PUT", (k) => k === version4102("a", 2));
      const push = service.pushChanged();
      await held.arrived;
      await peerCommit4102(g);
      held.release();
      await push;

      const { armed, remote } = await seqs4102(g);
      assert(armed !== remote, "armed past a commit this copy never read");
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a peer's shard write ahead of its meta commit still refuses to arm",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      // Read by this push's assembly or not, this row is one nobody listed.
      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const shardKey = "_index/data--@t--foo--a.json";
      const held = g.hold("PUT", (k) => k === version4102("a", 2));
      const push = service.pushChanged();
      await held.arrived;
      const shard = readJson4102(g.state.objects, shardKey);
      (shard.entries as Record<string, unknown>)[version4102("a", 8)] = {
        key: version4102("a", 8),
        size: 1,
        lastModified: new Date().toISOString(),
      };
      g.state.objects.set(shardKey, {
        body: new TextEncoder().encode(JSON.stringify(shard)),
        etag: 904,
        updated: new Date(),
      });
      held.release();
      await push;

      const { armed, remote } = await seqs4102(g);
      assert(armed !== remote, "armed past a row this copy never read");
    }),
});

Deno.test({
  name:
    "swamp-club#4102: this copy's own bare bulk walk in the window does not let a later commit arm past a file it lacks",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const held = g.hold("PUT", (k) => k === version4102("a", 2));
      const push = service.pushChanged();
      await held.arrived;
      // A bare walk keeps the remote file, so this cache is now incomplete.
      await Deno.remove(join(g.cachePath, version4102("b", 1)));
      await service.markDirty();
      await service.pushChanged();
      held.release();
      await push;

      const { armed, remote } = await seqs4102(g);
      assert(armed !== remote, "armed over a walk that left the cache short");
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a push that finishes last does not lower the armed commitSeq",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      // Hold the first push between its remote commit and its arm. The local
      // half of a push's commit runs under the index lock, so the hold sits
      // before it, where a second push can still commit and arm
      // (swamp-club#5606).
      const internals = service as unknown as {
        commitShardChanges: (...a: unknown[]) => Promise<unknown>;
      };
      const original = internals.commitShardChanges.bind(service);
      let committed!: () => void;
      let resume!: () => void;
      const firstCommitted = new Promise<void>((r) => committed = r);
      const resumed = new Promise<void>((r) => resume = r);
      let calls = 0;
      internals.commitShardChanges = async (...a: unknown[]) => {
        const result = await original(...a);
        if (++calls === 1) {
          committed();
          await resumed;
        }
        return result;
      };

      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const first = service.pushChanged();
      await firstCommitted;
      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      await service.pushChanged();
      const newer = (await seqs4102(g)).armed;
      resume();
      await first;

      const { armed, remote } = await seqs4102(g);
      assertEquals(armed, newer);
      assertEquals(armed, remote);
    }),
});

Deno.test({
  name:
    "swamp-club#4102: overlapping pushes merge into the local index one at a time, so neither loses the other's entries",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      // Hold the first push's merge after it read the index file and before
      // it wrote it back, and release it once the second push is queued on
      // the index lock that merge holds (swamp-club#5606).
      const internals = service as unknown as {
        writeLastSynced: (...a: unknown[]) => Promise<void>;
        acquireIndexLock: (...a: unknown[]) => Promise<() => void>;
      };
      const writeLastSynced = internals.writeLastSynced.bind(service);
      const acquire = internals.acquireIndexLock.bind(service);
      let firstHeld!: () => void;
      let releaseFirst!: () => void;
      const held = new Promise<void>((r) => firstHeld = r);
      const released = new Promise<void>((r) => releaseFirst = r);
      let holding = false;
      let writes = 0;
      internals.writeLastSynced = async (...a: unknown[]) => {
        if (++writes === 1) {
          holding = true;
          firstHeld();
          await released;
        }
        return await writeLastSynced(...a);
      };
      internals.acquireIndexLock = (...a: unknown[]) => {
        // Queues synchronously, so the second push is waiting once it returns.
        const waiting = acquire(...a);
        if (holding) releaseFirst();
        return waiting;
      };

      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const first = service.pushChanged(scopedA4102);
      await held;
      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      await service.pushChanged({ context: { models: [MODEL_B_4102] } });
      await first;

      const onDisk = JSON.parse(
        await Deno.readTextFile(join(g.cachePath, ".datastore-index.json")),
      ).entries as Record<string, unknown>;
      assertExists(onDisk[version4102("a", 2)], "first push's entry is lost");
      assertExists(onDisk[version4102("b", 2)], "second push's entry is lost");
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a push that read its base before an own commit does not arm past that commit when its index write fails",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      const internals = service as unknown as {
        writeLocalIndexAfterPush: (...a: unknown[]) => Promise<boolean>;
        commitShardChanges: (...a: unknown[]) => Promise<unknown>;
      };
      const merge = internals.writeLocalIndexAfterPush.bind(service);
      const commit = internals.commitShardChanges.bind(service);
      let firstWriting!: () => void;
      let failFirst!: () => void;
      const writing = new Promise<void>((r) => firstWriting = r);
      const fail = new Promise<void>((r) => failFirst = r);
      // The first push's index write fails once the second push's remote
      // commit has landed. Its local half holds the index lock, so the
      // failure lands before the second push arms (swamp-club#5606).
      let commits = 0;
      internals.commitShardChanges = async (...a: unknown[]) => {
        const result = await commit(...a);
        if (++commits === 2) failFirst();
        return result;
      };
      let merges = 0;
      internals.writeLocalIndexAfterPush = async (...a: unknown[]) => {
        if (++merges === 1) {
          firstWriting();
          await fail;
          return false;
        }
        return await merge(...a);
      };

      // Both read their base before either commits.
      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const heldA = g.hold("PUT", (k) => k === version4102("a", 2));
      const first = service.pushChanged(scopedA4102);
      await heldA.arrived;
      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      const heldB = g.hold("PUT", (k) => k === version4102("b", 2));
      const second = service.pushChanged({
        context: { models: [MODEL_B_4102] },
      });
      await heldB.arrived;
      heldA.release();
      await writing;
      heldB.release();
      await Promise.all([first, second]);

      const { armed, remote } = await seqs4102(g);
      assert(armed !== remote, "armed past an own commit missing from disk");
    }),
});

Deno.test("swamp-club#4102: a full-index merge after a push applies its deletions as well as its uploads", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "sync-4102-merge-" });
  try {
    const service = new OciCacheSyncService(createMockOciClient(), cachePath);
    const internals = service as unknown as {
      index: {
        version: number;
        lastPulled: string;
        entries: Record<string, unknown>;
      };
      indexIsPartial: boolean;
      writeLocalIndexAfterPush: (
        changed: Record<string, unknown>,
        removed: string[],
      ) => Promise<boolean>;
    };
    const entry = {
      key: "k",
      size: 1,
      lastModified: new Date(0).toISOString(),
    };
    // What an overlapping full prepare leaves: the deleted entry back again.
    internals.index = {
      version: 1,
      lastPulled: new Date(0).toISOString(),
      entries: { "data/t/m/gone/1/raw": entry },
    };
    internals.indexIsPartial = false;
    assert(
      await internals.writeLocalIndexAfterPush(
        { "data/t/m/new/1/raw": entry },
        ["data/t/m/gone/1/raw"],
      ),
    );
    const onDisk = JSON.parse(
      await Deno.readTextFile(join(cachePath, ".datastore-index.json")),
    ).entries as Record<string, unknown>;
    assertExists(onDisk["data/t/m/new/1/raw"]);
    assertEquals(onDisk["data/t/m/gone/1/raw"], undefined);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test({
  name:
    "swamp-club#4102: only a push accepts this service's own commits as up to date; a pull's cleanup commit stays strict",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);
      const base = (await seqs4102(g)).remote as number;
      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      await service.pushChanged(scopedA4102);

      // The push's commit is this service's own, yet a cleanup commit based
      // before it must not count it: its saved index may lack that delta.
      const internals = service as unknown as {
        commitShardChanges: (
          upserts: Record<string, unknown>,
          removals: string[],
          base: number,
        ) => Promise<{ upToDate: boolean }>;
      };
      const cleanup = await internals.commitShardChanges(
        {},
        [version4102("b", 1)],
        base,
      );
      assertEquals(cleanup.upToDate, false);
    }),
});

Deno.test({
  name:
    "swamp-club#4102: a failed local index write lets no later commit arm past it, and undoes an arm already past it",
  fn: () =>
    withGate4102(async (g) => {
      const service = new OciCacheSyncService(g.oci, g.cachePath);
      await seed4102(service, g.cachePath);

      const internals = service as unknown as {
        writeLocalIndexAfterPush: (...a: unknown[]) => Promise<boolean>;
        commitShardChanges: (...a: unknown[]) => Promise<unknown>;
      };
      const original = internals.writeLocalIndexAfterPush.bind(service);
      const commit = internals.commitShardChanges.bind(service);

      // A second push commits and arms while the first is between its remote
      // commit and an index write that then fails. The local half of a
      // commit runs under the index lock, so the first is held before it
      // (swamp-club#5606).
      let committed!: () => void;
      let resume!: () => void;
      const firstCommitted = new Promise<void>((r) => committed = r);
      const resumed = new Promise<void>((r) => resume = r);
      let commits = 0;
      let failNext = false;
      internals.commitShardChanges = async (...a: unknown[]) => {
        const result = await commit(...a);
        if (++commits === 1) {
          committed();
          await resumed;
          failNext = true;
        }
        return result;
      };
      internals.writeLocalIndexAfterPush = async (...a: unknown[]) => {
        if (!failNext) return await original(...a);
        failNext = false;
        return false;
      };
      await write4102(service, g.cachePath, version4102("a", 2), "v2 a\n");
      const first = service.pushChanged();
      await firstCommitted;
      await write4102(service, g.cachePath, version4102("b", 2), "v2 b\n");
      await service.pushChanged();
      const beforeFailure = await seqs4102(g);
      assertEquals(beforeFailure.armed, beforeFailure.remote);
      resume();
      await first;
      assertEquals((await seqs4102(g)).armed, undefined);

      // And a later commit has nothing to arm from.
      internals.writeLocalIndexAfterPush = original;
      await write4102(service, g.cachePath, version4102("a", 3), "v3 a\n");
      await service.pushChanged();
      const { armed, remote } = await seqs4102(g);
      assert(armed !== remote, "armed past a commit missing from disk");
    }),
});

Deno.test("swamp-club#4102: a scoped pull's listing never widens to the whole bucket", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "sync-4102-prefix-" });
  try {
    const service = new OciCacheSyncService(
      createMockOciClient(),
      cachePath,
    ) as unknown as {
      entryListPrefixes: (rels: string[]) => string[];
    };
    assertEquals(service.entryListPrefixes(["data", "data/x/y"]), ["data"]);
    assertEquals(
      service.entryListPrefixes([
        "data/@t/foo/a/out/1/raw",
        "data/@t/foo/a/out/latest",
      ]),
      ["data/@t/foo/a/out/"],
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// ---------------------------------------------------------------------------
// swamp-club#2998: a whole-index read downloads only the shards whose
// etag moved since this cache last read them. These assert the sync's
// own request pattern and local cache files directly: no conformance helper
// in @swamp-club/swamp-testing covers sync internals.
// ---------------------------------------------------------------------------

const enc2998 = (o: unknown) => new TextEncoder().encode(JSON.stringify(o));
let gen2998 = 1000;

/** Writes an object as OCI would: every write gets a new etag. */
function put2998(
  mock: ReturnType<typeof createMockOciClient>,
  key: string,
  body: Uint8Array,
): void {
  mock.storage.set(key, body);
  mock.etagOverrides.set(key, String(++gen2998));
}

/** Seeds `count` one-entry shards (and their data files) and `_meta.json`. */
function seed2998(
  mock: ReturnType<typeof createMockOciClient>,
  count: number,
  opts: { prefix?: string; commitSeq?: number; withData?: boolean } = {},
): string[] {
  const prefix = opts.prefix ?? "";
  const keys: string[] = [];
  for (let i = 1; i <= count; i++) {
    const key = `data--t${i}--m${i}`;
    keys.push(key);
    const rel = `data/t${i}/m${i}/d/1/raw`;
    const entries = opts.withData === false ? {} : {
      [rel]: { key: rel, size: 4, lastModified: "2026-01-01T00:00:00Z" },
    };
    put2998(
      mock,
      `${prefix}_index/${key}.json`,
      enc2998({ version: 1, entries }),
    );
    if (opts.withData !== false) {
      put2998(mock, rel, new TextEncoder().encode("abc\n"));
    }
  }
  setMeta2998(mock, keys, opts.commitSeq ?? 5, prefix);
  return keys;
}

function setMeta2998(
  mock: ReturnType<typeof createMockOciClient>,
  partitions: string[],
  commitSeq: number,
  prefix = "",
): void {
  put2998(
    mock,
    `${prefix}_index/_meta.json`,
    enc2998({ version: 2, partitions, commitSeq }),
  );
}

/** The shard GETs recorded since `from`, `_meta.json` excluded. */
function shardGets2998(
  mock: ReturnType<typeof createMockOciClient>,
  from = 0,
  prefix = "",
): string[] {
  return mock.gets.slice(from).filter((k) =>
    k.startsWith(`${prefix}_index/`) && k !== `${prefix}_index/_meta.json`
  );
}

function cacheFile2998(cachePath: string, key: string, ns = "default") {
  return join(cachePath, "_index", "_local", ns, `${key}.json`);
}

type ListEntry2998 = { key: string; size: number; etag?: string };

/** Replaces the mock's listing with `fn` applied to the real one. */
function wrapList2998(
  mock: ReturnType<typeof createMockOciClient>,
  fn: (entries: ListEntry2998[]) => ListEntry2998[],
): void {
  const list = mock.listAllObjects.bind(mock);
  (mock as { listAllObjects: unknown }).listAllObjects = async (
    subPrefix?: string,
    signal?: AbortSignal,
  ) => fn(await list(subPrefix, signal));
}

Deno.test("swamp-club#2998: OCI fast-path miss downloads only the shard that changed", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals(shardGets2998(mock).length, 3, "a cold cache reads them all");

    const rel = "data/t2/m2/d/1/raw";
    const rel2 = "data/t2/m2/d/2/raw";
    const entry = (k: string) => ({
      key: k,
      size: 4,
      lastModified: "2026-01-01T00:00:00Z",
    });
    put2998(
      mock,
      "_index/data--t2--m2.json",
      enc2998({
        version: 1,
        entries: { [rel]: entry(rel), [rel2]: entry(rel2) },
      }),
    );
    put2998(mock, rel2, new TextEncoder().encode("xyz\n"));
    setMeta2998(mock, keys, 6);

    const from = mock.gets.length;
    await svc.pullChanged();
    assertEquals(shardGets2998(mock, from), ["_index/data--t2--m2.json"]);
    assertEquals(await Deno.readTextFile(join(cachePath, rel2)), "xyz\n");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI new instance on the same cache downloads no unchanged shard", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    await new OciCacheSyncService(mock, cachePath).pullChanged();
    setMeta2998(mock, keys, 6);

    const from = mock.gets.length;
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals(shardGets2998(mock, from), []);

    // Reuse vouches for the shard exactly as a download does.
    const gens = (svc as unknown as { shardEtags: Map<string, string> })
      .shardEtags;
    assertEquals(
      gens.get("data--t1--m1"),
      mock.etagOverrides.get("_index/data--t1--m1.json"),
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI corrupt cache file is a miss and is rewritten", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    await Deno.writeTextFile(cacheFile2998(cachePath, keys[0]), '{"version":1');
    setMeta2998(mock, keys, 6);

    const from = mock.gets.length;
    await svc.pullChanged();
    assertEquals(shardGets2998(mock, from), [`_index/${keys[0]}.json`]);
    const cached = JSON.parse(
      await Deno.readTextFile(cacheFile2998(cachePath, keys[0])),
    );
    assertEquals(Object.keys(cached.entries), ["data/t1/m1/d/1/raw"]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI shard the listing omits, or lists without a etag, is downloaded", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    wrapList2998(mock, (entries) =>
      entries
        .filter((e) => e.key !== `_index/${keys[0]}.json`)
        .map((e) =>
          e.key === `_index/${keys[1]}.json` ? { ...e, etag: undefined } : e
        ));
    setMeta2998(mock, keys, 6);

    const from = mock.gets.length;
    await svc.pullChanged();
    assertEquals(shardGets2998(mock, from).sort(), [
      `_index/${keys[0]}.json`,
      `_index/${keys[1]}.json`,
    ]);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI refused listing falls back to downloading every shard", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    let refuse = true;
    const list = mock.listAllObjects.bind(mock);
    (mock as { listAllObjects: unknown }).listAllObjects = (
      subPrefix?: string,
      signal?: AbortSignal,
    ) =>
      refuse
        ? Promise.reject(
          new OciOperationError("Forbidden", {
            name: "OciOperationError",
            httpStatusCode: 403,
            code: "forbidden",
            bodyPreview: "<html>not json</html>",
            requestId: undefined,
          }),
        )
        : list(subPrefix, signal);

    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assertEquals(shardGets2998(mock).length, 3);
    assertEquals(
      await Deno.readTextFile(join(cachePath, "data/t3/m3/d/1/raw")),
      "abc\n",
    );

    refuse = false;
    setMeta2998(mock, keys, 6);
    const from = mock.gets.length;
    await svc.pullChanged();
    assertEquals(
      shardGets2998(mock, from),
      [],
      "the fallback filled the cache",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI cache keeps the download's etag, not a stale listed one", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 2);
    wrapList2998(
      mock,
      (entries) =>
        entries.map((e) =>
          e.key === `_index/${keys[0]}.json` ? { ...e, etag: "1" } : e
        ),
    );
    await new OciCacheSyncService(mock, cachePath).pullChanged();
    const cached = JSON.parse(
      await Deno.readTextFile(cacheFile2998(cachePath, keys[0])),
    );
    assertEquals(
      cached.etag,
      mock.etagOverrides.get(`_index/${keys[0]}.json`),
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI pull aborted between batches keeps the shards it downloaded", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 15);
    const abort = new AbortController();
    const get = mock.getObject.bind(mock);
    let shardReads = 0;
    (mock as { getObject: unknown }).getObject = (key: string) => {
      const result = get(key);
      if (
        key.startsWith("_index/") && key !== "_index/_meta.json" &&
        ++shardReads === 10
      ) {
        abort.abort();
      }
      return result;
    };
    await assertRejects(() =>
      new OciCacheSyncService(mock, cachePath).pullChanged({
        signal: abort.signal,
      })
    );
    assertEquals(shardReads, 10, "the first batch was read, no more");

    const from = mock.gets.length;
    await new OciCacheSyncService(mock, cachePath).pullChanged();
    // Shards are read concurrently: which ones matters here, not their order.
    assertEquals(
      shardGets2998(mock, from).sort(),
      keys.slice(10).map((k) => `_index/${k}.json`).sort(),
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI partition dropped from _meta.json loses its cache file", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 3);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    const dir = join(cachePath, "_index", "_local", "default");
    await Deno.writeTextFile(join(dir, "notes.txt"), "keep");
    await Deno.writeTextFile(join(dir, "%zz.json"), "keep");
    await Deno.mkdir(join(cachePath, "_index", "_local", "ns-other"), {
      recursive: true,
    });
    const foreign = cacheFile2998(cachePath, keys[2], "ns-other");
    await Deno.writeTextFile(foreign, "keep");

    mock.storage.delete(`_index/${keys[2]}.json`);
    setMeta2998(mock, keys.slice(0, 2), 6);
    await svc.pullChanged();

    const names: string[] = [];
    for await (const e of Deno.readDir(dir)) names.push(e.name);
    assertEquals(
      names.sort(),
      ["%zz.json", `${keys[0]}.json`, `${keys[1]}.json`, "notes.txt"],
    );
    assertEquals(await Deno.readTextFile(foreign), "keep");
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI namespaces keep separate shard caches", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    const keys = seed2998(mock, 2, { prefix: "_root/", withData: false });
    // Its own commitSeq: the two services share this cachePath's sync-state
    // sidecar, so equal seqs would let the second pull take the fast path.
    seed2998(mock, 2, { withData: false, commitSeq: 9 });

    const nsSvc = new OciCacheSyncService(mock, cachePath);
    await nsSvc.pullChanged({ namespace: "_root" });
    const plain = new OciCacheSyncService(mock, cachePath);
    await plain.pullChanged();
    for (const key of keys) {
      await Deno.stat(cacheFile2998(cachePath, key, "ns-_root"));
      await Deno.stat(cacheFile2998(cachePath, key, "default"));
    }

    put2998(
      mock,
      `_root/_index/${keys[0]}.json`,
      enc2998({ version: 1, entries: {}, rewritten: true }),
    );
    setMeta2998(mock, keys, 6, "_root/");
    setMeta2998(mock, keys, 10);
    const from = mock.gets.length;
    await nsSvc.pullChanged({ namespace: "_root" });
    await plain.pullChanged();
    assertEquals(shardGets2998(mock, from, "_root/"), [
      `_root/_index/${keys[0]}.json`,
    ]);
    assertEquals(shardGets2998(mock, from), []);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2998: OCI push never uploads the local shard cache", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2998-" });
  try {
    const mock = createMockOciClient();
    seed2998(mock, 2);
    const svc = new OciCacheSyncService(mock, cachePath);
    await svc.pullChanged();
    assert(isInternalCacheFile("_index/_local/default/data--t1--m1.json"));

    await seedFile(cachePath, "data/t9/m9/d/1/raw", "new\n");
    await svc.markDirty();
    await svc.pushChanged();
    assert(
      mock.puts.some((p) => p.key === "data/t9/m9/d/1/raw"),
      "the bulk push ran",
    );
    assertEquals(mock.puts.filter((p) => p.key.includes("_local")), []);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// swamp-club#4411: a pull writes a temp file and renames it over the target,
// and an unscoped pull does not put an older copy over a run record.

const RUN_4411 = "workflow-runs/wf/workflow-run-x.yaml";

/** A body that sends 100 bytes, then waits for `gate` before finishing. */
function stalledBody4411(
  content: Uint8Array,
  gate: Promise<void>,
  onStall: () => void,
  failWith?: Error,
): ReadableStream<Uint8Array> {
  let step = 0;
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (step++ === 0) {
        controller.enqueue(content.slice(0, 100));
        return;
      }
      onStall();
      await gate;
      if (failWith) {
        controller.error(failWith);
        return;
      }
      controller.enqueue(content.slice(100));
      controller.close();
    },
  });
}

/** Makes the mock's next download of `keySuffix` stall; `release` ends it. */
function stallDownload4411(
  mock: ReturnType<typeof createMockOciClient>,
  keySuffix: string,
  failWith?: Error,
): { stalled: Promise<void>; release: () => void } {
  let release!: () => void;
  const gate = new Promise<void>((r) => release = r);
  let onStall!: () => void;
  const stalled = new Promise<void>((r) => onStall = r);
  const original = mock.getObjectStream.bind(mock);
  let used = false;
  (mock as unknown as Record<string, unknown>).getObjectStream = async (
    key: string,
    signal?: AbortSignal,
  ) => {
    const result = await original(key, signal);
    if (used || !key.endsWith(keySuffix)) return result;
    used = true;
    const content = new Uint8Array(
      await new Response(result.body).arrayBuffer(),
    );
    return {
      ...result,
      body: stalledBody4411(content, gate, onStall, failWith),
    };
  };
  return { stalled, release };
}

async function dirNames4411(dir: string): Promise<string[]> {
  const names: string[] = [];
  for await (const entry of Deno.readDir(dir)) names.push(entry.name);
  return names.sort();
}

async function withDirs4411(
  count: number,
  fn: (...dirs: string[]) => Promise<void>,
): Promise<void> {
  const dirs: string[] = [];
  for (let i = 0; i < count; i++) {
    dirs.push(await Deno.makeTempDir({ prefix: "sync-4411-" }));
  }
  try {
    await fn(...dirs);
  } finally {
    for (const dir of dirs) await Deno.remove(dir, { recursive: true });
  }
}

/** Captures console.warn while `fn` runs. */
async function captureWarnings4411(fn: () => Promise<void>): Promise<string[]> {
  const original = console.warn;
  const lines: string[] = [];
  console.warn = (...args: unknown[]) => {
    lines.push(args.join(" "));
  };
  try {
    await fn();
  } finally {
    console.warn = original;
  }
  return lines;
}

/** A peer's unrelated push, which takes every cache off the fast path. */
async function peerPush4411(
  mock: ReturnType<typeof createMockOciClient>,
): Promise<void> {
  const peer = await Deno.makeTempDir({ prefix: "sync-4411-peer-" });
  try {
    const rel = `workflow-runs/peer/workflow-run-${crypto.randomUUID()}.yaml`;
    await seedFile(peer, rel, "status: running\n");
    const service = new OciCacheSyncService(mock, peer);
    await service.pullChanged();
    await service.markDirty({ relPath: rel });
    await service.pushChanged();
  } finally {
    await Deno.remove(peer, { recursive: true });
  }
}

const bytes4411 = (size: number, fill: string) => fill.repeat(size);

for (
  const [name, failure] of [
    [
      "an aborted download",
      Object.assign(new Error("aborted"), { name: "AbortError" }),
    ],
    // The stream's failure is not one the client ever classified.
    ["a malformed stream error", new TypeError("socket hang up: <html>")],
  ] as const
) {
  Deno.test(`swamp-club#4411: ${name} leaves the file byte-identical and no temp file`, async () => {
    await withDirs4411(1, async (cache) => {
      const mock = createMockOciClient();
      mock.storage.set(
        "data/run.yaml",
        new TextEncoder().encode(bytes4411(1000, "R")),
      );
      await seedFile(cache, "data/run.yaml", bytes4411(5000, "L"));
      const { stalled, release } = stallDownload4411(
        mock,
        "data/run.yaml",
        failure,
      );
      const service = new OciCacheSyncService(mock, cache);
      const pull = service.pullFile("data/run.yaml");
      await stalled;
      release();
      let rejected = false;
      try {
        await pull;
      } catch {
        rejected = true;
      }
      assert(rejected, "the pull reports the failure");
      assertEquals(
        await Deno.readTextFile(join(cache, "data/run.yaml")),
        bytes4411(5000, "L"),
      );
      assertEquals(await dirNames4411(join(cache, "data")), ["run.yaml"]);
    });
  });
}

Deno.test("swamp-club#4411: a failed download creates nothing when no file was there", async () => {
  await withDirs4411(1, async (cache) => {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/run.yaml",
      new TextEncoder().encode(bytes4411(1000, "R")),
    );
    const { stalled, release } = stallDownload4411(
      mock,
      "data/run.yaml",
      Object.assign(new Error("aborted"), { name: "AbortError" }),
    );
    const pull = new OciCacheSyncService(mock, cache).pullFile("data/run.yaml");
    await stalled;
    release();
    await pull.catch(() => {});
    assertEquals(await dirNames4411(join(cache, "data")), []);
  });
});

Deno.test("swamp-club#4411: a reader during a pull sees only the whole old or whole new file", async () => {
  await withDirs4411(1, async (cache) => {
    const mock = createMockOciClient();
    const remote = bytes4411(200_000, "R");
    const local = bytes4411(300_000, "L");
    mock.storage.set("data/run.yaml", new TextEncoder().encode(remote));
    await seedFile(cache, "data/run.yaml", local);
    const { stalled, release } = stallDownload4411(mock, "data/run.yaml");
    const path = join(cache, "data/run.yaml");
    const seen = new Set<string>();
    let done = false;
    const reader = (async () => {
      while (!done) {
        const text = await Deno.readTextFile(path);
        seen.add(text === local ? "old" : text === remote ? "new" : "torn");
      }
    })();
    const pull = new OciCacheSyncService(mock, cache).pullFile("data/run.yaml");
    await stalled;
    assertEquals(await Deno.readTextFile(path), local);
    release();
    await pull;
    done = true;
    await reader;
    assertEquals(await Deno.readTextFile(path), remote);
    assert(!seen.has("torn"), `reader saw ${[...seen]}`);
    assertEquals(await dirNames4411(join(cache, "data")), ["run.yaml"]);
  });
});

Deno.test({
  name: "swamp-club#4411: a pull keeps the target's mode bits",
  ignore: Deno.build.os === "windows",
  fn: async () => {
    await withDirs4411(1, async (cache) => {
      const mock = createMockOciClient();
      mock.storage.set("data/run.yaml", new TextEncoder().encode("remote"));
      await seedFile(cache, "data/run.yaml", "local-copy");
      const path = join(cache, "data/run.yaml");
      await Deno.chmod(path, 0o640);
      await new OciCacheSyncService(mock, cache).pullFile("data/run.yaml");
      assertEquals(await Deno.readTextFile(path), "remote");
      assertEquals((await Deno.stat(path)).mode! & 0o777, 0o640);
    });
  },
});

Deno.test("swamp-club#4411: a push during a pull does not upload or index the temp file", async () => {
  await withDirs4411(1, async (cache) => {
    const mock = createMockOciClient();
    mock.storage.set(
      "data/@t/foo/a/out/1/raw",
      new TextEncoder().encode(bytes4411(1000, "R")),
    );
    await seedFile(cache, "data/@t/foo/a/out/1/raw", bytes4411(5000, "L"));
    await seedFile(cache, "data/@t/foo/a/out/2/raw", "other");
    const { stalled, release } = stallDownload4411(
      mock,
      "data/@t/foo/a/out/1/raw",
    );
    const pull = new OciCacheSyncService(mock, cache).pullFile(
      "data/@t/foo/a/out/1/raw",
    );
    await stalled;
    const temps = (await dirNames4411(join(cache, "data/@t/foo/a/out/1")))
      .filter((n) => n.endsWith(".tmp"));
    assertEquals(temps.length, 1, "the temp file sits beside the target");

    const pusher = new OciCacheSyncService(mock, cache);
    await pusher.markDirty();
    await pusher.pushChanged();
    release();
    await pull;

    assert(mock.storage.has("data/@t/foo/a/out/2/raw"), "the push did run");
    for (const [key, body] of mock.storage) {
      assert(!key.endsWith(".tmp"), `uploaded ${key}`);
      assert(
        !new TextDecoder().decode(body).includes(temps[0]),
        `${key} names the temp file`,
      );
    }
  });
});

Deno.test("swamp-club#4411: a local write landing mid-download wins and is not counted", async () => {
  await withDirs4411(2, async (a, b) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, "data/@t/foo/a/out/1/raw", bytes4411(1000, "1"));
    await A.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
    await A.pushChanged();
    const B = new OciCacheSyncService(mock, b);
    await B.pullChanged();
    await seedFile(a, "data/@t/foo/a/out/1/raw", bytes4411(2000, "2"));
    await A.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
    await A.pushChanged();

    const { stalled, release } = stallDownload4411(
      mock,
      "data/@t/foo/a/out/1/raw",
    );
    const reader = new OciCacheSyncService(mock, b);
    const pull = reader.pullChanged();
    await stalled;
    const path = join(b, "data/@t/foo/a/out/1/raw");
    await Deno.writeTextFile(`${path}.new`, bytes4411(7000, "N"));
    await Deno.rename(`${path}.new`, path);
    release();
    assertEquals(await pull, 0);
    assertEquals(await Deno.readTextFile(path), bytes4411(7000, "N"));
    assertEquals(
      (await dirNames4411(join(b, "data/@t/foo/a/out/1"))).filter((n) =>
        n.endsWith(".tmp")
      ),
      [],
    );
    const own = JSON.parse(
      await Deno.readTextFile(join(b, ".datastore-local-mtimes.json")),
    );
    assert(
      own.files["data/@t/foo/a/out/1/raw"]?.size !== 7000,
      "no record of the write",
    );
  });
});

Deno.test("swamp-club#4411: an unscoped pull keeps a run record whose remote this copy already held", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: running\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const lagging = new Map(mock.storage);
    const NEW = `status: running\n${bytes4411(5000, "s")}\n`;
    await seedFile(a, RUN_4411, NEW);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    // The bucket still shows the earlier push: its index commit is pending.
    mock.storage.clear();
    for (const [k, v] of lagging) mock.storage.set(k, v);

    const warnings = await captureWarnings4411(async () => {
      assertEquals(await new OciCacheSyncService(mock, a).pullChanged(), 0);
    });
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), NEW);
    const kept = warnings.filter((w) => w.includes("Kept 1 local"));
    assertEquals(kept.length, 1, warnings.join("\n"));
    assert(kept[0].includes(RUN_4411));
    assert(kept[0].includes("delete the local file"));
  });
});

Deno.test("swamp-club#4411: a run record changed past its last recorded copy is kept", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: running\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const NEW = `status: running\n${bytes4411(5000, "s")}\n`;
    await seedFile(a, RUN_4411, NEW);
    await peerPush4411(mock);
    const warnings = await captureWarnings4411(async () => {
      await new OciCacheSyncService(mock, a).pullChanged();
    });
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), NEW);
    assertEquals(
      warnings.filter((w) => w.includes("Kept 1 local")).length,
      1,
      warnings.join("\n"),
    );

    // Nothing marked this write, and the next push still sends it.
    await new OciCacheSyncService(mock, a).pushChanged();
    const c = await Deno.makeTempDir({ prefix: "sync-4411-" });
    try {
      await new OciCacheSyncService(mock, c).pullChanged();
      assertEquals(await Deno.readTextFile(join(c, RUN_4411)), NEW);
    } finally {
      await Deno.remove(c, { recursive: true });
    }
  });
});

Deno.test("swamp-club#4411: a run record marked live or only in the sidecar is kept, and the next push sends it", async () => {
  await withDirs4411(2, async (a, b) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: one\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const B = new OciCacheSyncService(mock, b);
    await B.pullChanged();
    await seedFile(a, RUN_4411, "status: peer-update\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();

    // B's writer holds a mark, and a second service reads it from the sidecar.
    await B.markDirty({ relPath: RUN_4411 });
    await seedFile(b, RUN_4411, "status: local-write\n");
    const warnings = await captureWarnings4411(async () => {
      assertEquals(await new OciCacheSyncService(mock, b).pullChanged(), 0);
      assertEquals(
        await Deno.readTextFile(join(b, RUN_4411)),
        "status: local-write\n",
      );
      assertEquals(await B.pullChanged(), 0);
    });
    assertEquals(
      warnings.filter((w) => w.includes("Kept 1 local")).length,
      2,
      warnings.join("\n"),
    );
    assertEquals(
      await Deno.readTextFile(join(b, RUN_4411)),
      "status: local-write\n",
    );

    await B.pushChanged();
    const c = await Deno.makeTempDir({ prefix: "sync-4411-" });
    try {
      await new OciCacheSyncService(mock, c).pullChanged();
      assertEquals(
        await Deno.readTextFile(join(c, RUN_4411)),
        "status: local-write\n",
      );
    } finally {
      await Deno.remove(c, { recursive: true });
    }
  });
});

Deno.test("swamp-club#4411: a peer's newer record replaces an older pulled copy under the bulk flag, and the push does not undo it", async () => {
  await withDirs4411(3, async (a, b, c) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    const OLD = "status: running\n";
    const NEW = "status: succeeded\nsteps: all of them finished\n";
    await seedFile(a, RUN_4411, OLD);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const B = new OciCacheSyncService(mock, b);
    await B.pullChanged();
    await seedFile(a, RUN_4411, NEW);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();

    await B.markDirty();
    await B.pullChanged();
    assertEquals(await Deno.readTextFile(join(b, RUN_4411)), NEW);
    await B.pushChanged();
    await new OciCacheSyncService(mock, c).pullChanged();
    assertEquals(await Deno.readTextFile(join(c, RUN_4411)), NEW);
  });
});

Deno.test("swamp-club#4411: a marked file outside workflow-runs is still replaced by an unscoped pull", async () => {
  await withDirs4411(2, async (a, b) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, "data/@t/foo/a/out/1/raw", "one\n");
    await A.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
    await A.pushChanged();
    const B = new OciCacheSyncService(mock, b);
    await B.pullChanged();
    await seedFile(a, "data/@t/foo/a/out/1/raw", "peer-update\n");
    await A.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
    await A.pushChanged();
    await seedFile(b, "data/@t/foo/a/out/1/raw", "local\n");
    await B.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
    assertEquals(await B.pullChanged(), 1);
    assertEquals(
      await Deno.readTextFile(join(b, "data/@t/foo/a/out/1/raw")),
      "peer-update\n",
    );
  });
});

Deno.test("swamp-club#4411: a kept file does not arm the fast path, so the next pull looks again", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: running\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    await seedFile(a, RUN_4411, `status: running\n${bytes4411(500, "s")}\n`);
    await peerPush4411(mock);
    const reader = new OciCacheSyncService(mock, a);
    const warnings = await captureWarnings4411(async () => {
      await reader.pullChanged();
      await reader.pullChanged();
    });
    assertEquals(warnings.filter((w) => w.includes("Kept 1 local")).length, 2);
  });
});

Deno.test("swamp-club#4411: history is capped, stored under version 1, and a malformed field is ignored", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    for (let i = 0; i < 40; i++) {
      await seedFile(a, RUN_4411, `status: ${i}\n`);
      await A.markDirty({ relPath: RUN_4411 });
      await A.pushChanged();
    }
    const ownPath = join(a, ".datastore-local-mtimes.json");
    const own = JSON.parse(await Deno.readTextFile(ownPath));
    assertEquals(own.version, 1);
    assert(own.files[RUN_4411].sha256, "the version 1 fields stay");
    assert(own.files[RUN_4411].held.length <= 32);

    own.files[RUN_4411].held = "not-a-list";
    await Deno.writeTextFile(ownPath, JSON.stringify(own));
    await seedFile(a, RUN_4411, "status: changed-again\n");
    const fresh = new OciCacheSyncService(mock, a);
    await captureWarnings4411(async () => {
      await fresh.pullChanged();
    });
    await fresh.markDirty({ relPath: RUN_4411 });
    await fresh.pushChanged();
    const after = JSON.parse(await Deno.readTextFile(ownPath)).files[RUN_4411];
    assert(after.sha256, "the record still loads and updates");
    assert(
      after.held === undefined ||
        (Array.isArray(after.held) &&
          after.held.every((h: unknown) => typeof h === "string")),
      "the malformed history is gone",
    );
  });
});

Deno.test("swamp-club#4411: data files record no history", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    for (const text of ["one\n", "two\n"]) {
      await seedFile(a, "data/@t/foo/a/out/1/raw", text);
      await A.markDirty({ relPath: "data/@t/foo/a/out/1/raw" });
      await A.pushChanged();
    }
    const own = JSON.parse(
      await Deno.readTextFile(join(a, ".datastore-local-mtimes.json")),
    );
    assertEquals(own.files["data/@t/foo/a/out/1/raw"].held, undefined);
  });
});

/**
 * A local HTTP server that promises `size` bytes and sends only `sent` of them
 * on each request before cutting the connection, until `cuts` runs out.
 */
function startCuttingServer4411(
  body: Uint8Array,
  cuts: number,
  sent = 100,
): { endpoint: string; requests: () => number; close: () => void } {
  const listener = Deno.listen({ hostname: "127.0.0.1", port: 0 });
  let requests = 0;
  (async () => {
    try {
      for await (const conn of listener) {
        const buf = new Uint8Array(64 * 1024);
        const n = await conn.read(buf).catch(() => null);
        const request = new TextDecoder().decode(buf.subarray(0, n ?? 0));
        // The format guard's probes are not the download under test.
        if (
          request.includes("datastore-format") ||
          !(request.startsWith("GET ") && request.includes("/o/"))
        ) {
          await conn.write(
            new TextEncoder().encode(
              "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n" +
                "Connection: close\r\n\r\n",
            ),
          ).catch(() => 0);
          conn.close();
          continue;
        }
        requests++;
        const cut = requests <= cuts;
        const head = "HTTP/1.1 200 OK\r\n" +
          `Content-Length: ${body.length}\r\n` +
          "Content-Type: application/octet-stream\r\n" +
          "ETag: etag-4411\r\nConnection: close\r\n\r\n";
        try {
          await conn.write(new TextEncoder().encode(head));
          const out = cut ? body.subarray(0, sent) : body;
          for (let at = 0; at < out.length;) {
            at += await conn.write(out.subarray(at));
          }
        } catch { /* the client went away */ }
        conn.close();
      }
    } catch { /* the listener was closed */ }
  })();
  const { port } = listener.addr as Deno.NetAddr;
  return {
    endpoint: `http://127.0.0.1:${port}`,
    requests: () => requests,
    close: () => listener.close(),
  };
}

Deno.test({
  name:
    "swamp-club#4411: through the real OciClient, a connection cut mid-body leaves the file byte-identical and no temp file",
  // fetch keeps its connection pool open past the test.
  sanitizeResources: false,
  fn: async () => {
    await withDirs4411(1, async (cache) => {
      const remote = new TextEncoder().encode(bytes4411(200_000, "R"));
      const server = startCuttingServer4411(remote, Number.MAX_SAFE_INTEGER);
      try {
        const oci = new OciClient({
          bucket: "test-bucket",
          namespace: "testns",
          endpoint: server.endpoint,
        }, null);
        await seedFile(cache, "data/run.yaml", bytes4411(5000, "L"));
        const service = new OciCacheSyncService(oci, cache);
        await assertRejects(() => service.pullFile("data/run.yaml"));
        assert(server.requests() >= 1, "the client reached the server");
        assertEquals(
          await Deno.readTextFile(join(cache, "data/run.yaml")),
          bytes4411(5000, "L"),
        );
        assertEquals(await dirNames4411(join(cache, "data")), ["run.yaml"]);
      } finally {
        server.close();
      }
    });
  },
});

Deno.test({
  name:
    "swamp-club#4411: through the real OciClient, the pull after a cut download ends with the whole file",
  // fetch keeps its connection pool open past the test.
  sanitizeResources: false,
  fn: async () => {
    await withDirs4411(1, async (cache) => {
      const remote = new TextEncoder().encode(bytes4411(200_000, "R"));
      const server = startCuttingServer4411(remote, 1);
      try {
        const oci = new OciClient({
          bucket: "test-bucket",
          namespace: "testns",
          endpoint: server.endpoint,
        }, null);
        await seedFile(cache, "data/run.yaml", bytes4411(5000, "L"));
        const service = new OciCacheSyncService(oci, cache);
        // The cut may be retried within this call, or surface here.
        await service.pullFile("data/run.yaml").catch(() => false);
        assertEquals(await service.pullFile("data/run.yaml"), true);
        assert(server.requests() >= 2, "the first download was cut");
        assertEquals(
          await Deno.readTextFile(join(cache, "data/run.yaml")),
          bytes4411(200_000, "R"),
        );
        assertEquals(await dirNames4411(join(cache, "data")), ["run.yaml"]);
      } finally {
        server.close();
      }
    });
  },
});

Deno.test("swamp-club#4411: a mark on the run's directory does not keep a peer's newer record", async () => {
  await withDirs4411(3, async (a, b, c) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    const NEW = "status: succeeded\nsteps: all of them finished\n";
    await seedFile(a, RUN_4411, "status: running\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const B = new OciCacheSyncService(mock, b);
    await B.pullChanged();
    await seedFile(a, RUN_4411, NEW);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();

    await B.markDirty({ relPath: "workflow-runs/wf" });
    await B.pullChanged();
    assertEquals(await Deno.readTextFile(join(b, RUN_4411)), NEW);
    await B.pushChanged();
    await new OciCacheSyncService(mock, c).pullChanged();
    assertEquals(await Deno.readTextFile(join(c, RUN_4411)), NEW);
  });
});

Deno.test({
  name:
    "swamp-club#4411: a local NotFound while writing is not mistaken for a missing remote object",
  // Windows refuses to remove a directory holding an open file.
  ignore: Deno.build.os === "windows",
  fn: async () => {
    await withDirs4411(1, async (cache) => {
      const mock = createMockOciClient();
      mock.storage.set(
        "data/x/run.yaml",
        new TextEncoder().encode(bytes4411(1000, "R")),
      );
      const { stalled, release } = stallDownload4411(mock, "data/x/run.yaml");
      const pull = new OciCacheSyncService(mock, cache).pullFile(
        "data/x/run.yaml",
      );
      await stalled;
      await Deno.remove(join(cache, "data/x"), { recursive: true });
      release();
      let failure: unknown;
      await pull.catch((err) => failure = err);
      assert(failure instanceof Error, "the pull reports the failure");
      assert(!(failure instanceof NotFoundError));
    });
  },
});

Deno.test("swamp-club#4411: a marked run record is kept over a legacy entry with no hash", async () => {
  await withDirs4411(1, async (cache) => {
    const mock = createMockOciClient();
    mock.storage.set(RUN_4411, new TextEncoder().encode("older"));
    mock.storage.set(
      ".datastore-index.json",
      encodeIndex({
        [RUN_4411]: {
          key: RUN_4411,
          size: 5,
          lastModified: new Date().toISOString(),
        },
      }),
    );
    await seedFile(cache, RUN_4411, "status: local-write\n");
    const service = new OciCacheSyncService(mock, cache);
    await service.markDirty({ relPath: RUN_4411 });
    await captureWarnings4411(async () => {
      await service.pullChanged();
    });
    assertEquals(
      await Deno.readTextFile(join(cache, RUN_4411)),
      "status: local-write\n",
    );
  });
});

Deno.test("swamp-club#4411: keeping a copy the bucket lags behind leaves no mark, so a peer's later update still arrives", async () => {
  await withDirs4411(3, async (a, b, c) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: one\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const lagging = new Map(mock.storage);
    await seedFile(a, RUN_4411, "status: two, which is longer\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const caughtUp = new Map(mock.storage);

    // The bucket still shows the earlier push, so the pull keeps this copy.
    mock.storage.clear();
    for (const [k, v] of lagging) mock.storage.set(k, v);
    const warnings = await captureWarnings4411(async () => {
      await new OciCacheSyncService(mock, a).pullChanged();
    });
    assertEquals(
      warnings.filter((w) => w.includes("Kept 1 local")).length,
      1,
      warnings.join("\n"),
    );
    const sidecar = JSON.parse(
      await Deno.readTextFile(join(a, ".datastore-sync-state.json")),
    );
    assert(!(sidecar.dirtyPaths ?? []).includes(RUN_4411), "no mark was added");

    // The bucket catches up, and a peer takes the record further.
    mock.storage.clear();
    for (const [k, v] of caughtUp) mock.storage.set(k, v);
    const peer = new OciCacheSyncService(mock, b);
    await peer.pullChanged();
    const PEER = "status: three, from a peer\n";
    await seedFile(b, RUN_4411, PEER);
    await peer.markDirty({ relPath: RUN_4411 });
    await peer.pushChanged();

    const again = new OciCacheSyncService(mock, a);
    await again.pullChanged();
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), PEER);
    await again.pushChanged();
    await new OciCacheSyncService(mock, c).pullChanged();
    assertEquals(await Deno.readTextFile(join(c, RUN_4411)), PEER);
  });
});

Deno.test("swamp-club#4411: after the warning's delete and pull, the bucket catching up replaces the file and the push sends nothing older", async () => {
  await withDirs4411(2, async (a, c) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    const ONE = "status: one\n";
    const TWO = "status: two, which is longer\n";
    await seedFile(a, RUN_4411, ONE);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const lagging = new Map(mock.storage);
    await seedFile(a, RUN_4411, TWO);
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const caughtUp = new Map(mock.storage);

    mock.storage.clear();
    for (const [k, v] of lagging) mock.storage.set(k, v);
    await captureWarnings4411(async () => {
      await new OciCacheSyncService(mock, a).pullChanged();
    });
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), TWO);

    // What the warning says to do.
    await Deno.remove(join(a, RUN_4411));
    await new OciCacheSyncService(mock, a).pullChanged();
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), ONE);

    // Through putObject, so each object's etag moves as a real write's does.
    for (const [k, v] of caughtUp) await mock.putObject(k, v);
    const later = new OciCacheSyncService(mock, a);
    const warnings = await captureWarnings4411(async () => {
      await later.pullChanged();
    });
    assertEquals(warnings.filter((w) => w.includes("Kept ")), []);
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), TWO);
    await later.markDirty();
    await later.pushChanged();
    await new OciCacheSyncService(mock, c).pullChanged();
    assertEquals(await Deno.readTextFile(join(c, RUN_4411)), TWO);
  });
});

Deno.test("swamp-club#4411: a model-lock pull that falls back to the whole index keeps a marked run record", async () => {
  await withDirs4411(1, async (a) => {
    const mock = createMockOciClient();
    const A = new OciCacheSyncService(mock, a);
    await seedFile(a, RUN_4411, "status: one\n");
    await A.markDirty({ relPath: RUN_4411 });
    await A.pushChanged();
    const NEW = "status: unpushed local write\n";
    await seedFile(a, RUN_4411, NEW);
    await A.markDirty({ relPath: RUN_4411 });
    await peerPush4411(mock);
    // This model has never been written, so it has no shard to read.
    await captureWarnings4411(async () => {
      await new OciCacheSyncService(mock, a).pullChanged({
        context: { models: [{ modelType: "@t/never", modelId: "written" }] },
      });
    });
    assertEquals(await Deno.readTextFile(join(a, RUN_4411)), NEW);
  });
});

// -- swamp-club#4583: overlapping dirty marks list each key once -------------
//
// Core marks a data-name directory together with paths under it (a version
// directory, `latest`) in the same command. A scoped push used to walk each
// mark on its own and list every key under both, so each file went up twice
// and each removed key was deleted twice in one concurrent batch. No
// conformance helper covers which keys a push walk sends, so these assert on
// the mock's requests directly.

const NAME_4583 = "data/@scratch/dropper/id/main";
const KEYS_4583 = [
  `${NAME_4583}/13/raw`,
  `${NAME_4583}/13/metadata.yaml`,
  `${NAME_4583}/latest`,
];

async function seedName4583(cachePath: string): Promise<void> {
  await seedFile(cachePath, KEYS_4583[0], "raw\n");
  await seedFile(cachePath, KEYS_4583[1], "meta\n");
  await seedFile(cachePath, KEYS_4583[2], "13\n");
}

/** Marks the data name, its version directory and `latest`, as core does. */
async function markOverlapping4583(
  service: OciCacheSyncService,
): Promise<void> {
  await service.markDirty({ relPath: NAME_4583 });
  await service.markDirty({ relPath: `${NAME_4583}/13` });
  await service.markDirty({ relPath: `${NAME_4583}/latest` });
}

function counts4583(keys: string[]): Record<string, number> {
  const out: Record<string, number> = {};
  for (const key of keys) {
    if (key.startsWith("data/")) out[key] = (out[key] ?? 0) + 1;
  }
  return out;
}

const ONCE_4583 = Object.fromEntries(KEYS_4583.map((k) => [k, 1]));

for (const mode of ["pushChanged", "preparePush"] as const) {
  Deno.test(`swamp-club#4583: ${mode} uploads each file under overlapping marks once`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4583-up-" });
    try {
      const mock = createMockOciClient();
      const service = new OciCacheSyncService(mock, cachePath);
      await seedName4583(cachePath);
      await markOverlapping4583(service);
      if (mode === "pushChanged") {
        await service.pushChanged();
      } else {
        await service.commitPush(await service.preparePush());
      }
      assertEquals(counts4583(mock.puts.map((p) => p.key)), ONCE_4583);
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });

  Deno.test(`swamp-club#4583: ${mode} deletes each removed key under overlapping marks once`, async () => {
    const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4583-del-" });
    try {
      const mock = createMockOciClient();
      const service = new OciCacheSyncService(mock, cachePath);
      await seedName4583(cachePath);
      await service.markDirty({ relPath: NAME_4583 });
      await service.pushChanged();

      await Deno.remove(join(cachePath, NAME_4583), { recursive: true });
      await markOverlapping4583(service);
      mock.deletes.length = 0;
      if (mode === "pushChanged") {
        await service.pushChanged();
      } else {
        await service.commitPush(await service.preparePush());
      }
      assertEquals(counts4583(mock.deletes), ONCE_4583);
      for (const key of KEYS_4583) {
        assertEquals(mock.storage.has(key), false, `${key} must be gone`);
        assertEquals(
          key in (privateState(service).index?.entries ?? {}),
          false,
          `${key} must leave the index`,
        );
      }
    } finally {
      await Deno.remove(cachePath, { recursive: true });
    }
  });
}

Deno.test("swamp-club#4583: a file checked under one mark is neither re-sent nor deleted by an overlapping directory mark", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-4583-keep-" });
  try {
    const mock = createMockOciClient();
    const service = new OciCacheSyncService(mock, cachePath);
    await seedName4583(cachePath);
    await service.markDirty({ relPath: NAME_4583 });
    await service.pushChanged();

    // The version directory goes; `latest` is rewritten. `latest` is marked
    // first, so the directory mark walks a file already checked under it.
    await Deno.remove(join(cachePath, NAME_4583, "13"), { recursive: true });
    await seedFile(cachePath, KEYS_4583[2], "14\n");
    await service.markDirty({ relPath: KEYS_4583[2] });
    await service.markDirty({ relPath: NAME_4583 });
    await service.markDirty({ relPath: `${NAME_4583}/13` });
    mock.puts.length = 0;
    mock.deletes.length = 0;
    await service.pushChanged();

    assertEquals(counts4583(mock.puts.map((p) => p.key)), {
      [KEYS_4583[2]]: 1,
    });
    assertEquals(counts4583(mock.deletes), {
      [KEYS_4583[0]]: 1,
      [KEYS_4583[1]]: 1,
    });
    assertEquals(
      new TextDecoder().decode(mock.storage.get(KEYS_4583[2])),
      "14\n",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

// -- swamp-club#2349: a shard _meta.json lists but the bucket lacks ----------

const TS_2349 = "2026-12-07T00:00:00.000Z";
const ENTRIES_2349 = {
  "data/t1/m1/d1/1/raw": {
    key: "data/t1/m1/d1/1/raw",
    size: 4,
    lastModified: TS_2349,
  },
  "data/t2/m2/d2/1/raw": {
    key: "data/t2/m2/d2/1/raw",
    size: 4,
    lastModified: TS_2349,
  },
};
const SHARD_A_2349 = OciCacheSyncService.partitionKeyFromPath(
  "data/t1/m1/d1/1/raw",
)!;
const SHARD_B_2349 = OciCacheSyncService.partitionKeyFromPath(
  "data/t2/m2/d2/1/raw",
)!;
const objectKey2349 = (partition: string) => `_index/${partition}.json`;

function seed2349(mock: ReturnType<typeof createMockOciClient>): Uint8Array {
  seedV2Repo(mock, ENTRIES_2349, 7);
  for (const rel of Object.keys(ENTRIES_2349)) {
    mock.storage.set(rel, new TextEncoder().encode("aaa\n"));
  }
  return mock.storage.get("_index/_meta.json")!;
}

async function with2349(
  fn: (
    mock: ReturnType<typeof createMockOciClient>,
    cachePath: string,
    meta: Uint8Array,
  ) => Promise<void>,
): Promise<void> {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2349-" });
  try {
    const mock = createMockOciClient();
    const meta = seed2349(mock);
    await fn(mock, cachePath, meta);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
}

async function filesUnder2349(dir: string): Promise<string[]> {
  const out: string[] = [];
  for await (const entry of Deno.readDir(dir)) {
    const path = join(dir, entry.name);
    if (entry.isDirectory) out.push(...await filesUnder2349(path));
    else out.push(path);
  }
  return out;
}

/** writes the bucket changed: puts and deletes, reads aside */
function bucketWrites(mock: ReturnType<typeof createMockOciClient>): string[] {
  return [
    ...mock.puts.map((p) => `PUT ${p.key}`),
    ...mock.deletes.map((k) => `DELETE ${k}`),
  ];
}

Deno.test("swamp-club#2349: a whole-index pull refuses with every missing listed shard named", async () => {
  await with2349(async (mock, cachePath) => {
    mock.storage.delete(`_index/${SHARD_A_2349}.json`);
    mock.storage.delete(`_index/${SHARD_B_2349}.json`);
    const service = new OciCacheSyncService(mock, cachePath);
    const error = await assertRejects(
      () => service.pullChanged(),
      IndexShardMissingError,
    );
    assertEquals(error.code, "index_shard_missing");
    assertEquals(
      error.missing,
      [SHARD_A_2349, SHARD_B_2349].map(objectKey2349).sort(),
    );
    assertEquals(error.commitSeq, 7);
    assertEquals(error.message.includes("migrate-index':"), true);
  });
});

Deno.test("swamp-club#2349: a push into a lost shard refuses at its dirty-shard read and writes no index object", async () => {
  await with2349(async (mock, cachePath) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    mock.storage.delete(`_index/${SHARD_A_2349}.json`);
    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "new\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    mock.puts.length = 0;
    await assertRejects(() => service.pushChanged(), IndexShardMissingError);
    assertEquals(
      mock.puts.filter((p) => p.key.startsWith("_index/")).map((p) => p.key),
      [],
    );
    assertEquals(mock.storage.has(`_index/${SHARD_A_2349}.json`), false);
  });
});

Deno.test("swamp-club#2349: a shard lost between reading the index and committing is not recreated, unlisted or re-sequenced", async () => {
  await with2349(async (mock, cachePath, meta) => {
    const service = new OciCacheSyncService(mock, cachePath);
    await service.pullChanged();
    await seedFile(cachePath, "data/t1/m1/d1/2/raw", "new\n");
    await service.markDirty({ relPath: "data/t1/m1/d1/2/raw" });
    // the shard goes once the push has read it, before the commit does
    const shardKey = `_index/${SHARD_A_2349}.json`;
    const getObject = mock.getObject.bind(mock);
    let reads = 0;
    mock.getObject = (key: string, signal?: AbortSignal) => {
      if (key === shardKey && ++reads === 1) {
        return getObject(key, signal).finally(() =>
          mock.storage.delete(shardKey)
        );
      }
      return getObject(key, signal);
    };
    mock.puts.length = 0;
    await assertRejects(() => service.pushChanged(), IndexShardMissingError);
    assertEquals(mock.storage.has(shardKey), false, "not recreated");
    // byte-identical: still listed, and commitSeq not bumped for nothing
    assertEquals(mock.storage.get("_index/_meta.json"), meta);
  });
});

Deno.test("swamp-club#2349: migrate-index refuses before writing when a listed shard is lost", async () => {
  await with2349(async (mock, cachePath, meta) => {
    mock.storage.delete(`_index/${SHARD_A_2349}.json`);
    const service = new OciCacheSyncService(mock, cachePath);
    const error = await assertRejects(
      () => service.migrateMonolithToShards(),
      IndexShardMissingError,
    );
    assertEquals(error.missing, [objectKey2349(SHARD_A_2349)]);
    assertEquals(bucketWrites(mock), []);
    assertEquals(mock.storage.get("_index/_meta.json"), meta);
  });
});

Deno.test("swamp-club#2349: migrate-index with every listed shard lost refuses rather than reach discovery", async () => {
  await with2349(async (mock, cachePath, meta) => {
    mock.storage.delete(`_index/${SHARD_A_2349}.json`);
    mock.storage.delete(`_index/${SHARD_B_2349}.json`);
    const service = new OciCacheSyncService(mock, cachePath);
    const error = await assertRejects(
      () => service.migrateMonolithToShards(),
      IndexShardMissingError,
    );
    assertEquals(
      error.missing,
      [SHARD_A_2349, SHARD_B_2349].map(objectKey2349).sort(),
    );
    assertEquals(bucketWrites(mock), []);
    assertEquals(mock.storage.has(".datastore-index.json"), false);
    assertEquals(mock.storage.get("_index/_meta.json"), meta);
  });
});

Deno.test("swamp-club#2349: contamination repair refuses on a lost shard of its own before any write", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2349-ns-" });
  try {
    const mock = createMockOciClient();
    const enc = (s: string) => new TextEncoder().encode(s);
    const own = OciCacheSyncService.partitionKeyFromPath(
      "data/t1/m1/d1/1/raw",
    )!;
    const meta = enc(
      JSON.stringify({ version: 2, partitions: [own], commitSeq: 4 }),
    );
    mock.storage.set("dwh-infra/_index/_meta.json", meta);
    mock.storage.set("dwh-infra/data/t1/m1/d1/1/raw", enc("own"));
    mock.storage.set("dwh-infra/.namespace.json", enc("{}"));
    mock.storage.set("asdlc/.namespace.json", enc("{}"));
    mock.storage.set("dwh-infra/asdlc/data/@model/file.yaml", enc("foreign"));
    const service = new OciCacheSyncService(mock, cachePath);
    const error = await assertRejects(
      () =>
        service.repairNamespaceContamination({
          namespace: "dwh-infra",
          dryRun: false,
        }),
      IndexShardMissingError,
    );
    assertEquals(error.missing, [`dwh-infra/_index/${own}.json`]);
    assertEquals(bucketWrites(mock), []);
    assert(mock.storage.has("dwh-infra/asdlc/data/@model/file.yaml"));
    assertEquals(mock.storage.get("dwh-infra/_index/_meta.json"), meta);
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("swamp-club#2349: readListedShards names every lost shard and writes nothing", async () => {
  await with2349(async (mock, cachePath) => {
    mock.storage.delete(`_index/${SHARD_A_2349}.json`);
    mock.storage.delete(`_index/${SHARD_B_2349}.json`);
    const service = new OciCacheSyncService(mock, cachePath) as unknown as {
      readListedShards(
        meta: { version: 2; partitions: string[]; commitSeq: number },
      ): Promise<unknown>;
    };
    const error = await assertRejects(
      () =>
        service.readListedShards({
          version: 2,
          partitions: [SHARD_A_2349, SHARD_B_2349].sort(),
          commitSeq: 7,
        }),
      IndexShardMissingError,
    );
    assertEquals(
      error.missing,
      [SHARD_A_2349, SHARD_B_2349].map(objectKey2349).sort(),
    );
    assertEquals(bucketWrites(mock), []);
    assertEquals(await filesUnder2349(cachePath), [], "no local cache write");
  });
});

Deno.test("swamp-club#2349: a scoped pull reads a lost outputs shard of its own model as empty, warns once, and succeeds", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "ocisync-2349-own-" });
  try {
    const mock = createMockOciClient();
    const outputs = "outputs/t1/m1/result.json";
    const entries = {
      ...ENTRIES_2349,
      [outputs]: { key: outputs, size: 4, lastModified: TS_2349 },
    };
    seedV2Repo(mock, entries, 9);
    for (const rel of Object.keys(entries)) {
      mock.storage.set(rel, new TextEncoder().encode("aaa\n"));
    }
    const lost = OciCacheSyncService.partitionKeyFromPath(outputs)!;
    assertEquals(lost, "outputs--t1--m1");
    mock.storage.delete(objectKey2349(lost));
    const service = new OciCacheSyncService(mock, cachePath);
    const scoped = {
      context: { models: [{ modelType: "t1", modelId: "m1" }] },
    };
    const warnings: string[] = [];
    const warn = console.warn;
    console.warn = (...args: unknown[]) => warnings.push(args.join(" "));
    try {
      await service.pullChanged(scoped);
      await service.pullChanged(scoped);
    } finally {
      console.warn = warn;
    }
    assertEquals(
      warnings.filter((w) => w.includes(objectKey2349(lost))).length,
      1,
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});

Deno.test("fetchContent: a migration read keeps its pass for its own nonce only, briefly, and never keeps a refusal", async () => {
  const cachePath = await Deno.makeTempDir({ prefix: "nonce-pass-" });
  try {
    const mock = createMockOciClient();
    mock.storage.set(
      "_control/datastore-format",
      new TextEncoder().encode(JSON.stringify({
        format: 2,
        minReaderFormat: 1000,
        migrating: { startedAt: "2026-12-08T00:00:00Z", nonce: "n1" },
      })),
    );
    mock.storage.set("data/m/x/1/raw", new TextEncoder().encode("bytes"));
    let clock = 1_000_000;
    const service = new OciCacheSyncService(mock, cachePath, {
      now: () => clock,
    });
    const markerReads = () => mock.markerReads.length;
    for (let i = 0; i < 5; i++) {
      await service.fetchContent("data/m/x/1/raw", { migrationNonce: "n1" });
    }
    assertEquals(markerReads(), 1, "one marker read for many fetches");
    clock += MIGRATION_READ_PASS_MS - 1;
    await service.fetchContent("data/m/x/1/raw", { migrationNonce: "n1" });
    assertEquals(markerReads(), 1, "still within the window");
    clock += 1;
    await service.fetchContent("data/m/x/1/raw", { migrationNonce: "n1" });
    assertEquals(markerReads(), 2, "re-read once the window passes");
    for (let i = 0; i < 2; i++) {
      await assertRejects(
        () => service.fetchContent("data/m/x/1/raw", { migrationNonce: "n2" }),
        Error,
        "being migrated",
      );
    }
    assertEquals(
      markerReads(),
      4,
      "another nonce reads, and a refusal is not kept",
    );
  } finally {
    await Deno.remove(cachePath, { recursive: true });
  }
});
