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

/**
 * `storage/1` chunk storage for v3 datastores (swamp-club#3492): immutable,
 * content-addressed chunks at
 * `<prefix>/_blobs/<namespace>/sha256/<first two hex>/<sha256>`.
 *
 * - A put is one PutObject, never a multipart upload: chunks are at most
 *   {@link MAX_CHUNK_BYTES}. OCI commits a PutObject whole or not at all, so
 *   a reader never sees a partial chunk, and an aborted put leaves no object
 *   and no multipart upload behind. Each
 *   attempt's deadline is the configured request timeout plus the chunk at
 *   256 KiB/s (`UPLOAD_FLOOR_BYTES_PER_SEC`), so a slow link can still carry a
 *   16 MiB chunk (swamp-club#4557).
 * - A put uploads the caller's buffer as is, without a copy: the caller must
 *   not change it until the put settles.
 * - `has` is tuned for price; see {@link LIST_THRESHOLD}.
 * - No `touch`: OCI has no way to refresh an object's modification time
 *   without writing it again, so the capability is off and swamp re-puts a
 *   chunk it wants to keep instead.
 * - `lastModified` is always the server's `timeModified`.
 */

import type {
  DatastoreStorage,
  StorageCapabilities,
  StoredChunk,
} from "./interfaces.ts";
import {
  confirmOciKeyMissing,
  NotFoundError,
  type OciClient,
} from "./oci_client.ts";
import { retryWithBackoff } from "./oci_cache_sync.ts";

/**
 * Swamp cuts chunks of `min(16 MiB, maxChunkBytes)`, so 16 MiB is the
 * largest useful value, and a single PutObject (up to 50 GiB) carries it.
 */
export const MAX_CHUNK_BYTES = 16 * 1024 * 1024;

/**
 * `has` lists a shard instead of reading each hash's metadata once the batch
 * holds at least this many hashes for that shard. OCI prices every request
 * alike (no list/read classes), so a listing, one request per 1,000 chunks
 * the shard holds, is the cheaper and faster choice from two hashes on.
 */
export const LIST_THRESHOLD = 2;

/** Requests in flight at once for `has`. */
export const REQUEST_CONCURRENCY = 16;

const SHA256_RE = /^[0-9a-f]{64}$/;

function assertNamespace(namespace: string): void {
  if (
    namespace === "" || namespace === "." || namespace === ".." ||
    namespace.includes("/") || namespace.includes("\\")
  ) {
    throw new Error(
      `storage namespace must be a single path segment, got ${
        JSON.stringify(namespace)
      }`,
    );
  }
}

function assertSha256(sha256: string): void {
  if (!SHA256_RE.test(sha256)) {
    throw new Error(
      `storage sha256 must be 64 lowercase hex characters, got ${
        JSON.stringify(sha256)
      }`,
    );
  }
}

function namespacePrefix(namespace: string): string {
  return `_blobs/${namespace}/sha256/`;
}

function shardPrefix(namespace: string, shard: string): string {
  return `${namespacePrefix(namespace)}${shard}/`;
}

function chunkKey(namespace: string, sha256: string): string {
  return `${shardPrefix(namespace, sha256.slice(0, 2))}${sha256}`;
}

/**
 * Runs `fn` over `items`, at most `limit` at once. Stops handing out work on
 * abort or once any call fails, so a failed batch sends no further requests
 * beyond those already in flight.
 */
export async function forEachBounded<T>(
  items: readonly T[],
  limit: number,
  signal: AbortSignal,
  fn: (item: T) => Promise<void>,
): Promise<void> {
  let next = 0;
  let failed = false;
  const worker = async () => {
    while (!failed && next < items.length) {
      signal.throwIfAborted();
      const item = items[next++];
      try {
        await fn(item);
      } catch (error) {
        failed = true;
        throw error;
      }
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, worker),
  );
}

export class OciChunkStorage implements DatastoreStorage {
  readonly contract = "storage/1" as const;

  constructor(private readonly oci: OciClient) {}

  capabilities(): StorageCapabilities {
    return { maxChunkBytes: MAX_CHUNK_BYTES, touch: false };
  }

  async has(
    namespace: string,
    hashes: readonly string[],
    signal: AbortSignal,
  ): Promise<Set<string>> {
    signal.throwIfAborted();
    assertNamespace(namespace);
    const byShard = new Map<string, Set<string>>();
    for (const sha256 of hashes) {
      assertSha256(sha256);
      const shard = sha256.slice(0, 2);
      let set = byShard.get(shard);
      if (!set) byShard.set(shard, set = new Set());
      set.add(sha256);
    }

    const found = new Set<string>();
    const listShards: string[] = [];
    const heads: string[] = [];
    for (const [shard, set] of byShard) {
      if (set.size >= LIST_THRESHOLD) listShards.push(shard);
      else heads.push(...set);
    }

    await forEachBounded(
      listShards,
      REQUEST_CONCURRENCY,
      signal,
      async (shard) => {
        const wanted = byShard.get(shard)!;
        for await (const chunk of this.listPrefix(namespace, shard, signal)) {
          if (wanted.has(chunk.sha256)) found.add(chunk.sha256);
        }
      },
    );

    let ambiguous: { key: string; cause: unknown } | undefined;
    await forEachBounded(heads, REQUEST_CONCURRENCY, signal, async (sha256) => {
      const key = chunkKey(namespace, sha256);
      // getMetadata reads a 404 as absent and rejects on anything else.
      const meta = await retryWithBackoff(
        () => this.oci.getMetadata(key, signal),
        { signal },
      );
      if (meta.exists) {
        found.add(sha256);
      } else {
        // OCI answers 404 for a missing bucket too; one listing settles that
        // for the whole call.
        ambiguous ??= {
          key,
          cause: new Error(`OCI answered 404 for the metadata of ${key}`),
        };
      }
    });
    if (ambiguous) {
      await confirmOciKeyMissing(
        this.oci,
        ambiguous.key,
        ambiguous.cause,
        signal,
      );
    }
    return found;
  }

  async put(
    namespace: string,
    sha256: string,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    signal.throwIfAborted();
    assertNamespace(namespace);
    assertSha256(sha256);
    if (bytes.byteLength > MAX_CHUNK_BYTES) {
      throw new Error(
        `storage chunk of ${bytes.byteLength} bytes exceeds maxChunkBytes ` +
          `(${MAX_CHUNK_BYTES})`,
      );
    }
    // No copy of the body: the caller holds the buffer still until the put
    // settles, and a copy would double the memory held during uploads.
    await retryWithBackoff(
      () =>
        this.oci.putObject(chunkKey(namespace, sha256), bytes, signal, {
          timeoutScalesWithBody: true,
        }),
      { signal },
    );
  }

  async get(
    namespace: string,
    sha256: string,
    signal: AbortSignal,
  ): Promise<Uint8Array | null> {
    signal.throwIfAborted();
    assertNamespace(namespace);
    assertSha256(sha256);
    const key = chunkKey(namespace, sha256);
    try {
      const { data } = await retryWithBackoff(
        () => this.oci.getObject(key, signal),
        { signal },
      );
      return data;
    } catch (error) {
      if (signal.aborted || !(error instanceof NotFoundError)) throw error;
      await confirmOciKeyMissing(this.oci, key, error, signal);
      return null;
    }
  }

  list(namespace: string, signal: AbortSignal): AsyncIterable<StoredChunk> {
    assertNamespace(namespace);
    return this.listPrefix(namespace, undefined, signal);
  }

  async delete(
    namespace: string,
    sha256: string,
    signal: AbortSignal,
  ): Promise<void> {
    signal.throwIfAborted();
    assertNamespace(namespace);
    assertSha256(sha256);
    await retryWithBackoff(
      () =>
        this.oci.deleteObject(chunkKey(namespace, sha256), undefined, signal),
      { signal },
    );
  }

  /**
   * The chunks under the namespace, or one shard of it, page by page. Keys
   * that are not a well-formed chunk in its own shard are skipped.
   */
  private async *listPrefix(
    namespace: string,
    shard: string | undefined,
    signal: AbortSignal,
  ): AsyncGenerator<StoredChunk> {
    const base = namespacePrefix(namespace);
    const prefix = shard === undefined ? base : shardPrefix(namespace, shard);
    let token: string | undefined;
    do {
      signal.throwIfAborted();
      const page = await retryWithBackoff(
        () => this.oci.listObjects(prefix, token, signal),
        { signal },
      );
      for (const entry of page.entries) {
        const rest = entry.key.slice(base.length);
        const slash = rest.indexOf("/");
        const sha256 = rest.slice(slash + 1);
        if (
          !SHA256_RE.test(sha256) || rest.slice(0, slash) !== sha256.slice(0, 2)
        ) continue;
        if (!entry.updated) continue;
        yield { sha256, lastModified: entry.updated };
      }
      token = page.truncated ? page.pageToken : undefined;
    } while (token);
  }
}
