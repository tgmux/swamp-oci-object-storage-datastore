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

/**
 * OCI cache sync service.
 *
 * Maintains a local cache directory and syncs with OCI:
 * - pullChanged(): pulls only new/modified files from OCI
 * - pushChanged(): pushes only new/modified files to OCI
 *
 * Tracks metadata in `.datastore-index.json` to avoid unnecessary transfers.
 * A `.datastore-sync-state.json` sidecar records the remote index's OCI
 * `etag` at the last verified-clean sync so zero-diff syncs can
 * short-circuit to a single HEAD on the next call.
 */

import { dirname, join, normalize, relative } from "jsr:@std/path@1";
import { ensureDir } from "jsr:@std/fs@1";
import { SpanStatusCode, trace } from "npm:@opentelemetry/api@1.9.0";
import { Attr, getTracer } from "./tracing.ts";
import type {
  CatalogExportEntry,
  CatalogExportRow,
  ControlPlaneCandidate,
  ControlPlaneEntry,
  ControlPlaneSnapshot,
  ControlPlaneSnapshotOptions,
  ControlPlaneStore,
  DatastoreSyncOptions,
  DatastoreSyncService,
  LocalSyncState,
  NamespaceContaminationSummary,
  PushManifest,
  RemoteIndexEntry,
  RemoteIndexOptions,
  RemoteIndexSnapshot,
  RemoteObjectState,
  RepairNamespaceContaminationOptions,
  RepairUnpushedFilesOptions,
  SyncCapabilities,
  UnpushedFilesSummary,
} from "./interfaces.ts";
import {
  confirmOciKeyMissing,
  NotFoundError,
  OciOperationError,
} from "./oci_client.ts";
import type { OciClient } from "./oci_client.ts";
import { atomicWriteStream, atomicWriteTextFile } from "./atomic_write.ts";
import {
  cacheRelativeKey,
  isWithinDir,
  resolveWithinDir,
  toKeyPath,
} from "./path_containment.ts";
import {
  assertSyncableDatastoreFormat,
  DATASTORE_FORMAT_MARKER_KEY,
  DatastoreFormatGate,
} from "./oci_format_guard.ts";

/**
 * Validates that a relative path resolves within the cache directory.
 * Prevents path traversal attacks from malicious OCI object names.
 */
function assertSafePath(cachePath: string, relativePath: string): string {
  return resolveWithinDir(cachePath, relativePath);
}

/**
 * Filename of the sync-state sidecar used by the fast-path short-circuit
 * in `pullChanged` / `pushChanged`. Lives inside the cache directory and
 * is listed in `isInternalCacheFile` so the walker never uploads it.
 */
const SYNC_STATE_FILE = ".datastore-sync-state.json";

/**
 * Filename of this copy's own mtime record: for each file, the mtime, size
 * and sha256 it had when this copy last wrote or verified it. The index's
 * `localMtime` is whichever machine pushed last, so only this record may
 * vouch that a local file is unchanged (swamp-club#3546). Local-only,
 * listed in `isInternalCacheFile`.
 */
const OWN_MTIMES_FILE = ".datastore-local-mtimes.json";

/**
 * Filename of the peer-deleted record: keys a sync dropped from the
 * last-synced index while a regular file stayed at the path, so that copy is
 * not mistaken for one the remote never received (swamp-club#4112). Local-only,
 * listed in `isInternalCacheFile`.
 */
const PEER_DELETED_FILE = ".datastore-peer-deleted.json";

/**
 * Local shard cache: each index shard as this copy last downloaded it, with
 * the etag it was read at, so a whole-index read downloads only the
 * shards whose etag moved (swamp-club#2998). It sits under `_index/`,
 * which `isInternalCacheFile` keeps out of push and pull. Local-only.
 */
const SHARD_CACHE_DIR = ["_index", "_local"] as const;

/** One file of the local shard cache. */
interface CachedShard {
  version: 1;
  etag: string;
  entries: Record<string, IndexEntry>;
}

/**
 * One path segment of the local shard cache, for a partition key or a
 * namespace. `*` is escaped too, since Windows refuses it in file names.
 */
function shardCacheSegment(name: string): string {
  return encodeURIComponent(name).replaceAll("*", "%2A");
}

/** Object metadata key holding the sha256 `repairUnpushedFiles` uploaded. */
const SHA256_METADATA_KEY = "sha256";

/** Most paths a `repairUnpushedFiles` summary lists per category. */
const REPAIR_SAMPLE_LIMIT = 20;

/** One file's entry in the own mtime record. */
interface OwnMtimeRecord {
  mtime: string;
  size: number;
  sha256?: string;
  /** the etag a whole download at the entry's own key returned */
  readVersion?: string;
  /**
   * For run records: hashes this copy held before `sha256`, oldest first. A
   * remote showing one of them is behind this copy (swamp-club#4411).
   */
  held?: string[];
}

/** Most earlier hashes one run record's own record keeps. */
const OWN_HISTORY_LIMIT = 32;

/** The own mtime record's entries, dropping any it cannot trust. */
function parseOwnMtimes(parsed: unknown): Map<string, OwnMtimeRecord> {
  const records = new Map<string, OwnMtimeRecord>();
  const file = parsed as { version?: unknown; files?: unknown } | null;
  if (file?.version !== 1 || !file.files) return records;
  for (const [rel, r] of Object.entries(file.files)) {
    const rec = r as OwnMtimeRecord;
    if (typeof rec?.mtime !== "string" || typeof rec.size !== "number") {
      continue;
    }
    if (
      rec.held !== undefined &&
      !(Array.isArray(rec.held) &&
        rec.held.every((h) => typeof h === "string"))
    ) {
      delete rec.held;
    }
    if (rec.readVersion !== undefined && typeof rec.readVersion !== "string") {
      delete rec.readVersion;
    }
    records.set(rel, rec);
  }
  return records;
}

/** The file's stat, or null when it is not there. */
async function statOrNull(path: string): Promise<Deno.FileInfo | null> {
  try {
    return await Deno.stat(path);
  } catch (err) {
    if (err instanceof Deno.errors.NotFound) return null;
    throw err;
  }
}

/** A run record's cache-relative prefix. */
const RUN_RECORD_PREFIX = "workflow-runs/";

/** Another process's view of this cache, read for one pull. */
interface PullGuardState {
  marks: ReadonlySet<string>;
  own: ReadonlyMap<string, OwnMtimeRecord>;
}

/** The hashes a run record has held once it holds `sha256`. */
function heldAfter(
  prior: OwnMtimeRecord | undefined,
  sha256: string | undefined,
): string[] {
  const held = [...(prior?.held ?? [])];
  if (prior?.sha256 && !held.includes(prior.sha256)) held.push(prior.sha256);
  return held.filter((h) => h !== sha256).slice(-OWN_HISTORY_LIMIT);
}

/** Whether two stats, either possibly of no file, show the same file. */
function sameLocalFile(
  a: Deno.FileInfo | null,
  b: Deno.FileInfo | null,
): boolean {
  if (a === null || b === null) return a === b;
  return a.size === b.size && a.mtime?.getTime() === b.mtime?.getTime() &&
    (a.ino === null || b.ino === null || a.ino === b.ino);
}

/**
 * Returns true for files that live inside the cache directory but must
 * NOT cross the sync boundary in either direction (push or pull).
 *
 * Excluded patterns:
 * - `.datastore-index.json` — the remote index manifest itself; pulled
 *   and pushed via dedicated code paths, never as a walked payload.
 * - `.push-queue.json` — local push-queue scratch file.
 * - `.datastore.lock` — distributed lock file; managed by the lock
 *   subsystem, must never be uploaded as data.
 * - `.datastore-sync-state.json` — fast-path sidecar recording the
 *   last-verified remote index etag and the local-dirty flag.
 *   Never uploaded: its contents are per-machine state.
 * - `.datastore-local-mtimes.json` — this copy's own mtime record, which
 *   vouches that a local file is unchanged. Per-machine state.
 * - `.datastore-peer-deleted.json` — keys a sync dropped while the file
 *   stayed, which a repair must not upload. Per-machine state.
 * - `_index/`, `_control/`, `_blobs/` and `_litestream/` — the shard
 *   index, the control plane, `storage/1` chunks and the v3 Litestream
 *   replicas, each reached through its own code path, never the file sync.
 * - basename `_catalog.db` and anything starting with `_catalog.db-`
 *   (the SQLite WAL/SHM/journal sidecars) — the local-only data catalog
 *   store. It is deliberately colocated with the data tier so it can
 *   be rebuilt from whatever the local cache holds, but the database
 *   itself is per-machine state and must never leak to the shared
 *   bucket. See swamp-club issue #29 for the bug this exclusion fixes:
 *   without it, `swamp datastore sync --push` would walk `_catalog.db*`
 *   into `toPush`, SQLite would rewrite the WAL mid-upload, and the
 *   push would fail on `_catalog.db-wal`.
 * - basename `.lock` at any depth — per-target FileLock files written
 *   by the data tier's lock subsystem (e.g.
 *   `data/<kind>/<type>/<id>/.lock`). The lock subsystem creates and
 *   deletes these directly via OCI Insert/Delete; they must not flow
 *   through cache sync because (a) the bucket listing in
 *   `discoverIndexFromBucket` would otherwise capture transient
 *   `.lock` files into the synthesized index, leaving the index
 *   referencing objects the lock subsystem deletes on release, and
 *   (b) a fresh reader hydrating from that stale index would 404 on
 *   the missing `.lock` and abort `datastore setup`.
 * - basename `.<uuid>.tmp` at any depth — the temp file an atomic write
 *   (swamp core's, and this extension's `atomicWriteTextFile`) creates
 *   beside its target and renames over it. It exists only for the length
 *   of one write, so a push that walks it uploads half-written bytes or
 *   fails when the rename takes it away (swamp-club #3860).
 *
 * Exported for unit tests; not part of the public extension API.
 */
/**
 * Returns true when the first path segment of `rel` is in `namespaceDirs`.
 * Used by pushChanged/preparePush to skip files inside nested or foreign
 * namespace directories that should never cross the sync boundary.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isInsideNamespaceDir(
  rel: string,
  namespaceDirs: ReadonlySet<string>,
): boolean {
  if (namespaceDirs.size === 0) return false;
  const slash = rel.indexOf("/");
  const firstSeg = slash === -1 ? rel : rel.substring(0, slash);
  return namespaceDirs.has(firstSeg);
}

/**
 * Scans the cache root for immediate child directories that contain a
 * `.namespace.json` marker file. Returns a Set of directory names to
 * exclude from the push walk.
 */
async function detectNamespaceDirs(
  cachePath: string,
  boundNamespace?: string,
): Promise<Set<string>> {
  const namespaceDirs = new Set<string>();
  try {
    for await (const entry of Deno.readDir(cachePath)) {
      if (!entry.isDirectory) continue;
      if (entry.name === boundNamespace) continue;
      try {
        await Deno.stat(join(cachePath, entry.name, ".namespace.json"));
        namespaceDirs.add(entry.name);
      } catch {
        // No .namespace.json — not a namespace directory
      }
    }
  } catch {
    // Cache directory may not exist yet
  }
  return namespaceDirs;
}

/**
 * Objects the same listing holds that no index entry names: read-only, and
 * never the sync's own files or, at the root, another namespace's directory.
 */
function unindexedObjects(
  listing: readonly { key: string; size: number }[],
  joined: readonly { objectKey: string }[],
  nsPrefix: string,
  ns: string | undefined,
): { relPath: string; objectKey: string; size: number }[] {
  const named = new Set(joined.map((entry) => entry.objectKey));
  const namespaceDirs = new Set(
    ns === undefined
      ? listing.filter((o) => o.key.endsWith("/.namespace.json"))
        .map((o) => o.key.slice(0, o.key.indexOf("/")))
      : [],
  );
  const found: { relPath: string; objectKey: string; size: number }[] = [];
  for (const o of listing) {
    if (named.has(o.key) || !o.key.startsWith(nsPrefix)) continue;
    const relPath = o.key.slice(nsPrefix.length);
    if (isInternalCacheFile(relPath)) continue;
    const dir = relPath.slice(0, Math.max(relPath.indexOf("/"), 0));
    if (namespaceDirs.has(dir)) continue;
    found.push({ relPath, objectKey: o.key, size: o.size });
  }
  return found.sort((a, b) => a.relPath < b.relPath ? -1 : 1);
}

export function isInternalCacheFile(rel: string): boolean {
  if (
    rel === ".datastore-index.json" || rel === ".push-queue.json" ||
    rel === ".datastore.lock" || rel === SYNC_STATE_FILE ||
    rel === OWN_MTIMES_FILE || rel === PEER_DELETED_FILE
  ) {
    return true;
  }
  if (rel === "_index" || rel.startsWith("_index/")) return true;
  if (rel === "_control" || rel.startsWith("_control/")) return true;
  // storage/1 chunks, reached through storage(), never the file sync
  // (swamp-club#3492).
  if (rel === "_blobs" || rel.startsWith("_blobs/")) return true;
  // Litestream's v3 replicas, never files to sync (swamp-club#3549).
  if (rel === "_litestream" || rel.startsWith("_litestream/")) return true;
  const base = rel.split("/").pop() ?? "";
  if (base === ".lock" || base === ".namespace.json") return true;
  if (ATOMIC_WRITE_TEMP_FILE.test(base)) return true;
  return base === "_catalog.db" || base.startsWith("_catalog.db-");
}

/**
 * Basename of an atomic write's temp file: `.<uuid>.tmp`. The same pattern
 * as swamp core's `TEMP_FILE` in
 * `src/infrastructure/persistence/fs_datastore_storage.ts`.
 */
const ATOMIC_WRITE_TEMP_FILE =
  /^\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.tmp$/;

/**
 * Returns true for the bucket-relative control-plane keys that belong to
 * the whole datastore rather than to any namespace: the v3 writer lease's
 * records under `_control/writer/`, the v3 replication lineage records under
 * `_control/lineage/` (swamp-club#3482), and the format marker
 * `_control/datastore-format`. Swamp reads all of them at the datastore root
 * whatever namespace a checkout uses, so the root-to-namespace control-plane
 * migration must never move them (swamp-club#3395).
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isDatastoreWideControlKey(key: string): boolean {
  return key.startsWith("_control/writer/") ||
    key.startsWith("_control/lineage/") ||
    key === "_control/datastore-format";
}

/**
 * Returns true for data-tier raw content files that should be skipped
 * during the first lazy hydration pull. Only files under `data/` whose
 * basename is `raw` are skipped — metadata.yaml, latest pointers, and
 * everything outside the data/ prefix are always downloaded.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isLazySkippable(rel: string): boolean {
  const parts = rel.split("/");
  return parts.length >= 3 && parts[0] === "data" &&
    parts[parts.length - 1] === "raw";
}

/**
 * Datastore subdirectory names from swamp core: `DEFAULT_DATASTORE_SUBDIRS`
 * plus `ALWAYS_LOCAL_SUBDIRS` in `src/domain/datastore/datastore_config.ts`.
 * Every real file under a namespace starts with one of these, so a
 * namespace that shares a name with one of them can legitimately hold
 * `<namespace>/data/...` paths. Keep in sync with core until namespace
 * names are reserved (swamp-club#2478).
 */
const LAYOUT_SUBDIRS: ReadonlySet<string> = new Set([
  "auto-definitions",
  "definitions-evaluated",
  "workflows-evaluated",
  "config",
  "data",
  "outputs",
  "workflow-runs",
  "secrets",
  "bundles",
  "vault-bundles",
  "report-bundles",
  "webhook-bundles",
  "audit",
  "audit-wal",
  "telemetry",
  "logs",
  "files",
]);

/**
 * Returns true for a dirty mark that holds another model's data: after the
 * bound namespace is stripped, a mark under `data/` that is neither inside
 * nor above any named model's `data/<modelType>/<modelId>` directory,
 * matched on whole segments. A model-scoped push leaves such marks for that
 * model's own push (swamp-club#5586). Marks no path ties to a model (outputs,
 * evaluated definitions, run records, the catalog export) are never foreign.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isForeignModelMark(
  mark: string,
  models: ReadonlyArray<{ modelType: string; modelId: string }>,
  namespace: string | null | undefined,
): boolean {
  const nsPrefix = namespace ? `${namespace}/` : "";
  const bare = nsPrefix && mark.startsWith(nsPrefix)
    ? mark.substring(nsPrefix.length)
    : mark;
  const segments = bare.split("/").filter((s) => s !== "");
  if (segments[0] !== "data") return false;
  for (const { modelType, modelId } of models) {
    const root = [
      "data",
      ...modelType.split("/").filter((s) => s !== ""),
      modelId,
    ];
    const shared = Math.min(segments.length, root.length);
    let related = true;
    for (let i = 0; i < shared; i++) {
      if (segments[i] !== root[i]) {
        related = false;
        break;
      }
    }
    if (related) return false;
  }
  return true;
}

/**
 * Returns true for a namespace-relative path under the doubled
 * `<namespace>/<namespace>/data/` tree that `hydrateFile` wrote before
 * swamp-club#2404 was fixed. Such files are copies of objects stored at the
 * un-doubled path and must never be synced. Always false when the
 * namespace is a layout subdirectory name, where the path is ambiguous.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isStrayNamespacePath(
  rel: string,
  namespace: string | undefined,
): boolean {
  if (!namespace || LAYOUT_SUBDIRS.has(namespace)) return false;
  return rel.startsWith(`${namespace}/data/`);
}

/**
 * Whether a bare index-relative path falls under one of the `subdirs`
 * requested by a scoped `pullChanged`. Matches on a `/` boundary so
 * `data/swamp/grant` does not match `data/swamp/grants/...`.
 */
function isInSubdirs(rel: string, subdirs: readonly string[]): boolean {
  return subdirs.some((d) => rel.startsWith(d + "/"));
}

import { createHash } from "node:crypto";

/**
 * Computes a SHA-256 hex digest by streaming chunks from disk instead of
 * reading the entire file into memory. Used by comparison-only sites
 * (pull walk, push change detection) where the file bytes are not needed
 * after hashing.
 */
async function streamingSha256(path: string): Promise<string> {
  const file = await Deno.open(path, { read: true });
  try {
    const hasher = createHash("sha256");
    for await (const chunk of file.readable) {
      hasher.update(chunk);
    }
    return hasher.digest("hex");
  } catch (err) {
    try {
      file.close();
    } catch { /* already closed by readable iteration */ }
    throw err;
  }
}

/**
 * Rejects with `AbortError` if the signal is already aborted. Used at
 * phase boundaries so abort propagation doesn't have to ride on a
 * pending OCI call — the next boundary catches it first.
 */
function throwIfAborted(signal: AbortSignal | undefined): void {
  if (signal?.aborted) {
    throw new DOMException(
      signal.reason instanceof Error ? signal.reason.message : "Aborted",
      "AbortError",
    );
  }
}

/**
 * Resolves when `waitFor` does, or rejects with `AbortError` as soon as the
 * signal aborts, without waiting for it.
 */
function waitUnlessAborted<T>(
  waitFor: Promise<T>,
  signal: AbortSignal | undefined,
): Promise<T> {
  if (!signal) return waitFor;
  throwIfAborted(signal);
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      reject(
        new DOMException(
          signal.reason instanceof Error ? signal.reason.message : "Aborted",
          "AbortError",
        ),
      );
    };
    signal.addEventListener("abort", onAbort, { once: true });
    waitFor.then((value) => {
      signal.removeEventListener("abort", onAbort);
      resolve(value);
    }, (err) => {
      signal.removeEventListener("abort", onAbort);
      reject(err);
    });
  });
}

/**
 * Sleep that wakes early if the signal aborts. Used inside
 * `retryWithBackoff` so an outer sync timeout unblocks the backoff
 * sleep instead of waiting out the full delay after the caller has
 * already given up.
 */
function abortableSleep(
  ms: number,
  signal: AbortSignal | undefined,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(
        new DOMException(
          signal?.reason instanceof Error ? signal.reason.message : "Aborted",
          "AbortError",
        ),
      );
    };
    if (signal) {
      if (signal.aborted) {
        clearTimeout(timer);
        reject(
          new DOMException(
            signal.reason instanceof Error ? signal.reason.message : "Aborted",
            "AbortError",
          ),
        );
        return;
      }
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}

/** Retry budget for single-object OCI operations in the sync pipeline. */
const RETRY_MAX_ATTEMPTS = 3;
/** Base delay between retry attempts (ms). Each retry multiplies by 3. */
const RETRY_BASE_DELAY_MS = 500;
/** Jitter fraction applied to each backoff delay (±25%). */
const RETRY_JITTER_FRACTION = 0.25;

/**
 * Jittered backoff between compare-and-swap attempts on index objects.
 * Short on purpose: a lost race only means another writer just committed,
 * so re-reading right away usually wins.
 */
function casBackoffMs(attempt: number): number {
  return Math.floor(Math.random() * Math.min(1000, 25 * 2 ** attempt));
}

/**
 * Returns true when an error is a transient condition that should be
 * retried: request timeouts, 5xx service errors, 429 throttling, and
 * transport-level failures (connection reset, DNS, TLS handshake).
 *
 * Explicitly NOT retryable: 4xx other than 429 (bad request, auth
 * failure), `PreconditionFailedError` (conditional write lost the
 * race — retrying gives the same answer), `NotFoundError` (not a
 * transient state), any `AbortError` (caller explicitly cancelled).
 *
 * The `status == null` branch matters more than it looks. The OCI
 * client surfaces transport-level failures (ECONNRESET, DNS lookup,
 * TLS close_notify) as a `OciOperationError` with `httpStatusCode:
 * null`. Without this branch, real network blips would not be retried
 * — defeating the whole point of the retry budget. Auth and config
 * errors always carry a 4xx status, so treating a missing status as
 * transient is safe.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function isRetryableError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  if (err.name === "AbortError") return false;
  if (err.name === "NotFoundError") return false;
  if (err.name === "PreconditionFailedError") return false;
  if (err.name === "TimeoutError") return true;
  if (err instanceof OciOperationError) {
    const status = err.httpStatusCode;
    if (status === 429) return true;
    // 409: concurrent write race — retryable after backoff (swamp-club#1747).
    if (status === 409) return true;
    if (status != null && status >= 500 && status < 600) return true;
    if (status == null) return true;
  }
  return false;
}

/**
 * Retry `op` with exponential backoff + jitter until it succeeds, a
 * non-retryable error is thrown, or `maxAttempts` is reached.
 * Re-throws the last error if all attempts fail.
 *
 * Exported for unit tests; not part of the public extension API.
 * The `config` override exists so tests can run without paying the
 * production backoff latency. `signal` unblocks the backoff sleep on
 * abort so the outer sync timeout isn't held up waiting for a delay
 * that will never resolve into useful work.
 */
export async function retryWithBackoff<T>(
  op: () => Promise<T>,
  config?: {
    maxAttempts?: number;
    baseDelayMs?: number;
    signal?: AbortSignal;
  },
): Promise<T> {
  const maxAttempts = config?.maxAttempts ?? RETRY_MAX_ATTEMPTS;
  if (maxAttempts < 1) {
    // Guard against caller misconfiguration: maxAttempts=0 would skip
    // the loop entirely and `throw lastErr` would throw undefined.
    // Fail loudly with the actual problem instead.
    throw new Error(
      `retryWithBackoff: maxAttempts must be >= 1, got ${maxAttempts}`,
    );
  }
  const baseDelayMs = config?.baseDelayMs ?? RETRY_BASE_DELAY_MS;
  const signal = config?.signal;
  let attempt = 0;
  // `while (true)` (not `for attempt < maxAttempts`) because every
  // iteration either returns (success) or throws (exhausted budget /
  // non-retryable) — there's no meaningful "loop exhausted" state.
  // Makes the control flow honest to TypeScript without a dead
  // `throw lastErr` at the bottom.
  while (true) {
    throwIfAborted(signal);
    try {
      return await op();
    } catch (err) {
      const isLastAttempt = attempt === maxAttempts - 1;
      if (isLastAttempt || !isRetryableError(err)) throw err;
      const activeSpan = trace.getActiveSpan();
      if (activeSpan) {
        activeSpan.addEvent("retry", {
          "retry.attempt": attempt + 1,
          "error.type": err instanceof Error ? err.name : "unknown",
          "error.message": err instanceof Error ? err.message : String(err),
        });
      }
      const raw = baseDelayMs * Math.pow(3, attempt);
      const jitter = raw * RETRY_JITTER_FRACTION * (Math.random() * 2 - 1);
      const delay = Math.max(0, Math.floor(raw + jitter));
      await abortableSleep(delay, signal);
      attempt++;
    }
  }
}

/**
 * Emit a trace-level timing line when `SWAMP_OCI_SYNC_TRACE` is truthy.
 * Two timestamps per phase, never per-entry — matches the
 * instrumentation contract from the s3-datastore mirror.
 *
 * Gated on env-var presence so tests and production stay silent by
 * default; a reporter debugging a slow sync can opt in with
 * `SWAMP_OCI_SYNC_TRACE=1 swamp datastore sync`.
 */
function traceEnabled(): boolean {
  try {
    const v = Deno.env.get("SWAMP_OCI_SYNC_TRACE");
    return !!v && v !== "0" && v.toLowerCase() !== "false";
  } catch {
    // `--allow-env` may be absent; stay silent rather than throw.
    return false;
  }
}
function tracePhase(phase: string, startMs: number, detail?: string): void {
  if (!traceEnabled()) return;
  const elapsedMs = Date.now() - startMs;
  const suffix = detail ? ` ${detail}` : "";
  console.debug(`[oci-sync] ${phase} ${elapsedMs}ms${suffix}`);
}

/**
 * Build a batch-failure message that surfaces the actual reasons things
 * failed, not just filenames. The first 3 underlying errors are
 * included verbatim so users can tell a credential issue from a
 * network blip from a bucket misconfig without having to re-run.
 */
function formatBatchFailure(
  op: "push" | "pull" | "delete",
  failures: Array<{ file: string; error: unknown }>,
): string {
  const files = failures.map((f) => f.file);
  const preview = failures.slice(0, 3).map((f) => {
    const msg = f.error instanceof Error ? f.error.message : String(f.error);
    return `  - ${f.file}: ${msg}`;
  }).join("\n");
  const more = failures.length > 3
    ? `\n  ... and ${failures.length - 3} more`
    : "";
  const preposition = op === "pull" ? "from" : op === "delete" ? "from" : "to";
  return `Failed to ${op} ${failures.length} file(s) ${preposition} OCI: ${
    files.join(", ")
  }\n${preview}${more}`;
}

/** Metadata index entry for a file in OCI. */
interface IndexEntry {
  key: string;
  size: number;
  lastModified: string;
  localMtime?: string;
  sha256?: string;
}

/** Metadata for the partitioned index directory (legacy dual-write). */
interface PartitionMetaV1 {
  version: 1;
  partitions: string[];
}

/** Metadata for the shard-first index directory. */
interface PartitionMetaV2 {
  version: 2;
  partitions: string[];
  commitSeq: number;
  lastCompacted?: string;
}

type PartitionMeta = PartitionMetaV1 | PartitionMetaV2;

/** A single partition index file containing entries for one model. */
interface PartitionIndex {
  version: 1;
  entries: Record<string, IndexEntry>;
}

/** Metadata index tracking all files in the OCI datastore. */
interface DatastoreIndex {
  version: 1;
  lastPulled: string;
  entries: Record<string, IndexEntry>;
}

/** One read of the remote index: its entries and each object it read. */
interface RemoteIndexRead {
  kind: "sharded" | "monolith" | "none";
  /** a v1 meta: shards beside the monolith are its dual-write copies */
  dualWrite?: boolean;
  entries: Record<string, IndexEntry>;
  /** object key to the etag read */
  versions: Map<string, string>;
  fingerprint: string;
}

/** An object as the OCI listing or metadata reports it. */
interface OciListedObject {
  size?: number;
  etag?: string;
  md5Hash?: string;
}

/** Internal manifest for two-phase push, opaque to core. */
interface InternalPushManifest {
  newEntries: Record<string, IndexEntry>;
  deletedKeys: string[];
  pushed: number;
  deleted: number;
  dirtyPartitionKeys: string[];
  /**
   * Set when preparePush returned without reading the remote index, so
   * `this.index` may hold only what a models-scoped pull merged. A no-op
   * commit must not arm commitSeq from it (swamp-club #3193).
   */
  indexUnread?: boolean;
  /**
   * The dirty marks preparePush walked. commitPush clears only these, and
   * only the ones nobody re-marked since (swamp-club #3860). Absent on a
   * manifest from an older caller: then commitPush clears nothing.
   */
  dirtySnapshot?: DirtySnapshot;
}

/**
 * The dirty marks one push walked, taken before the push reads anything.
 * Each mark carries the etag it had then; a push clears a mark only
 * when its etag is unchanged, so a mark made — or made again — while
 * the push ran survives it (swamp-club #3860).
 */
interface DirtySnapshot {
  /** Each dirty path's etag when the push began. */
  paths: Map<string, number>;
  bulkInvalidated: boolean;
  bulkGen: number;
  overflowed: boolean;
  overflowGen: number;
  /**
   * Snapshot paths the push did not finish (a file under one vanished, or
   * it could not be read): their marks stay for the next push.
   */
  unhandled: Set<string>;
  /**
   * Set when a whole-cache walk skipped a file that vanished: the bulk and
   * overflow marks stay, so the next push walks again.
   */
  incomplete: boolean;
}

/**
 * One file a push walk found to upload. `mark` is the snapshot dirty path
 * the file was found under, or null for a whole-cache walk.
 */
interface PushCandidate {
  rel: string;
  path: string;
  mark: string | null;
  /** The index version of `rel` the walk judged it against (`indexVersion`). */
  base: string | null;
}

/**
 * One upload a push walk sent, keyed by the file's size and mtime as read
 * before the upload. A file still at both is the one that was sent.
 */
interface WalkUpload {
  size: number;
  mtimeMs: number | null;
  /** The index version of the file the uploading walk judged it against. */
  base: string | null;
  entry: Promise<IndexEntry | null>;
  /** When the upload started, in ms since the epoch. */
  createdAt: number;
  /**
   * The prepare sequence number current when a commit indexed this upload.
   * Only a prepare that started before then may still reuse it.
   */
  committedAtSeq?: number;
}

/**
 * How long a walk upload may be reused, from its start: the default push
 * timeout. Past it, a prepare whose commit never ran cannot vouch for the
 * object any more (swamp-club#5586).
 */
const WALK_UPLOAD_TTL_MS = 5 * 60_000;

/** TTL in ms for using the local index cache instead of fetching from OCI. */
const INDEX_CACHE_TTL_MS = 60_000;

/** Default concurrent OCI downloads. */
const DEFAULT_PULL_CONCURRENCY = 50;
/** Default concurrent OCI uploads. */
const DEFAULT_PUSH_CONCURRENCY = 25;

/** When the dirty-path set exceeds this cap, fall back to a full walk. */
const DIRTY_PATHS_CAP = 2000;

/**
 * Fast-path sidecar persisted alongside the cache. Records the last
 * remote `.datastore-index.json` etag we verified our local cache
 * against, the timestamp of that verification, and whether the local
 * cache has been written to since. The next `pullChanged` /
 * `pushChanged` HEADs the remote index and short-circuits if the
 * recorded etag still matches and the local view hasn't drifted —
 * skipping the 1+ MB index GET and the multi-thousand-stat walk that
 * the pre-fast-path path performed on every sync.
 *
 * Schema is versioned so old sidecars can be ignored on upgrade
 * without a migration step (any parse failure or version mismatch
 * falls through to the slow path and rewrites the sidecar).
 *
 * OCI etag is a better fingerprint than S3 ETag: it changes on
 * every write including multipart uploads, so no multipart guard is
 * needed (compare s3_cache_sync.ts `isMultipartETag`). Etag
 * values are int64 strings — we store them verbatim and compare as
 * strings; parsing to number would overflow JS number precision.
 */
interface DatastoreSyncStateV1 {
  version: 1;
  remoteIndexEtag: string;
  lastVerifiedAt: string;
  localDirty: boolean;
}

interface DatastoreSyncStateV2 {
  version: 2;
  remoteIndexEtag: string;
  lastVerifiedAt: string;
  localDirty: boolean;
  dirtyPaths: string[];
  bulkInvalidated: boolean;
  lazyPullActive: boolean;
  dirtyPathsOverflowed?: boolean;
  commitSeq?: number;
  lastCatalogHash?: string;
  dataKeyMigrated?: boolean;
  controlPlaneKeysMigrated?: boolean;
}

type DatastoreSyncState = DatastoreSyncStateV1 | DatastoreSyncStateV2;

/** how long a migration read's pass for one nonce is kept */
export const MIGRATION_READ_PASS_MS = 10_000;

/** `repairUnpushedFiles` refused a remote or a cache it cannot repair safely. */
export class RepairUnpushedRefusedError extends Error {
  override readonly name = "RepairUnpushedRefusedError";
}

/**
 * `_meta.json` lists index shards the bucket no longer holds. Reading on would
 * build an incomplete index, and rewriting the meta would drop their entries,
 * so callers refuse; `code` is matched across the extension boundary.
 */
export class IndexShardMissingError extends Error {
  override readonly name = "IndexShardMissingError";
  readonly code = "index_shard_missing";
  readonly missing: readonly string[];
  readonly commitSeq: number;
  /** the meta version the read saw, set by readRemoteIndex to judge a retry */
  metaVersion?: string;

  constructor(missing: readonly string[], commitSeq: number) {
    const sorted = [...missing].sort();
    super(
      `[oci-sync] _meta.json (commitSeq ${commitSeq}) lists ${sorted.length} index shard(s) the bucket does not hold: ${
        sorted.join(", ")
      }. The index cannot be read or rewritten safely. Restore the missing shard object(s), for example from bucket versioning or a backup, then retry. Do not run 'swamp datastore migrate-index': it would drop their entries from the index.`,
    );
    this.missing = sorted;
    this.commitSeq = commitSeq;
  }
}

/**
 * The index changed while `readRemoteIndex` read it, on every attempt: its
 * snapshot would mix two commits. `code` is matched across the extension
 * boundary.
 */
export class IndexMovedDuringReadError extends Error {
  override readonly name = "IndexMovedDuringReadError";
  readonly code = "index_moved_during_read";

  constructor(attempts: number) {
    super(
      `[oci-sync] The remote index changed during each of ${attempts} reads, so no consistent snapshot was taken. Retry once writers are quiet, or under the datastore lock.`,
    );
  }
}

/**
 * The backend reported no version for an index object, so no read can be
 * shown consistent: retrying would only end in index_moved_during_read.
 */
export class VersionsUnavailableError extends Error {
  override readonly name = "VersionsUnavailableError";
  readonly code = "versions_unavailable";

  constructor(key: string) {
    super(
      `[oci-sync] The backend reported no etag for ${key}, so a consistent read of the index cannot be shown. Migrating needs a backend that reports object versions.`,
    );
  }
}

/**
 * The remote holds data but no index to read it by. Pull would build one from
 * the listing and publish it; a read-only reader cannot, so it refuses.
 */
export class IndexAbsentError extends Error {
  override readonly name = "IndexAbsentError";
  readonly code = "index_absent";

  constructor(detail: string) {
    super(
      `[oci-sync] ${detail} Run a sync once so it publishes an index, then retry.`,
    );
  }
}

/** One root object the read refused to attach to a namespace entry. */
export interface RejectedRootCandidate {
  readonly relPath: string;
  readonly rootKey: string;
  readonly namespaceDir: string;
}

/**
 * Root objects pullFile's fallback would serve for namespace entries, but
 * that lie inside another namespace's directory. Reporting them as absent
 * would read as lost files and attaching them would hand over a foreign copy,
 * so the read refuses and names each one.
 */
export class RootCandidateRejectedError extends Error {
  override readonly name = "RootCandidateRejectedError";
  readonly code = "root_candidate_rejected";
  readonly rejected: readonly RejectedRootCandidate[];

  constructor(rejected: readonly RejectedRootCandidate[]) {
    const sorted = [...rejected].sort((a, b) =>
      a.relPath < b.relPath ? -1 : a.relPath > b.relPath ? 1 : 0
    );
    super(
      `[oci-sync] ${sorted.length} index entr${
        sorted.length === 1 ? "y has" : "ies have"
      } no object at the namespaced key, and the root key pull would use instead lies inside another namespace's directory: ${
        sorted.map((c) =>
          `${c.relPath} (root key ${c.rootKey}, namespace ${c.namespaceDir})`
        )
          .join(", ")
      }. Resolve each one, by restoring the namespaced object or confirming the root copy belongs here, then retry.`,
    );
    this.rejected = sorted;
  }
}

/**
 * An OCI md5Hash offered as an MD5 candidate, as lowercase hex: absent when it
 * is missing or does not decode to 16 bytes.
 */
export function ociMd5Candidate(
  md5Hash: string | undefined,
): string | undefined {
  if (!md5Hash || !/^[A-Za-z0-9+/]{22}==$/.test(md5Hash)) return undefined;
  let bytes: string;
  try {
    bytes = atob(md5Hash);
  } catch {
    return undefined;
  }
  if (bytes.length !== 16) return undefined;
  return [...bytes].map((c) => c.charCodeAt(0).toString(16).padStart(2, "0"))
    .join("");
}

/** Most unmatched entries looked up one HEAD each; more are listed instead. */
const ROOT_HEAD_LIMIT = 1000;

/** Most reads of the index before readRemoteIndex gives up on a moving one. */
const REMOTE_INDEX_ATTEMPTS = 3;

/**
 * Whether two index entries describe one remote object. `localMtime` is left
 * out: it is per-machine, and last-synced records this copy's own.
 */
function sameRemoteEntry(a: IndexEntry, b: IndexEntry): boolean {
  return a.size === b.size && a.sha256 === b.sha256 &&
    a.lastModified === b.lastModified;
}

/** OCI cache sync service. */
export class OciCacheSyncService implements DatastoreSyncService {
  private readonly warnedMissingShards = new Set<string>();

  /** names the lost shards by their object keys, as callers see them */
  private missingShardsError(
    partitionKeys: readonly string[],
    commitSeq: number,
    ns: string | undefined = this.namespace,
  ): IndexShardMissingError {
    return new IndexShardMissingError(
      partitionKeys.map((key) => this.shardKey(key, ns)),
      commitSeq,
    );
  }
  private readonly oci: OciClient;
  private readonly cachePath: string;
  private readonly indexPath: string;
  private readonly syncStatePath: string;
  private readonly pullConcurrency: number;
  private readonly pushConcurrency: number;
  private index: DatastoreIndex | null = null;
  private indexIsPartial = false;
  // CommitSeqs this instance committed with nothing unknown merged in and every
  // local absence turned into a delete, so the cache holds their whole delta. A
  // commit between a push's base and its own, when listed here, was not another
  // writer's (swamp-club#4102). Oldest go first, which only costs a miss.
  private ownCommits = new Set<number>();
  // Each shard's etag as this instance last read or wrote it. A shard
  // still at that etag holds nothing this instance has not seen
  // (swamp-club#4102).
  private shardEtags = new Map<string, string>();
  // Set once a failed shard listing has been reported (swamp-club#2998).
  private shardListWarned = false;
  // Local index writes after a push run one at a time (swamp-club#4102).
  private localIndexWrites: Promise<unknown> = Promise.resolve();
  // Held by preparePush from its dirty snapshot to the end of its walk, and
  // by commitPush while it merges into `index`: concurrent prepares on one
  // service each walk against the index they read, not a peer's
  // (swamp-club#5586). The tail is the last holder's release.
  private indexLockTail: Promise<void> = Promise.resolve();
  // Uploads a push walk sent, by key, so a concurrent prepare reuses one
  // for a file unchanged since rather than sending it again
  // (swamp-club#5586).
  private walkUploads = new Map<string, WalkUpload>();
  // Prepares between their dirty snapshot and their return. Committed
  // upload records are kept while any runs: it may have read the index
  // before that commit (swamp-club#5586).
  private preparesInFlight = 0;
  // Numbers each prepare as it starts, so an upload a commit has indexed is
  // reused only by prepares that started before that commit.
  private prepareSeq = 0;
  private syncState: DatastoreSyncState | null = null;
  private syncStateLoaded = false;
  // Sidecar writes run one at a time through this chain (swamp-club #3860).
  private syncStateWrites: Promise<void> = Promise.resolve();
  private syncStateWriteSeq = 0;
  private readonly ownMtimesPath: string;
  private readonly peerDeletedPath: string;
  private ownMtimes: Map<string, OwnMtimeRecord> | null = null;
  private ownMtimesLoad: Promise<Map<string, OwnMtimeRecord>> | null = null;
  private ownMtimesSeedPending = false;
  private ownMtimesSeeding: Promise<void> | null = null;
  private ownMtimesDirty = false;
  private indexMutated = false;
  // Each dirty path's etag, bumped on every mark, even of a path
  // already listed. Etags live in memory only: paths loaded from the
  // sidecar start at 0 (swamp-club #3860).
  private dirtyPaths: Map<string, number> = new Map();
  private markGen = 0;
  private bulkInvalidated = false;
  // Bumped on every bulk mark and every overflow, including the ones that
  // find the flag already set.
  private bulkGen = 0;
  private dirtyPathsOverflowed = false;
  private overflowGen = 0;
  private lazyPullActive = false;
  private lastCatalogHash: string | null = null;
  private namespace: string | undefined = undefined;
  private namespaceBound = false;
  private preflightDone = false;
  // Refuses a datastore the v2 file sync must not touch (swamp-club#3549).
  private readonly now: () => number;
  private readonly migrationReadPassedAt = new Map<string, number>();
  private readonly formatGate = new DatastoreFormatGate(
    (signal) => this.readFormatMarker(signal),
    "[oci-sync]",
  );
  private freshV2Initialized = false;
  private static readonly SHARD_CAS_ATTEMPTS = 8;
  private static readonly OWN_COMMITS_CAP = 1024;
  // Generous: meta is tiny, and exhausting it after shards committed
  // leaves a new partition unlisted until the next push.
  private static readonly META_CAS_ATTEMPTS = 20;
  private static readonly REPAIR_CREATE_ATTEMPTS = 5;
  private static readonly REPAIR_COMMIT_BATCH = 200;

  constructor(
    oci: OciClient,
    cachePath: string,
    options?: {
      pullConcurrency?: number;
      pushConcurrency?: number;
      /** the clock a migration read's kept pass is timed by */
      now?: () => number;
    },
  ) {
    this.oci = oci;
    this.cachePath = cachePath;
    this.indexPath = join(cachePath, ".datastore-index.json");
    this.syncStatePath = join(cachePath, SYNC_STATE_FILE);
    this.ownMtimesPath = join(cachePath, OWN_MTIMES_FILE);
    this.peerDeletedPath = join(cachePath, PEER_DELETED_FILE);
    this.pullConcurrency = options?.pullConcurrency ?? DEFAULT_PULL_CONCURRENCY;
    this.pushConcurrency = options?.pushConcurrency ?? DEFAULT_PUSH_CONCURRENCY;
    this.now = options?.now ?? Date.now;
  }

  private bindNamespace(ns: string | undefined): void {
    if (!this.namespaceBound) {
      this.namespace = ns;
      this.namespaceBound = true;
      return;
    }
    if (this.namespace !== ns) {
      throw new Error(
        `Namespace mismatch: bound to ${JSON.stringify(this.namespace)} ` +
          `but called with ${JSON.stringify(ns)}`,
      );
    }
  }

  private async ensurePreflight(signal?: AbortSignal): Promise<void> {
    if (this.preflightDone) return;
    await this.oci.preflightCredentials(signal);
    this.preflightDone = true;
  }

  /**
   * The credentials preflight and the format check, started together so
   * the check adds no round trip. The check's deadline starts once the
   * preflight has resolved credentials. Both settle before the caller lists,
   * reads or writes anything.
   */
  private async ensureSyncable(signal?: AbortSignal): Promise<void> {
    const preflight = this.ensurePreflight(signal);
    await Promise.all([preflight, this.formatGate.ensure(signal, preflight)]);
  }

  /**
   * The migration's fetches pass its own marker by nonce, strictly: no
   * fail-open. A pass is kept for this nonce only, briefly, since only the
   * run's own freeze or a revert moves the marker; a refusal is never kept.
   */
  private async ensureMigrationRead(
    nonce: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const passedAt = this.migrationReadPassedAt.get(nonce);
    if (
      passedAt !== undefined && this.now() - passedAt < MIGRATION_READ_PASS_MS
    ) {
      return;
    }
    const startedAt = this.now();
    this.migrationReadPassedAt.delete(nonce);
    assertSyncableDatastoreFormat(
      await this.readFormatMarker(signal ?? new AbortController().signal),
      nonce,
    );
    this.migrationReadPassedAt.set(nonce, startedAt);
  }

  /**
   * The datastore-wide format marker at the root `_control/`, whatever
   * namespace this service binds, read as OciDatastoreControlPlaneStore
   * reads it: null only when the object is missing, any other failure
   * rejects (and the gate then fails open).
   */
  private async readFormatMarker(
    signal: AbortSignal,
  ): Promise<Uint8Array | null> {
    try {
      const { data } = await retryWithBackoff(
        () => this.oci.getObject(DATASTORE_FORMAT_MARKER_KEY, signal),
        { signal },
      );
      return data;
    } catch (error) {
      if (signal.aborted || !(error instanceof NotFoundError)) throw error;
      await confirmOciKeyMissing(
        this.oci,
        DATASTORE_FORMAT_MARKER_KEY,
        error,
        signal,
      );
      return null;
    }
  }

  private indexKey(ns: string | undefined = this.namespace): string {
    return ns ? `${ns}/.datastore-index.json` : ".datastore-index.json";
  }

  private metaKey(ns: string | undefined = this.namespace): string {
    return ns ? `${ns}/_index/_meta.json` : "_index/_meta.json";
  }

  private shardKey(
    partitionKey: string,
    ns: string | undefined = this.namespace,
  ): string {
    return ns
      ? `${ns}/_index/${partitionKey}.json`
      : `_index/${partitionKey}.json`;
  }

  private dataKey(rel: string): string {
    return this.namespace ? `${this.namespace}/${rel}` : rel;
  }

  private localRelPath(rel: string): string {
    return this.namespace ? `${this.namespace}/${rel}` : rel;
  }

  /**
   * Deletes a stray local file (see {@link isStrayNamespacePath}) only when
   * the loaded index proves the same content is stored at the un-doubled
   * path: sha256 when the entry has one, size otherwise. Returns false and
   * leaves the file in place when that cannot be shown.
   */
  private async removeVerifiedStray(
    absPath: string,
    strayRel: string,
  ): Promise<boolean> {
    const entry = this.index?.entries[
      strayRel.substring(`${this.namespace}/`.length)
    ];
    if (!entry) return false;
    try {
      const stat = await Deno.stat(absPath);
      if (stat.size !== entry.size) return false;
      if (entry.sha256 && await streamingSha256(absPath) !== entry.sha256) {
        return false;
      }
      await Deno.remove(absPath);
      return true;
    } catch {
      return false;
    }
  }

  private warnStrays(removed: number, kept: number): void {
    if (removed + kept === 0) return;
    const ns = this.namespace;
    console.warn(
      `[oci-sync] Found ${
        removed + kept
      } file(s) under the doubled path "${ns}/${ns}/" left by an ` +
        `earlier hydrateFile bug (swamp-club#2404); they are never synced. ` +
        `Removed ${removed} whose content the index confirms at the real ` +
        `path. Kept ${kept} that could not be verified — compare each with ` +
        `the matching file under "${ns}/" and delete it by hand.`,
    );
  }

  private controlKey(
    key: string,
    ns: string | undefined = this.namespace,
  ): string {
    return ns ? `${ns}/_control/${key}` : `_control/${key}`;
  }

  private controlPrefixPath(ns: string | undefined = this.namespace): string {
    return ns ? `${ns}/_control/` : "_control/";
  }

  /**
   * Top-level subdirectories that hold user data (as opposed to internal
   * cache/sync machinery). Used by `migrateRootDataToNamespace` to
   * identify root-level objects that belong under the namespace prefix.
   */
  private static readonly DATA_SUBDIRS = new Set([
    "data",
    "outputs",
    "definitions-evaluated",
    "workflow-runs",
    "workflows-evaluated",
    "auto-definitions",
    "audit",
    "telemetry",
    "logs",
    "files",
  ]);

  /**
   * Server-side copy migration: moves root-level data objects into the
   * namespace prefix. Lists all objects (no prefix), filters to root-level
   * data (first segment in DATA_SUBDIRS, not already namespaced, not
   * internal), copies each to `dataKey(entry.key)`, rebuilds the index,
   * and deletes the originals.
   */
  private async migrateRootDataToNamespace(
    signal?: AbortSignal,
  ): Promise<{ copied: number; total: number }> {
    if (!this.namespace) return { copied: 0, total: 0 };

    let hasNamespacedIndex = false;
    try {
      const meta = await this.oci.getMetadata(this.indexKey(), signal);
      hasNamespacedIndex = meta.exists;
    } catch (err) {
      if (!(err instanceof NotFoundError)) throw err;
    }
    if (!hasNamespacedIndex) {
      return { copied: 0, total: 0 };
    }

    let knownKeys = new Set<string>();
    try {
      const { data } = await this.oci.getObject(
        ".datastore-index.json",
        signal,
      );
      const rootIndex = JSON.parse(
        new TextDecoder().decode(data),
      ) as DatastoreIndex;
      knownKeys = new Set(Object.keys(rootIndex.entries ?? {}));
    } catch {
      // No root index — fall through with empty set.
    }
    const listing = await this.oci.listAllObjects(undefined, signal);
    const nsPrefix = `${this.namespace}/`;
    const foreignNamespaces = new Set<string>();
    for (const entry of listing) {
      if (entry.key.endsWith("/.namespace.json")) {
        const ns = entry.key.substring(
          0,
          entry.key.length - "/.namespace.json".length,
        );
        if (ns && ns !== this.namespace) foreignNamespaces.add(ns);
      }
    }
    const toMigrate = listing.filter((entry) => {
      if (entry.key.startsWith(nsPrefix)) return false;
      if (isInternalCacheFile(entry.key)) return false;
      if (isInsideNamespaceDir(entry.key, foreignNamespaces)) return false;
      const firstSeg = entry.key.split("/")[0];
      if (!OciCacheSyncService.DATA_SUBDIRS.has(firstSeg)) return false;
      if (knownKeys.size > 0 && !knownKeys.has(entry.key)) return false;
      return true;
    });
    if (foreignNamespaces.size > 0) {
      console.warn(
        `[oci-sync] Excluded ${foreignNamespaces.size} foreign namespace(s) from migration: ${
          [...foreignNamespaces].join(", ")
        }`,
      );
    }
    if (toMigrate.length === 0) return { copied: 0, total: 0 };

    console.info(
      `[oci-sync] Migrating ${toMigrate.length} object(s) to namespace "${this.namespace}" (server-side copy, no re-upload)...`,
    );

    const copiedKeys: Set<string> = new Set();
    for (let i = 0; i < toMigrate.length; i += this.pushConcurrency) {
      throwIfAborted(signal);
      const batch = toMigrate.slice(i, i + this.pushConcurrency);
      const results = await Promise.allSettled(
        batch.map((entry) =>
          retryWithBackoff(
            () =>
              this.oci.copyObject(entry.key, this.dataKey(entry.key), signal),
            { signal },
          ).then(() => entry.key)
        ),
      );
      for (const result of results) {
        if (result.status === "fulfilled") copiedKeys.add(result.value);
      }
      if (toMigrate.length > 50) {
        console.info(
          `[oci-sync]   ... ${copiedKeys.size}/${toMigrate.length} copied`,
        );
      }
    }

    if (copiedKeys.size === 0) return { copied: 0, total: toMigrate.length };

    if (copiedKeys.size < toMigrate.length) {
      console.warn(
        `[oci-sync] ${
          toMigrate.length - copiedKeys.size
        } object(s) failed to copy — originals preserved, will retry next sync`,
      );
    }

    if (this.index) {
      for (const entry of toMigrate) {
        if (!copiedKeys.has(entry.key)) continue;
        this.index.entries[entry.key] = {
          key: entry.key,
          size: entry.size,
          lastModified: (entry.updated ?? new Date()).toISOString(),
        };
      }
      this.index.lastPulled = new Date().toISOString();
      const indexData = new TextEncoder().encode(JSON.stringify(this.index));
      await retryWithBackoff(
        () => this.oci.putObject(this.indexKey(), indexData, signal),
        { signal },
      );
      await this.writeLastSynced(this.index);
      try {
        await this.oci.deleteObject(this.metaKey(), undefined, signal);
      } catch { /* may not exist */ }
    }

    const toDeleteBatch = toMigrate.filter((e) => copiedKeys.has(e.key));
    for (let i = 0; i < toDeleteBatch.length; i += this.pushConcurrency) {
      throwIfAborted(signal);
      const batch = toDeleteBatch.slice(i, i + this.pushConcurrency);
      await Promise.allSettled(
        batch.map((entry) =>
          retryWithBackoff(
            () => this.oci.deleteObject(entry.key, undefined, signal),
            { signal },
          )
        ),
      );
    }

    console.info(
      `[oci-sync] Migration complete: ${copiedKeys.size}/${toMigrate.length} object(s) moved to "${this.namespace}/"`,
    );
    return { copied: copiedKeys.size, total: toMigrate.length };
  }

  /**
   * Server-side migration: copies root-level _control/ keys to
   * {namespace}/_control/ via OCI copy. Unlike data-key migration,
   * control-plane keys are not tracked in the datastore index, so no
   * index update is needed.
   */
  private async migrateRootControlPlaneToNamespace(
    signal?: AbortSignal,
  ): Promise<{ copied: number; total: number }> {
    if (!this.namespace) return { copied: 0, total: 0 };

    let hasNamespacedIndex = false;
    try {
      const meta = await this.oci.getMetadata(this.indexKey(), signal);
      hasNamespacedIndex = meta.exists;
    } catch {
      // Can't check — skip migration
    }
    if (!hasNamespacedIndex) return { copied: 0, total: 0 };

    const rootControlPrefix = "_control/";
    let listing: Array<{ key: string; size: number; lastModified?: Date }>;
    try {
      listing = await retryWithBackoff(
        () => this.oci.listAllObjects(rootControlPrefix, signal),
        { signal },
      );
    } catch {
      return { copied: 0, total: 0 };
    }

    // The lease, the replication lineage and the format marker belong to the
    // whole datastore and are read at the root whatever the namespace; moving
    // them would look like a lost lease or lineage, or hand a second writer a
    // fence or lineage already in use (swamp-club#3395).
    listing = listing.filter((entry) => !isDatastoreWideControlKey(entry.key));

    if (listing.length === 0) return { copied: 0, total: 0 };

    console.info(
      `[oci-sync] Migrating ${listing.length} control-plane key(s) to namespace "${this.namespace}" (server-side copy)...`,
    );

    const copiedKeys: Set<string> = new Set();
    for (let i = 0; i < listing.length; i += this.pushConcurrency) {
      throwIfAborted(signal);
      const batch = listing.slice(i, i + this.pushConcurrency);
      const results = await Promise.allSettled(
        batch.map((entry) => {
          const dest = `${this.namespace}/${entry.key}`;
          return retryWithBackoff(
            () => this.oci.copyObject(entry.key, dest, signal),
            { signal },
          ).then(() => entry.key);
        }),
      );
      for (const result of results) {
        if (result.status === "fulfilled") copiedKeys.add(result.value);
      }
    }

    if (copiedKeys.size === 0) return { copied: 0, total: listing.length };

    const toDelete = listing.filter((e) => copiedKeys.has(e.key));
    for (let i = 0; i < toDelete.length; i += this.pushConcurrency) {
      throwIfAborted(signal);
      const batch = toDelete.slice(i, i + this.pushConcurrency);
      await Promise.allSettled(
        batch.map((entry) =>
          retryWithBackoff(
            () => this.oci.deleteObject(entry.key, undefined, signal),
            { signal },
          )
        ),
      );
    }

    console.info(
      `[oci-sync] Control-plane migration complete: ${copiedKeys.size}/${listing.length} key(s) moved to "${this.namespace}/"`,
    );
    return { copied: copiedKeys.size, total: listing.length };
  }

  /**
   * Reads `_meta.json`, or null when it is absent. Callers read that null
   * as "no v2 index" and respond by migrating, rebuilding from a partial
   * view, or demoting the bucket back to v1 — all of which overwrite
   * `_meta.json` and drop the partitions it listed. A meta that is
   * present but unreadable must stop them instead, so it throws.
   */
  private async readPartitionMeta(
    signal?: AbortSignal,
  ): Promise<PartitionMeta | null> {
    const { meta, invalid } = await this.readPartitionMetaVersioned(signal);
    if (invalid) {
      throw new Error(
        "[oci-sync] _meta.json is present but is not a recognized v1/v2 index meta. Refusing to rebuild the index from a partial view; repair or remove _meta.json, then retry.",
      );
    }
    return meta;
  }

  /**
   * Reads `_meta.json` along with the etag of the bytes read.
   * `etag` is null when the object is absent (create-only CAS).
   * `invalid` separates "absent" from "present but not a recognized
   * v1/v2 meta" — both yield `meta: null`, and a merge-on-write caller
   * must not treat the second as an empty partition list.
   */
  private async readPartitionMetaVersioned(
    signal?: AbortSignal,
    ns: string | undefined = this.namespace,
  ): Promise<
    { meta: PartitionMeta | null; invalid: boolean; etag: string | null }
  > {
    try {
      const { data, etag } = await retryWithBackoff(
        () => this.oci.getObject(this.metaKey(ns), signal),
        { signal },
      );
      const text = new TextDecoder().decode(data);
      const parsed = JSON.parse(text) as PartitionMeta;
      const valid = (parsed.version === 1 || parsed.version === 2) &&
        Array.isArray(parsed.partitions);
      return {
        meta: valid ? parsed : null,
        invalid: !valid,
        etag: etag ?? null,
      };
    } catch (err) {
      if (err instanceof NotFoundError) {
        return { meta: null, invalid: false, etag: null };
      }
      throw err;
    }
  }

  /**
   * Reads a shard, or null when it is absent. Callers read that null as
   * "partition missing" and either fall back to the monolithic index or
   * skip the partition's entries, so a shard that is present but
   * unreadable throws rather than silently reading as empty.
   */
  private async readShard(
    partitionKey: string,
    signal?: AbortSignal,
    // False for a read that keeps only some rows: its ETag must not vouch for
    // the rest (swamp-club#4102).
    remember = true,
  ): Promise<Record<string, IndexEntry> | null> {
    const { entries, invalid, etag } = await this.readShardVersioned(
      partitionKey,
      signal,
    );
    if (remember && etag) {
      this.shardEtags.set(partitionKey, etag);
    }
    if (invalid) {
      throw new Error(
        `[oci-sync] Index shard "${partitionKey}" is present but is not a recognized v1 shard. Repair or remove it, then retry.`,
      );
    }
    return entries;
  }

  /**
   * Like `readShard`, plus the etag read (null when absent).
   * `invalid` separates "shard absent" from "shard present but not a
   * recognized v1 shard" — both yield `entries: null`, and a
   * merge-on-write caller must not treat the second as an empty
   * starting point.
   */
  private async readShardVersioned(
    partitionKey: string,
    signal?: AbortSignal,
    ns: string | undefined = this.namespace,
  ): Promise<
    {
      entries: Record<string, IndexEntry> | null;
      invalid: boolean;
      etag: string | null;
    }
  > {
    try {
      const { data, etag } = await retryWithBackoff(
        () => this.oci.getObject(this.shardKey(partitionKey, ns), signal),
        { signal },
      );
      const text = new TextDecoder().decode(data);
      const partition = JSON.parse(text) as PartitionIndex;
      const valid = partition.version === 1 && partition.entries != null &&
        typeof partition.entries === "object";
      return {
        entries: valid ? partition.entries : null,
        invalid: !valid,
        etag: etag ?? null,
      };
    } catch (err) {
      if (err instanceof NotFoundError) {
        return { entries: null, invalid: false, etag: null };
      }
      throw err;
    }
  }

  /**
   * This namespace's directory in the local shard cache. An unset namespace
   * gets `default`; a set one gets an `ns-` prefix, so the two never meet.
   */
  private shardCacheDir(): string {
    const ns = this.namespace
      ? `ns-${shardCacheSegment(this.namespace)}`
      : "default";
    return join(this.cachePath, ...SHARD_CACHE_DIR, ns);
  }

  private shardCachePath(partitionKey: string): string {
    return join(
      this.shardCacheDir(),
      `${shardCacheSegment(partitionKey)}.json`,
    );
  }

  /** A shard's local cache entry; null when absent or unreadable. */
  private async readCachedShard(
    partitionKey: string,
  ): Promise<CachedShard | null> {
    try {
      const parsed = JSON.parse(
        await Deno.readTextFile(this.shardCachePath(partitionKey)),
      ) as CachedShard;
      const valid = parsed?.version === 1 &&
        typeof parsed.etag === "string" &&
        parsed.etag.length > 0 &&
        parsed.entries != null && typeof parsed.entries === "object" &&
        !Array.isArray(parsed.entries);
      return valid ? parsed : null;
    } catch {
      return null;
    }
  }

  /**
   * Saves a shard as downloaded, with the etag of that download. A
   * failed save only costs a download next time, so it warns and never
   * throws.
   */
  private async writeCachedShard(
    partitionKey: string,
    etag: string,
    entries: Record<string, IndexEntry>,
  ): Promise<void> {
    try {
      await ensureDir(this.shardCacheDir());
      const cached: CachedShard = { version: 1, etag, entries };
      await atomicWriteTextFile(
        this.shardCachePath(partitionKey),
        JSON.stringify(cached),
      );
    } catch (err) {
      console.warn(
        `[oci-sync] Could not cache index shard "${partitionKey}" locally: ${err}. The next pull downloads it again.`,
      );
    }
  }

  /**
   * Removes cached shards `_meta.json` no longer lists. Reads only this
   * namespace's directory and removes only files named after a partition
   * key, so other namespaces and stray files are left alone.
   */
  private async pruneCachedShards(listed: ReadonlySet<string>): Promise<void> {
    const dir = this.shardCacheDir();
    try {
      for await (const entry of Deno.readDir(dir)) {
        if (!entry.isFile || !entry.name.endsWith(".json")) continue;
        const encoded = entry.name.slice(0, -".json".length);
        let key: string;
        try {
          key = decodeURIComponent(encoded);
        } catch {
          continue;
        }
        if (shardCacheSegment(key) !== encoded || listed.has(key)) continue;
        await Deno.remove(join(dir, entry.name)).catch(() => {});
      }
    } catch {
      // No cache yet, or unreadable: nothing to prune.
    }
  }

  /**
   * Each index shard's current etag, from one listing of the shard
   * prefix, keyed by partition. Null when the listing fails: the caller then
   * downloads every shard, as before swamp-club#2998.
   */
  private async listShardEtags(
    signal?: AbortSignal,
  ): Promise<Map<string, string> | null> {
    const prefix = this.namespace ? `${this.namespace}/_index/` : "_index/";
    try {
      const listed = await retryWithBackoff(
        () => this.oci.listAllObjects(prefix, signal),
        { signal },
      );
      const etags = new Map<string, string>();
      for (const obj of listed) {
        if (!obj.key.startsWith(prefix) || !obj.key.endsWith(".json")) {
          continue;
        }
        const key = obj.key.slice(prefix.length, -".json".length);
        if (key.includes("/")) continue;
        if (obj.etag) etags.set(key, obj.etag);
      }
      return etags;
    } catch (err) {
      if (signal?.aborted) throw err;
      if (!this.shardListWarned) {
        this.shardListWarned = true;
        console.warn(
          `[oci-sync] Could not list index shards (${
            err instanceof Error ? err.message : String(err)
          }); every shard is downloaded instead. Allow storage.objects.list on the bucket to download only changed shards.`,
        );
      }
      return null;
    }
  }

  /**
   * A shard for a whole-index read: the local cache when its etag
   * matches the listed one, else a download, cached at once so an
   * interrupted read keeps what it fetched. Null when the shard is absent.
   * Either way the shard's etag is remembered, as `readShard` does.
   */
  private async readShardCached(
    partitionKey: string,
    listedEtag: string | undefined,
    signal?: AbortSignal,
  ): Promise<{ entries: Record<string, IndexEntry> | null; reused: boolean }> {
    if (listedEtag) {
      const cached = await this.readCachedShard(partitionKey);
      if (cached && cached.etag === listedEtag) {
        this.shardEtags.set(partitionKey, cached.etag);
        return { entries: cached.entries, reused: true };
      }
    }
    const { entries, invalid, etag } = await this.readShardVersioned(
      partitionKey,
      signal,
    );
    if (etag) this.shardEtags.set(partitionKey, etag);
    if (invalid) {
      throw new Error(
        `[oci-sync] Index shard "${partitionKey}" is present but is not a recognized v1 shard. Repair or remove it, then retry.`,
      );
    }
    if (entries !== null && etag) {
      await this.writeCachedShard(partitionKey, etag, entries);
    }
    return { entries, reused: false };
  }

  /**
   * Etag-conditioned write: create-only when `etag` is null
   * (ifMatch=0), otherwise ifMatch=<etag>.
   * Returns null when the precondition failed.
   */
  private async putIfEtagMatch(
    key: string,
    body: Uint8Array,
    etag: string | null,
    signal?: AbortSignal,
  ): Promise<{ etag: string } | null> {
    return await retryWithBackoff(
      () =>
        etag === null
          ? this.oci.putObjectConditional(key, body, signal)
          : this.oci.putObjectCas(key, body, etag, signal),
      { signal },
    );
  }

  /**
   * Commits one writer's index changes as compare-and-swap merges
   * (swamp-club#2245). Each dirty shard is re-read, gets only these
   * upserts/removals, and is written with a etag precondition; a
   * lost race re-reads and re-merges. Then `_meta.json` gets the same
   * treatment: partitions with entries are added, and a partition this
   * call emptied is unlisted only while its shard still carries the
   * etag written here. Empty shards are left in place, matching the
   * S3 extension, where conditional DELETE is unreliable. Serialization
   * never depends on the global lock.
   *
   * Returns the committed commitSeq and whether the remote index matched
   * what this writer already knew (no entries merged in from other
   * writers, and no commits since `baseCommitSeq` but this instance's own).
   * Callers must only arm the sidecar commitSeq fast path when `upToDate` is
   * true.
   *
   * With `ownDelta`, the caller's walk turned every local absence into a
   * delete, so an up-to-date commit counts as this instance's own for a later
   * push's `upToDate` (swamp-club#4102). Only with `acceptOwn` do this
   * instance's own commits since `baseCommitSeq` count as up to date: a push
   * re-checks them after its local index write, and no other caller does.
   *
   * With `keepExisting`, an upsert does not replace an entry the shard already
   * holds, for a writer whose upload came before a peer's newer commit.
   */
  private async commitShardChanges(
    upserts: Record<string, IndexEntry>,
    removals: Iterable<string>,
    baseCommitSeq: number,
    signal?: AbortSignal,
    keepExisting = false,
    ownDelta = false,
    acceptOwn = false,
  ): Promise<{ commitSeq: number; upToDate: boolean }> {
    const changes = new Map<
      string,
      { upserts: Record<string, IndexEntry>; removals: string[] }
    >();
    const changeFor = (rel: string) => {
      const key = OciCacheSyncService.partitionKeyFromPath(rel);
      if (!key) return undefined;
      let change = changes.get(key);
      if (!change) {
        change = { upserts: {}, removals: [] };
        changes.set(key, change);
      }
      return change;
    };
    for (const [rel, entry] of Object.entries(upserts)) {
      const change = changeFor(rel);
      if (change) change.upserts[rel] = entry;
    }
    for (const rel of removals) changeFor(rel)?.removals.push(rel);

    let retries = 0;
    let upToDate = true;
    const known = this.index?.entries ?? {};
    // Shards are written before the meta lists them, so a listed shard that
    // reads absent was lost; writing it would recreate or unlist it.
    const listedMeta = (await this.readPartitionMetaVersioned(signal)).meta;
    const listed = listedMeta?.version === 2
      ? new Set(listedMeta.partitions)
      : new Set<string>();
    // Written shard etag per partition; null when nothing was
    // written because the shard was absent and stayed empty.
    const written = new Map<
      string,
      { etag: string | null; empty: boolean }
    >();

    const commitShard = async (partKey: string) => {
      const change = changes.get(partKey)!;
      for (let attempt = 1;; attempt++) {
        throwIfAborted(signal);
        const { entries, invalid, etag } = await this.readShardVersioned(
          partKey,
          signal,
        );
        // Merging onto `{}` here would CAS-overwrite a shard we can't
        // read with just this push's upserts, destroying the rest of the
        // partition. `assembleIndexFromShards` already refuses to read
        // such a shard; refuse to write it too.
        if (invalid) {
          throw new Error(
            `[oci-sync] Index shard "${partKey}" is not a recognized v1 shard; refusing to overwrite it. The push stays dirty; repair or remove the shard, then retry.`,
          );
        }
        // A null etag on a shard that exists would take the
        // create-only branch below, which can never succeed against it.
        if (entries !== null && etag === null) {
          throw new Error(
            `[oci-sync] OCI returned no etag for index shard "${partKey}"; compare-and-swap needs one to avoid clobbering concurrent writers. The push stays dirty; retry it.`,
          );
        }
        if (entries === null && listed.has(partKey)) {
          throw this.missingShardsError(
            [partKey],
            (listedMeta as PartitionMetaV2).commitSeq,
          );
        }
        const merged: Record<string, IndexEntry> = keepExisting
          ? { ...change.upserts, ...(entries ?? {}) }
          : { ...(entries ?? {}), ...change.upserts };
        for (const rel of change.removals) delete merged[rel];
        for (const rel of Object.keys(merged)) {
          if (isInternalCacheFile(rel)) delete merged[rel];
        }
        const empty = Object.keys(merged).length === 0;
        if (empty && etag === null) {
          written.set(partKey, { etag: null, empty });
          return;
        }
        // An overlapping push may have replaced `known`, so a shard this
        // instance has seen as it stands needs no comparison with it.
        const seen = etag !== null &&
          etag === this.shardEtags.get(partKey);
        const body = new TextEncoder().encode(
          JSON.stringify({ version: 1, entries: merged } as PartitionIndex),
        );
        const result = await this.putIfEtagMatch(
          this.shardKey(partKey),
          body,
          etag,
          signal,
        );
        if (result) {
          written.set(partKey, { etag: result.etag, empty });
          this.shardEtags.set(partKey, result.etag);
          if (seen) return;
          for (const [rel, entry] of Object.entries(merged)) {
            const mine = change.upserts[rel] ?? known[rel];
            if (
              !mine || mine.size !== entry.size || mine.sha256 !== entry.sha256
            ) {
              upToDate = false;
            }
          }
          return;
        }
        if (attempt >= OciCacheSyncService.SHARD_CAS_ATTEMPTS) {
          throw new Error(
            `[oci-sync] Index shard "${partKey}" kept changing under concurrent writers (${attempt} compare-and-swap attempts). The push stays dirty; retry it.`,
          );
        }
        retries++;
        await abortableSleep(casBackoffMs(attempt), signal);
      }
    };

    // A failed shard doesn't un-commit its successful siblings, so stop
    // scheduling new work but still run the meta commit below — otherwise
    // a brand-new partition keeps a committed shard that no reader can
    // see. The failure is rethrown once its partitions are listed.
    const partKeys = [...changes.keys()];
    let shardFailure: unknown;
    for (
      let i = 0;
      i < partKeys.length && shardFailure === undefined;
      i += this.pushConcurrency
    ) {
      const results = await Promise.allSettled(
        partKeys.slice(i, i + this.pushConcurrency).map(commitShard),
      );
      shardFailure = results.find((r) => r.status === "rejected")?.reason;
    }
    // nothing committed, so there is nothing to list and no reason to bump
    if (shardFailure !== undefined && written.size === 0) throw shardFailure;

    for (let attempt = 1;; attempt++) {
      throwIfAborted(signal);
      const { meta, invalid, etag } = await this
        .readPartitionMetaVersioned(signal);
      // Seeding from an empty set here would CAS-overwrite the partition
      // list with only the partitions this call touched, silently
      // unlisting every other one.
      if (invalid) {
        throw new Error(
          `[oci-sync] _meta.json is not a recognized v1/v2 index meta; refusing to overwrite it. Shards are committed but may be unlisted; repair _meta.json, then retry the push.`,
        );
      }
      if (meta !== null && etag === null) {
        throw new Error(
          `[oci-sync] OCI returned no etag for _meta.json; compare-and-swap needs one to avoid clobbering concurrent writers. Shards are committed but may be unlisted; the push stays dirty, retry it.`,
        );
      }
      const v2 = meta?.version === 2 ? meta : null;
      const partitions = new Set(meta?.partitions ?? []);
      for (const [partKey, w] of written) {
        if (!w.empty) {
          partitions.add(partKey);
        } else if (partitions.has(partKey)) {
          const head = await retryWithBackoff(
            () => this.oci.getMetadata(this.shardKey(partKey), signal),
            { signal },
          );
          const current = head.exists ? head.etag ?? undefined : null;
          if (current === w.etag) partitions.delete(partKey);
        }
      }
      const readSeq = v2?.commitSeq ?? 0;
      const newMeta: PartitionMetaV2 = {
        version: 2,
        partitions: [...partitions].sort(),
        commitSeq: readSeq + 1,
      };
      const result = await this.putIfEtagMatch(
        this.metaKey(),
        new TextEncoder().encode(JSON.stringify(newMeta)),
        etag,
        signal,
      );
      if (result) {
        const covered = acceptOwn
          ? this.ownCommitsCover(baseCommitSeq, readSeq)
          : readSeq === baseCommitSeq;
        if (!covered) upToDate = false;
        trace.getActiveSpan()?.setAttribute(
          Attr.DATASTORE_CAS_RETRIES,
          retries,
        );
        // Shards that did commit are now listed; surface the one that
        // didn't so the push stays dirty and gets retried.
        if (shardFailure !== undefined) throw shardFailure;
        if (ownDelta && upToDate) this.recordOwnCommit(newMeta.commitSeq);
        return { commitSeq: newMeta.commitSeq, upToDate };
      }
      if (attempt >= OciCacheSyncService.META_CAS_ATTEMPTS) {
        throw new Error(
          `[oci-sync] _meta.json kept changing under concurrent writers (${attempt} compare-and-swap attempts). Shards are committed but may be unlisted; the push stays dirty, retry it.`,
        );
      }
      retries++;
      await abortableSleep(casBackoffMs(attempt), signal);
    }
  }

  private async writeShard(
    partitionKey: string,
    entries: Record<string, IndexEntry>,
    signal?: AbortSignal,
  ): Promise<void> {
    const partition: PartitionIndex = { version: 1, entries };
    const data = new TextEncoder().encode(JSON.stringify(partition));
    await retryWithBackoff(
      () => this.oci.putObject(this.shardKey(partitionKey), data, signal),
      { signal },
    );
  }

  private async writePartitionMeta(
    meta: PartitionMetaV2,
    signal?: AbortSignal,
  ): Promise<void> {
    const data = new TextEncoder().encode(JSON.stringify(meta));
    await retryWithBackoff(
      () => this.oci.putObject(this.metaKey(), data, signal),
      { signal },
    );
  }

  /**
   * Folds the bucket's shards into the monolith in `this.index`, for a remote
   * with no v2 `_meta.json`. A leftover monolith looks just like a real v1 one
   * there, and shard-first pushes never update it, so a shard can hold commits
   * it lacks. Overwriting those shards would hide the entries from every reader
   * (swamp-club#4192). Returns the shards that held entries.
   */
  private async mergeShardsIntoIndex(
    shardKeys: string[],
    signal?: AbortSignal,
  ): Promise<string[]> {
    const shards: Array<[string, Record<string, IndexEntry>]> = [];
    const batchSize = 10;
    for (let i = 0; i < shardKeys.length; i += batchSize) {
      throwIfAborted(signal);
      const batch = shardKeys.slice(i, i + batchSize);
      const results = await Promise.allSettled(
        batch.map((key) => this.readShard(key, signal)),
      );
      for (let j = 0; j < results.length; j++) {
        const result = results[j];
        if (result.status === "rejected") {
          throwIfAborted(signal);
          // Only a shard that does not parse needs repair. Other failures say
          // nothing about its contents, and removing a healthy shard loses the
          // commits this merge keeps. readShard's own error covers the rest.
          const advice = result.reason instanceof SyntaxError ||
              result.reason instanceof TypeError
            ? ". Repair or remove it, then retry."
            : "";
          throw new Error(
            `[oci-sync] Failed to read shard ${
              batch[j]
            }, refusing to migrate over it: ${
              result.reason instanceof Error
                ? result.reason.message
                : String(result.reason)
            }${advice}`,
          );
        }
        if (result.value) shards.push([batch[j], result.value]);
      }
    }

    // Listed after the reads: an object is uploaded before its index commit, so
    // the listing holds whatever the indexes just read list. Only the prefixes
    // these entries can resolve to, never the whole bucket (swamp-club#2242).
    const rels = new Set(Object.keys(this.index?.entries ?? {}));
    for (const [, entries] of shards) {
      for (const rel of Object.keys(entries)) rels.add(rel);
    }
    const prefixes = this.bulkDiffPrefixes(rels);
    const nsPrefix = this.namespace ? `${this.namespace}/` : "";
    const listAll = async (from: string[]) =>
      (await Promise.all(
        from.map((prefix) =>
          retryWithBackoff(() => this.oci.listAllObjects(prefix, signal), {
            signal,
          })
        ),
      )).flat();
    let listing = await listAll(nsPrefix ? [nsPrefix] : prefixes);
    // A namespaced read falls back to the root key, so the root counts too. A
    // credential scoped to the namespace is denied that listing and cannot tell
    // a deleted entry from one at the root, so it keeps them all. A pull with
    // that credential fails on one whose object really is gone, as it already
    // does on that entry in the monolith. Any other failure stops the migration.
    let rootKnown = true;
    if (nsPrefix) {
      try {
        // concat, as a spread overflows the stack on a large prefix.
        listing = listing.concat(
          await listAll(prefixes.filter((p) => p !== nsPrefix)),
        );
      } catch (err) {
        if (!(err instanceof OciOperationError && err.httpStatusCode === 403)) {
          throw err;
        }
        rootKnown = false;
        console.warn(
          `[oci-sync] Denied listing root keys, so no entry is dropped as deleted, and a pull with this credential fails on any whose object is gone: ${err}`,
        );
      }
    }
    const objects = new Set<string>();
    const foreign = new Set<string>();
    const marker = "/.namespace.json";
    for (const { key } of listing) {
      objects.add(key);
      if (!key.endsWith(marker)) continue;
      const dir = key.slice(0, -marker.length);
      foreign.add(dir.startsWith(nsPrefix) ? dir.slice(nsPrefix.length) : dir);
    }
    if (this.namespace) foreign.delete(this.namespace);
    // A sibling named like one of these does not make the path foreign: every
    // real file under this namespace starts with one of them.
    for (const dir of LAYOUT_SUBDIRS) foreign.delete(dir);
    const hasObject = (rel: string) =>
      !rootKnown || objects.has(this.dataKey(rel)) || objects.has(rel);

    const merged: Record<string, IndexEntry> = {};
    const dropped = new Set<string>();
    for (const [rel, entry] of Object.entries(this.index?.entries ?? {})) {
      if (hasObject(rel)) merged[rel] = entry;
      else dropped.add(rel);
    }
    let kept = 0;
    let foreignSkipped = 0;
    const held: string[] = [];
    for (const [shardKey, entries] of shards) {
      if (Object.keys(entries).length > 0) held.push(shardKey);
      for (const [rel, entry] of Object.entries(entries)) {
        if (!hasObject(rel)) {
          dropped.add(rel);
          continue;
        }
        const current = merged[rel];
        if (!current && isInsideNamespaceDir(rel, foreign)) {
          foreignSkipped++;
          continue;
        }
        // False for an unparseable date, which leaves what is already there.
        if (
          !current ||
          Date.parse(entry.lastModified) > Date.parse(current.lastModified)
        ) {
          merged[rel] = entry;
          kept++;
        }
      }
    }
    this.index = {
      version: 1,
      lastPulled: this.index?.lastPulled ?? new Date().toISOString(),
      entries: merged,
    };
    // Not ||=: the merge can bring in what pullIndex's scrub never saw.
    if (this.scrubIndex()) this.indexMutated = true;
    if (kept > 0 || dropped.size > 0 || foreignSkipped > 0) {
      console.warn(
        `[oci-sync] Merged ${shards.length} shard(s) into the monolith before migrating: ${kept} entry/entries kept from shards, ${dropped.size} dropped with no object in the bucket, ${foreignSkipped} left out as another namespace's`,
      );
    }
    return held;
  }

  async migrateMonolithToShards(
    options?: DatastoreSyncOptions,
  ): Promise<PartitionMetaV2> {
    return await getTracer().startActiveSpan(
      "oci-datastore migrateIndex",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const signal = options?.signal;
          this.bindNamespace(options?.namespace);
          await this.formatGate.ensure(signal);
          const migrateStart = Date.now();
          const existingMeta = await this.readPartitionMeta(signal);
          // Shards are the index on a v2 remote, and with no monolith on any
          // remote. A leftover monolith is stale: shard-first pushes never update
          // it. Reading on would rebuild the shards from it or, with no monolith,
          // reach discovery, which rewrites them from a listing with no sha256.
          // Past this check, a stale monolith cannot be told from a real v1 one,
          // so the merge below keeps what shards hold.
          const monolith = await retryWithBackoff(
            () => this.oci.getMetadata(this.indexKey(), signal),
            { signal },
          );
          const shardsFirst = existingMeta?.version === 2 || !monolith.exists;
          const heldShards = shardsFirst
            ? await this.listShardKeys(signal)
            : [];
          if (shardsFirst && heldShards.length > 0) {
            return await this.recoverMetaFromListing(signal);
          }
          // Every shard the meta lists is gone; reading on would reach
          // discovery or rebuild the shards from a stale monolith.
          if (
            existingMeta?.version === 2 && existingMeta.partitions.length > 0
          ) {
            throw this.missingShardsError(
              existingMeta.partitions,
              existingMeta.commitSeq,
            );
          }
          // Last-synced and local files stay as they are, except on a bucket
          // with no index at all, where discovery writes the one it builds. The
          // next pull compares them with the shards this writes, and the
          // commitSeq below makes sure that pull takes the slow path.
          await this.pullIndex({ forceRemote: true, signal, persist: false });
          const shardKeys = await this.listShardKeys(signal);
          const heldEntries = shardKeys.length > 0
            ? await this.mergeShardsIntoIndex(shardKeys, signal)
            : [];
          const allEntries = this.index?.entries ?? {};
          const entryCount = Object.keys(allEntries).length;

          if (entryCount === 0) {
            for (const key of heldEntries) {
              await this.writeShard(key, {}, signal);
            }
            return await this.recoverMetaFromListing(signal);
          }

          const partitions = OciCacheSyncService.groupEntriesByPartition(
            allEntries,
          );

          let partitionedCount = 0;
          for (const bucket of partitions.values()) {
            partitionedCount += Object.keys(bucket).length;
          }
          if (partitionedCount !== entryCount) {
            const missing = Object.keys(allEntries).filter(
              (rel) => !OciCacheSyncService.partitionKeyFromPath(rel),
            );
            throw new Error(
              `[oci-sync] Migration aborted: ${entryCount} index entries but only ${partitionedCount} could be partitioned. ` +
                `${entryCount - partitionedCount} entry/entries dropped: ${
                  missing.slice(0, 10).join(", ")
                }`,
            );
          }

          console.info(
            `[oci-sync] Migrating monolithic index to shard-first: ${entryCount} entries → ${partitions.size} shard(s)`,
          );

          const partitionKeys: string[] = [];
          for (const [key, entries] of partitions) {
            partitionKeys.push(key);
            await this.writeShard(key, entries, signal);
          }
          // A rebuild from the listing lists every shard, so one left out here
          // must not keep the entries the merge dropped.
          for (const key of heldEntries) {
            if (!partitions.has(key)) await this.writeShard(key, {}, signal);
          }

          const meta: PartitionMetaV2 = {
            version: 2,
            partitions: partitionKeys.sort(),
            commitSeq: OciCacheSyncService.rebuiltCommitSeq(existingMeta),
          };
          await this.writePartitionMeta(meta, signal);
          tracePhase("migration", migrateStart, `shards=${partitions.size}`);
          console.info(
            `[oci-sync] Migration complete: ${partitions.size} shard(s) written, _meta.json v2 with commitSeq=${meta.commitSeq} (${
              Date.now() - migrateStart
            }ms)`,
          );
          return meta;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  private async assembleIndexFromShards(
    signal?: AbortSignal,
  ): Promise<
    {
      entries: Record<string, IndexEntry>;
      commitSeq: number;
      // Every shard was read; see assembleDirtyShardsOnly.
      readKeys: null;
    } | null
  > {
    const meta = await this.readPartitionMeta(signal);
    if (!meta) return null;
    if (meta.version !== 2) return null;

    const v2Meta = meta as PartitionMetaV2;
    const entries: Record<string, IndexEntry> = {};
    const batchSize = 10;
    const assembleStart = Date.now();
    // Download only shards whose etag moved since this cache last read
    // them (swamp-club#2998).
    const listedEtags = await this.listShardEtags(signal);
    let reused = 0;
    let fetched = 0;
    const missing: string[] = [];

    for (let i = 0; i < v2Meta.partitions.length; i += batchSize) {
      throwIfAborted(signal);
      const batch = v2Meta.partitions.slice(i, i + batchSize);
      const results = await Promise.allSettled(
        batch.map((key) =>
          this.readShardCached(key, listedEtags?.get(key), signal)
        ),
      );
      for (let j = 0; j < results.length; j++) {
        const result = results[j];
        if (result.status === "rejected") {
          throw new Error(
            `[oci-sync] Failed to read shard ${batch[j]} after retries: ${
              result.reason instanceof Error
                ? result.reason.message
                : String(result.reason)
            }`,
          );
        }
        const shard = result.value.entries;
        if (shard === null) {
          missing.push(batch[j]);
          continue;
        }
        if (result.value.reused) reused++;
        else fetched++;
        for (const [rel, entry] of Object.entries(shard)) {
          entries[rel] = entry;
        }
      }
    }

    if (missing.length > 0) {
      throw this.missingShardsError(missing, v2Meta.commitSeq);
    }
    await this.pruneCachedShards(new Set(v2Meta.partitions));
    const span = trace.getActiveSpan();
    span?.setAttribute(Attr.DATASTORE_SHARDS_REUSED, reused);
    span?.setAttribute(Attr.DATASTORE_SHARDS_FETCHED, fetched);
    tracePhase(
      "assembleIndexFromShards",
      assembleStart,
      `reused=${reused} fetched=${fetched}`,
    );
    return { entries, commitSeq: v2Meta.commitSeq, readKeys: null };
  }

  /**
   * The partitions that can hold files under a path in `paths`: each path's
   * own key, its listed ancestors and everything listed under it. Not every
   * key returned need be listed.
   */
  private static partitionsForPaths(
    partitions: readonly string[],
    paths: Iterable<string>,
    namespace: string | undefined,
  ): Set<string> {
    const neededKeys = new Set<string>();
    // "--"-joined leading segments of each dirty path. A partition equal
    // to one of these is an ancestor of the dirty path.
    const ancestorKeys = new Set<string>();
    // "--"-joined segments of each whole dirty path. A partition that
    // extends one of these at a "--" boundary lies under the dirty path.
    const dirtyKeys = new Set<string>();
    const nsPrefix = namespace ? `${namespace}/` : "";
    for (const p of paths) {
      // Strip the namespace prefix — partitionKeyFromPath expects bare
      // cache-relative paths (e.g. "data/type/model/file"), not
      // namespace-prefixed ones ("ns/data/type/model/file").
      const bare = nsPrefix && p.startsWith(nsPrefix)
        ? p.substring(nsPrefix.length)
        : p;
      // Keeps keys that are not a "--" join of path segments (`_root`).
      const key = OciCacheSyncService.partitionKeyFromPath(bare);
      if (key) neededKeys.add(key);
      let joined = "";
      for (const segment of bare.split("/")) {
        if (segment === "") continue;
        joined = joined ? `${joined}--${segment}` : segment;
        ancestorKeys.add(joined);
      }
      if (joined) dirtyKeys.add(joined);
    }

    // Match on whole segments, so data/a/b never selects data--a--bc.
    for (const partition of partitions) {
      if (ancestorKeys.has(partition)) {
        neededKeys.add(partition);
        continue;
      }
      for (
        let i = partition.indexOf("--");
        i !== -1;
        i = partition.indexOf("--", i + 2)
      ) {
        if (dirtyKeys.has(partition.substring(0, i))) {
          neededKeys.add(partition);
          break;
        }
      }
    }
    return neededKeys;
  }

  /**
   * Like assembleIndexFromShards but only reads the shards that can hold
   * files under a path in `dirtyPaths`. Returns the partial index (only
   * entries from those shards) and the commitSeq.
   *
   * A dirty path's own partition key is not enough: core marks
   * directories dirty, and a directory's key can differ from its files'
   * keys. A version directory `data/<a>/<b>/<model>/<name>/<N>` maps to
   * the type shard `data--a--b`, but its `raw` and `metadata.yaml` live
   * in the model shard `data--a--b--<model>` (swamp-club #2353). So a
   * partition is read when its `--` segments are a prefix of the dirty
   * path's segments, or the dirty path's segments are a prefix of its.
   */
  private async assembleDirtyShardsOnly(
    dirtyPaths: Iterable<string>,
    signal?: AbortSignal,
  ): Promise<
    {
      entries: Record<string, IndexEntry>;
      commitSeq: number;
      readKeys: ReadonlySet<string>;
    } | null
  > {
    const meta = await this.readPartitionMeta(signal);
    if (!meta) return null;
    if (meta.version !== 2) return null;

    const v2Meta = meta as PartitionMetaV2;
    const neededKeys = OciCacheSyncService.partitionsForPaths(
      v2Meta.partitions,
      dirtyPaths,
      this.namespace,
    );

    if (neededKeys.size === 0) {
      return { entries: {}, commitSeq: v2Meta.commitSeq, readKeys: new Set() };
    }

    // Only read shards that exist in the partition list AND are needed.
    const partitionSet = new Set(v2Meta.partitions);
    const toRead = [...neededKeys].filter((k) => partitionSet.has(k));

    const entries: Record<string, IndexEntry> = {};
    const batchSize = 10;
    const missing: string[] = [];

    for (let i = 0; i < toRead.length; i += batchSize) {
      throwIfAborted(signal);
      const batch = toRead.slice(i, i + batchSize);
      const results = await Promise.allSettled(
        batch.map((key) => this.readShard(key, signal)),
      );
      for (let j = 0; j < results.length; j++) {
        const result = results[j];
        if (result.status === "rejected") {
          throw new Error(
            `[oci-sync] Failed to read shard ${batch[j]} after retries: ${
              result.reason instanceof Error
                ? result.reason.message
                : String(result.reason)
            }`,
          );
        }
        if (result.value === null) {
          missing.push(batch[j]);
          continue;
        }
        for (const [rel, entry] of Object.entries(result.value)) {
          entries[rel] = entry;
        }
      }
    }

    if (missing.length > 0) {
      throw this.missingShardsError(missing, v2Meta.commitSeq);
    }
    return { entries, commitSeq: v2Meta.commitSeq, readKeys: new Set(toRead) };
  }

  /**
   * Reads shards `meta` lists (all of them, or `keys` among them) and throws
   * IndexShardMissingError naming every absent one. Writes nothing, locally or
   * remotely, and never falls back to discovery or a meta rebuild.
   */
  private async readListedShards(
    meta: PartitionMetaV2,
    keys?: readonly string[],
    signal?: AbortSignal,
    ns: string | undefined = this.namespace,
  ): Promise<
    Map<string, { entries: Record<string, IndexEntry>; version: string | null }>
  > {
    const listed = new Set(meta.partitions);
    const toRead = (keys ?? meta.partitions).filter((key) => listed.has(key));
    const shards = new Map<
      string,
      { entries: Record<string, IndexEntry>; version: string | null }
    >();
    const missing: string[] = [];
    const batchSize = 10;
    for (let i = 0; i < toRead.length; i += batchSize) {
      throwIfAborted(signal);
      const batch = toRead.slice(i, i + batchSize);
      const results = await Promise.all(
        batch.map((key) => this.readShardVersioned(key, signal, ns)),
      );
      for (let j = 0; j < results.length; j++) {
        const result = results[j];
        if (result.invalid) {
          throw new Error(
            `[oci-sync] Index shard "${
              batch[j]
            }" is present but is not a recognized v1 shard. Repair or remove it, then retry.`,
          );
        }
        if (result.entries === null) missing.push(batch[j]);
        else {
          shards.set(batch[j], {
            entries: result.entries,
            version: result.etag ?? null,
          });
        }
      }
    }
    if (missing.length > 0) {
      throw this.missingShardsError(missing, meta.commitSeq, ns);
    }
    return shards;
  }

  /** The keys of the `_index/` shards the bucket holds, `_meta.json` aside. */
  private async listShardKeys(signal?: AbortSignal): Promise<string[]> {
    const prefix = this.namespace ? `${this.namespace}/_index/` : "_index/";
    const listing = await retryWithBackoff(
      () => this.oci.listAllObjects(prefix, signal),
      { signal },
    );
    const keys: string[] = [];
    for (const entry of listing) {
      const name = entry.key.replace(prefix, "");
      if (name === "_meta.json" || !name.endsWith(".json")) continue;
      keys.push(name.slice(0, -5));
    }
    return keys.sort();
  }

  /**
   * The commitSeq a rebuilt `_meta.json` starts from. It must never equal one
   * a sidecar armed before the rebuild, or the pull fast path would skip every
   * commit since. The old value may be gone, so the clock covers that case.
   */
  private static rebuiltCommitSeq(existing: PartitionMeta | null): number {
    const seq = existing?.version === 2
      ? (existing as PartitionMetaV2).commitSeq
      : 0;
    return Math.max(Date.now(), seq + 1);
  }

  /**
   * Rewrites `_meta.json` from the shards the bucket holds. Listing after the
   * read, under a compare-and-swap on it, keeps a partition a concurrent writer
   * lists: its shard is written before its meta, so the listing has it, and a
   * meta that changed since the read fails the swap and is read again.
   */
  private async recoverMetaFromListing(
    signal?: AbortSignal,
  ): Promise<PartitionMetaV2> {
    for (let attempt = 1;; attempt++) {
      const { meta: existing, invalid, etag } = await this
        .readPartitionMetaVersioned(signal);
      if (invalid) {
        throw new Error(
          "[oci-sync] _meta.json is not a recognized v1/v2 index meta; refusing to overwrite it. Repair or remove _meta.json, then retry.",
        );
      }
      const partitionKeys = await this.listShardKeys(signal);
      // Rebuilding from the listing would unlist these and drop their entries,
      // and the higher commitSeq would make every peer delete its copies.
      if (existing?.version === 2) {
        const held = new Set(partitionKeys);
        const absent = existing.partitions.filter((key) => !held.has(key));
        if (absent.length > 0) {
          throw this.missingShardsError(absent, existing.commitSeq);
        }
      }
      const meta: PartitionMetaV2 = {
        version: 2,
        partitions: partitionKeys,
        commitSeq: OciCacheSyncService.rebuiltCommitSeq(existing),
      };
      const result = await this.putIfEtagMatch(
        this.metaKey(),
        new TextEncoder().encode(JSON.stringify(meta)),
        etag,
        signal,
      );
      if (result) {
        console.warn(
          `[oci-sync] Rebuilt _meta.json from _index/ listing: ${partitionKeys.length} shard(s)`,
        );
        return meta;
      }
      if (attempt >= OciCacheSyncService.META_CAS_ATTEMPTS) {
        throw new Error(
          `[oci-sync] _meta.json kept changing under concurrent writers (${attempt} compare-and-swap attempts); retry migrate-index.`,
        );
      }
      await abortableSleep(casBackoffMs(attempt), signal);
    }
  }

  /**
   * Keeps a v2 remote v2 after contamination repair deleted foreign objects:
   * a strictly greater commitSeq, so an armed sidecar cannot fast-path over the
   * repair, and no shard belonging to a foreign namespace.
   */
  private async rebuildMetaAfterContamination(
    prior: PartitionMeta | null,
    foreign: ReadonlySet<string>,
    signal?: AbortSignal,
  ): Promise<void> {
    let partitions: string[] = [];
    let dropped: string[] = [];
    for (let attempt = 1;; attempt++) {
      const { meta, invalid, etag } = await this
        .readPartitionMetaVersioned(
          signal,
        );
      if (invalid || meta?.version !== 2) {
        throw new Error(
          "[oci-sync] _meta.json is no longer a v2 index meta; refusing to overwrite it. Run `swamp datastore migrate-index`, then retry.",
        );
      }
      // From the meta just read, so a partition a concurrent writer listed
      // after this repair started stays listed.
      partitions = meta.partitions.filter((key) => !foreign.has(key));
      dropped = meta.partitions.filter((key) => foreign.has(key));
      const newest = Math.max(
        (prior as PartitionMetaV2 | null)?.commitSeq ?? 0,
        (meta as PartitionMetaV2).commitSeq ?? 0,
      );
      const next: PartitionMetaV2 = {
        version: 2,
        partitions,
        commitSeq: Math.max(Date.now(), newest + 1),
      };
      const result = await this.putIfEtagMatch(
        this.metaKey(),
        new TextEncoder().encode(JSON.stringify(next)),
        etag,
        signal,
      );
      if (result) break;
      if (attempt >= OciCacheSyncService.META_CAS_ATTEMPTS) {
        throw new Error(
          `[oci-sync] _meta.json kept changing under concurrent writers (${attempt} compare-and-swap attempts); retry the repair.`,
        );
      }
      await abortableSleep(casBackoffMs(attempt), signal);
    }
    // Only shards just unlisted and foreign ones. A shard no meta lists may be
    // one a writer has created and is about to list, and deleting it would make
    // every later read of the index fail.
    const doomed = new Set(dropped);
    for (const key of await this.listShardKeys(signal)) {
      if (foreign.has(key)) doomed.add(key);
    }
    for (const key of doomed) {
      try {
        await retryWithBackoff(
          () => this.oci.deleteObject(this.shardKey(key), undefined, signal),
          { signal },
        );
      } catch (err) {
        console.warn(
          `[oci-sync] Could not delete index shard ${key}: ${err}`,
        );
      }
    }
  }

  /**
   * Loads the sidecar from disk on first call and caches the result.
   * Returns null on missing file, parse failure, version mismatch, or
   * any field-shape mismatch — every fall-through case is silent and
   * leaves the slow path responsible. Bad sidecars must NEVER throw:
   * the safest fast-path failure mode is "fast path unavailable", not
   * "sync crashes on a stale sidecar".
   */
  private async loadSyncState(): Promise<DatastoreSyncState | null> {
    if (this.syncStateLoaded) return this.syncState;
    this.syncStateLoaded = true;
    try {
      const text = await Deno.readTextFile(this.syncStatePath);
      const parsed = JSON.parse(text);
      if (
        typeof parsed.remoteIndexEtag === "string" &&
        typeof parsed.lastVerifiedAt === "string" &&
        typeof parsed.localDirty === "boolean"
      ) {
        if (parsed.version === 2) {
          const v2 = parsed as DatastoreSyncStateV2;
          this.syncState = v2;
          if (Array.isArray(v2.dirtyPaths)) {
            // A listed path that escapes the cache is dropped, as markDirty
            // would refuse it, so a tampered sidecar cannot point a walk
            // outside the cache.
            this.dirtyPaths = new Map();
            for (const p of v2.dirtyPaths) {
              if (typeof p !== "string") continue;
              const key = cacheRelativeKey(
                this.cachePath,
                normalize(join(this.cachePath, p)),
              );
              if (key !== undefined && key !== "") this.dirtyPaths.set(key, 0);
            }
          }
          this.bulkInvalidated = !!v2.bulkInvalidated;
          this.dirtyPathsOverflowed = !!v2.dirtyPathsOverflowed;
          this.lazyPullActive = !!v2.lazyPullActive;
          this.lastCatalogHash = v2.lastCatalogHash ?? null;
        } else if (parsed.version === 1) {
          this.syncState = parsed as DatastoreSyncStateV1;
        }
      }
    } catch {
      // Missing/corrupt/unreadable — treat as no sidecar (safe default).
    }
    return this.syncState;
  }

  /**
   * Persist the sidecar atomically. Writes run one at a time, in call order,
   * so an older write can never land over a newer one; a failed write does
   * not stop the ones queued after it. Each write takes its dirty fields
   * from the live marks when it runs, not from when `state` was built, so a
   * mark made while a push awaited is never overwritten by the push's
   * older view (swamp-club #3860). `this.syncState` is updated at once, for
   * readers in this process, and again to exactly what the latest write
   * persisted.
   */
  private writeSyncState(state: DatastoreSyncState): Promise<void> {
    const seq = ++this.syncStateWriteSeq;
    this.syncState = this.withLiveDirtyState(state);
    this.syncStateLoaded = true;
    const run = this.syncStateWrites.then(async () => {
      const live = this.withLiveDirtyState(state);
      if (seq === this.syncStateWriteSeq) this.syncState = live;
      await ensureDir(this.cachePath);
      await atomicWriteTextFile(
        this.syncStatePath,
        JSON.stringify(live, null, 2),
      );
    });
    this.syncStateWrites = run.catch(() => {});
    return run;
  }

  /**
   * `state` with its dirty fields replaced by the live marks: a sidecar
   * says dirty while any mark remains, whatever its writer last saw.
   */
  private withLiveDirtyState(state: DatastoreSyncState): DatastoreSyncState {
    if (state.version !== 2) return state;
    return {
      ...state,
      localDirty: state.localDirty || this.hasDirtyMarks(),
      dirtyPaths: [...this.dirtyPaths.keys()],
      bulkInvalidated: this.bulkInvalidated,
      dirtyPathsOverflowed: this.dirtyPathsOverflowed,
    };
  }

  private hasDirtyMarks(): boolean {
    return this.dirtyPaths.size > 0 || this.bulkInvalidated ||
      this.dirtyPathsOverflowed;
  }

  /**
   * Loads the own mtime record on first call; concurrent first callers
   * share one load. A corrupt or unreadable file is an empty record: every
   * same-size file is then hashed, never trusted. A missing file is seeded
   * once, after the namespace is bound, by {@link seedOwnMtimes}.
   */
  private async loadOwnMtimes(): Promise<Map<string, OwnMtimeRecord>> {
    this.ownMtimesLoad ??= this.readOwnMtimes();
    const records = await this.ownMtimesLoad;
    if (this.ownMtimesSeedPending && this.namespaceBound) {
      this.ownMtimesSeeding ??= this.seedOwnMtimes(records);
      await this.ownMtimesSeeding;
    }
    return records;
  }

  private async readOwnMtimes(): Promise<Map<string, OwnMtimeRecord>> {
    let records = new Map<string, OwnMtimeRecord>();
    try {
      records = parseOwnMtimes(
        JSON.parse(await Deno.readTextFile(this.ownMtimesPath)),
      );
    } catch (err) {
      // Missing — seed it (swamp-club#3550). Corrupt/unreadable — start
      // empty and never seed, so foreign mtimes are never re-trusted.
      if (err instanceof Deno.errors.NotFound) this.ownMtimesSeedPending = true;
    }
    this.ownMtimes = records;
    return records;
  }

  /**
   * Seeds a missing own record, once per cache, from the index this copy
   * last synced. Only entries without a sha256 are seeded, and only when the
   * local file still has the entry's size and localMtime. Such entries have
   * no hash to fall back on, so a cache upgraded from before
   * swamp-club#3546 would otherwise keep an unchanged legacy file a peer
   * deleted, then push it back, and re-push every other one
   * (swamp-club#3550). This trusts them exactly as before #3546, including
   * pullChanged's size-only localMtime reconcile. Entries with a sha256 are
   * hashed instead. Runs only once the namespace is bound, so local paths
   * resolve, and must run before the on-disk index is first replaced (see
   * {@link beforeIndexWrite}). The record is written straight away: from
   * then on a missing entry means "not verified", never "seed again".
   */
  private async seedOwnMtimes(
    records: Map<string, OwnMtimeRecord>,
  ): Promise<void> {
    const entries = Object.entries(await this.readLastSyncedEntries() ?? {})
      .filter(([rel, entry]) =>
        !entry.sha256 && entry.localMtime && !isInternalCacheFile(rel)
      );
    for (let i = 0; i < entries.length; i += this.pullConcurrency) {
      await Promise.all(
        entries.slice(i, i + this.pullConcurrency).map(async ([rel, entry]) => {
          try {
            const stat = await Deno.stat(
              assertSafePath(this.cachePath, this.localRelPath(rel)),
            );
            const mtime = stat.mtime?.toISOString();
            if (
              stat.isFile && stat.size === entry.size && mtime &&
              mtime === entry.localMtime && !records.has(rel)
            ) {
              records.set(rel, { mtime, size: entry.size });
            }
          } catch {
            // Missing or unsafe path — not seeded.
          }
        }),
      );
    }
    this.ownMtimesSeedPending = false;
    this.ownMtimesDirty = true;
    await this.flushOwnMtimes();
  }

  /**
   * Call before replacing the on-disk index, so a pending seed reads the
   * index this copy last synced, not a remote payload that has lost
   * peer-deleted entries and carries pushers' mtimes (swamp-club#3550).
   */
  private async beforeIndexWrite(): Promise<void> {
    await this.loadOwnMtimes();
  }

  /**
   * Returns this copy's record for `rel` when the file still has the
   * recorded size and mtime, so its content is the recorded one. With
   * `settled`, a file written within the last second does not match: on a
   * coarse-mtime filesystem a same-size rewrite in that second keeps the
   * mtime. Callers that can hash instead, or that destroy the file, pass it.
   */
  private async ownRecordFor(
    rel: string,
    stat: Deno.FileInfo,
    settled: boolean,
  ): Promise<OwnMtimeRecord | undefined> {
    if (!stat.mtime) return undefined;
    if (settled && Date.now() - stat.mtime.getTime() < 1000) return undefined;
    const rec = (await this.loadOwnMtimes()).get(rel);
    if (
      !rec || rec.size !== stat.size || rec.mtime !== stat.mtime.toISOString()
    ) {
      return undefined;
    }
    return rec;
  }

  /** Records that this copy's `rel`, as `stat` sees it, has `sha256`. */
  private async recordOwnMtime(
    rel: string,
    stat: Deno.FileInfo,
    sha256: string | undefined,
    readVersion?: string,
  ): Promise<void> {
    if (!stat.mtime) return;
    const records = await this.loadOwnMtimes();
    const held = rel.startsWith(RUN_RECORD_PREFIX)
      ? heldAfter(records.get(rel), sha256)
      : [];
    records.set(rel, {
      mtime: stat.mtime.toISOString(),
      size: stat.size,
      sha256,
      ...(held.length > 0 ? { held } : {}),
      ...(readVersion ? { readVersion } : {}),
    });
    this.ownMtimesDirty = true;
  }

  /** The local and remote copies match, so nothing earlier is needed. */
  private async clearOwnHistory(rel: string): Promise<void> {
    const rec = (await this.loadOwnMtimes()).get(rel);
    if (!rec?.held) return;
    delete rec.held;
    this.ownMtimesDirty = true;
  }

  /**
   * Whether an unscoped pull must keep this run record rather than put the
   * bucket's copy over it (swamp-club#4411). The file is kept when a writer has
   * marked it, or when this copy has already held the remote's content and has
   * moved on from it: a pull cannot be bringing anything newer. Only a mark on
   * the file itself counts: core marks a directory when it removes a run, which
   * says nothing about the records beside it. Remote content
   * this copy never held is another clone's, so it replaces the file. That is
   * why the sidecar's bulk flag is no signal here: under it a stale copy of a
   * peer's record would be kept, and the next push would send it back over the
   * peer's newer one. Clocks and sizes prove nothing either way.
   *
   * Resolves to why the file is kept: "changed" holds local writes nothing has
   * marked, "behind" is a copy this cache already pushed that the bucket has not
   * caught up to, and "marked" is a writer's mark.
   */
  private async runRecordKeep(
    rel: string,
    stat: Deno.FileInfo,
    current: () => Promise<PullGuardState>,
  ): Promise<"no" | "marked" | "behind" | "changed"> {
    if (!rel.startsWith(RUN_RECORD_PREFIX) || !stat.isFile) return "no";
    const { marks, own } = await current();
    const local = this.localRelPath(rel);
    if (this.dirtyPaths.has(local) || marks.has(local)) return "marked";
    const sha256 = this.index?.entries[rel]?.sha256;
    if (!sha256) return "no";
    const mine = (await this.loadOwnMtimes()).get(rel);
    let keep = false;
    let changed = true;
    for (const rec of [mine, own.get(rel)]) {
      if (!rec) continue;
      const differs = rec.size !== stat.size ||
        rec.mtime !== stat.mtime?.toISOString();
      if (!rec.held?.includes(sha256) && !(rec.sha256 === sha256 && differs)) {
        continue;
      }
      keep = true;
      if (!differs) changed = false;
    }
    if (!keep) return "no";
    return changed ? "changed" : "behind";
  }

  /**
   * What another process on this cache has written since this service loaded:
   * the writer of a live run usually is one. Read only, and never merged into
   * this service's own state. An unreadable file counts as nothing recorded.
   */
  private async readPullGuardState(): Promise<PullGuardState> {
    let marks = new Set<string>();
    let own = new Map<string, OwnMtimeRecord>();
    try {
      const sidecar = JSON.parse(await Deno.readTextFile(this.syncStatePath));
      if (Array.isArray(sidecar?.dirtyPaths)) {
        marks = new Set(
          sidecar.dirtyPaths.filter((p: unknown) => typeof p === "string"),
        );
      }
    } catch { /* nothing recorded */ }
    try {
      own = parseOwnMtimes(
        JSON.parse(await Deno.readTextFile(this.ownMtimesPath)),
      );
    } catch { /* nothing recorded */ }
    return { marks, own };
  }

  private async forgetOwnMtime(rel: string): Promise<void> {
    if ((await this.loadOwnMtimes()).delete(rel)) this.ownMtimesDirty = true;
  }

  /**
   * Persists the own mtime record when it changed. Never throws: a lost
   * record only costs a re-hash, never a wrong skip. Concurrent processes
   * may overwrite each other's writes with the same outcome.
   */
  private async flushOwnMtimes(): Promise<void> {
    // While a seed is pending, writing the file would mark it done.
    if (
      !this.ownMtimes || !this.ownMtimesDirty || this.ownMtimesSeedPending
    ) {
      return;
    }
    this.ownMtimesDirty = false;
    try {
      await ensureDir(this.cachePath);
      await atomicWriteTextFile(
        this.ownMtimesPath,
        JSON.stringify({
          version: 1,
          files: Object.fromEntries(this.ownMtimes),
        }),
      );
    } catch {
      this.ownMtimesDirty = true;
    }
  }

  /** Build a v2 sidecar snapshot from current in-memory state. */
  private buildV2State(
    overrides?: Partial<
      Pick<
        DatastoreSyncStateV2,
        "localDirty" | "bulkInvalidated" | "lazyPullActive"
      >
    >,
  ): DatastoreSyncStateV2 {
    const current = this.syncState;
    const v2Current = current?.version === 2
      ? current as DatastoreSyncStateV2
      : undefined;
    return {
      version: 2,
      remoteIndexEtag: current?.remoteIndexEtag ?? "",
      lastVerifiedAt: current?.lastVerifiedAt ?? "",
      localDirty: overrides?.localDirty ?? current?.localDirty ?? false,
      dirtyPaths: [...this.dirtyPaths.keys()],
      bulkInvalidated: overrides?.bulkInvalidated ?? this.bulkInvalidated,
      lazyPullActive: overrides?.lazyPullActive ?? this.lazyPullActive,
      dirtyPathsOverflowed: this.dirtyPathsOverflowed,
      lastCatalogHash: this.lastCatalogHash ?? undefined,
      dataKeyMigrated: v2Current?.dataKeyMigrated,
      controlPlaneKeysMigrated: v2Current?.controlPlaneKeysMigrated,
      commitSeq: v2Current?.commitSeq,
    };
  }

  async markDirty(options?: DatastoreSyncOptions): Promise<void> {
    const current = await this.loadSyncState();
    const relPath = options?.relPath;

    if (relPath) {
      // A pull after a failed push can leave paths listed (or the bulk
      // flag set) under a clean sidecar. Skip the write only while the
      // sidecar still says dirty, or the next push takes the zero-diff
      // fast path and drops the change.
      const alreadyDirty = current?.localDirty === true;
      if (this.bulkInvalidated) {
        // The path is not listed while the bulk flag stands, so the bulk
        // mark carries it: a push already walking must not clear the flag
        // (swamp-club #3860). Under overflow it may be a deletion, which
        // only the overflow walk reconciles.
        this.bulkGen++;
        if (this.dirtyPathsOverflowed) this.overflowGen++;
        if (alreadyDirty) return;
        await this.writeSyncState(
          this.buildV2State({ localDirty: true, bulkInvalidated: true }),
        );
        return;
      }
      const resolved = normalize(join(this.cachePath, relPath));
      const normalizedRel = cacheRelativeKey(this.cachePath, resolved);
      if (normalizedRel === undefined) {
        this.bulkInvalidated = true;
        this.bulkGen++;
        await this.writeSyncState(
          this.buildV2State({ localDirty: true, bulkInvalidated: true }),
        );
        return;
      }
      if (this.dirtyPaths.has(normalizedRel)) {
        // A re-mark: a push that walked this path before the new write
        // must not clear it (swamp-club #3860).
        this.dirtyPaths.set(normalizedRel, ++this.markGen);
        if (alreadyDirty) return;
        await this.writeSyncState(this.buildV2State({ localDirty: true }));
        return;
      }
      if (this.dirtyPaths.size >= DIRTY_PATHS_CAP) {
        this.bulkInvalidated = true;
        this.bulkGen++;
        this.dirtyPathsOverflowed = true;
        this.overflowGen++;
        await this.writeSyncState(
          this.buildV2State({ localDirty: true, bulkInvalidated: true }),
        );
        return;
      }
      this.dirtyPaths.set(normalizedRel, ++this.markGen);
      await this.writeSyncState(this.buildV2State({ localDirty: true }));
      return;
    }

    this.bulkGen++;
    if (current?.localDirty === true && this.bulkInvalidated) return;
    this.bulkInvalidated = true;
    await this.writeSyncState(
      this.buildV2State({ localDirty: true, bulkInvalidated: true }),
    );
  }

  /**
   * The dirty marks as they stand, for a push about to walk them. Taken
   * before the push reads anything, so every mark made after it is newer
   * than the walk (swamp-club #3860).
   */
  private takeDirtySnapshot(): DirtySnapshot {
    return {
      paths: new Map(this.dirtyPaths),
      bulkInvalidated: this.bulkInvalidated,
      bulkGen: this.bulkGen,
      overflowed: this.dirtyPathsOverflowed,
      overflowGen: this.overflowGen,
      unhandled: new Set(),
      incomplete: false,
    };
  }

  /** preparePush's control-plane key migration, recorded in the sidecar. */
  private async migrateControlPlaneForPush(
    signal: AbortSignal | undefined,
  ): Promise<void> {
    const { copied, total } = await this.migrateRootControlPlaneToNamespace(
      signal,
    );
    try {
      const sidecar = this.buildV2State();
      if (total === 0 || copied === total) {
        sidecar.controlPlaneKeysMigrated = true;
      }
      await this.writeSyncState(sidecar);
    } catch { /* non-fatal */ }
  }

  /**
   * Takes the index lock, waiting for every earlier holder. Returns its
   * release. A wait the signal aborts gives its turn up at once: the next
   * waiter still queues behind the holder before it (swamp-club#5586).
   */
  private async acquireIndexLock(
    signal: AbortSignal | undefined,
  ): Promise<() => void> {
    const before = this.indexLockTail;
    let release!: () => void;
    const held = new Promise<void>((resolve) => (release = resolve));
    this.indexLockTail = before.then(() => held);
    try {
      await waitUnlessAborted(before, signal);
    } catch (err) {
      release();
      throw err;
    }
    return release;
  }

  /** As `acquireIndexLock`, recording the wait as a commit phase. */
  private async acquireIndexLockTraced(
    signal: AbortSignal | undefined,
  ): Promise<() => void> {
    const start = Date.now();
    const release = await this.acquireIndexLock(signal);
    tracePhase("commitPush.indexLock", start);
    return release;
  }

  /**
   * Merges a pushChanged's uploads and deletes into `index`. Called with the
   * index lock held. It never creates an index: one holding only this push's
   * entries would pass the completeness check and, written back, drop every
   * other entry (swamp-club#5606).
   */
  private mergePushIntoIndex(
    index: DatastoreIndex,
    upserts: Record<string, IndexEntry>,
    removals: Iterable<string>,
    touchLastPulled: boolean,
  ): void {
    for (const [rel, entry] of Object.entries(upserts)) {
      index.entries[rel] = entry;
    }
    for (const rel of removals) delete index.entries[rel];
    if (touchLastPulled) index.lastPulled = new Date().toISOString();
  }

  /**
   * pushChanged's v1 clean mark: records `etag` as the verified baseline
   * when the cache holds every index entry. Reads the index a concurrent
   * prepare may be replacing, so it holds the index lock; nothing in it calls
   * OCI (swamp-club#5606).
   */
  private async markSyncedIfComplete(
    etag: string,
    snap: DirtySnapshot,
    index?: DatastoreIndex,
  ): Promise<void> {
    const release = await this.acquireIndexLock(undefined);
    try {
      if (await this.localHasAllRemoteEntries(index ?? this.index)) {
        try {
          await this.markSynced(etag, snap);
        } catch {
          // Non-fatal: sidecar update is opportunistic.
        }
      }
    } finally {
      release();
    }
  }

  /** A snapshot for a push that walked nothing: it clears no mark. */
  private emptyDirtySnapshot(): DirtySnapshot {
    return {
      paths: new Map(),
      bulkInvalidated: false,
      bulkGen: this.bulkGen,
      overflowed: false,
      overflowGen: this.overflowGen,
      unhandled: new Set(),
      incomplete: false,
    };
  }

  /** True when the snapshot's walk turned every local absence into a delete. */
  private static snapshotReconcilesDeletions(snap: DirtySnapshot): boolean {
    if (snap.incomplete || snap.unhandled.size > 0) return false;
    return snap.overflowed || (!snap.bulkInvalidated && snap.paths.size > 0);
  }

  /**
   * Clears the marks a push handled: each snapshot path whose etag is
   * unchanged and that the push finished, the bulk flag when no bulk mark
   * came since the snapshot, and the overflow flag likewise. A whole-cache
   * walk that skipped a vanished file clears nothing. Returns whether
   * any mark remains, which is what `localDirty` must say (swamp-club
   * #3860).
   */
  private clearHandledMarks(snap: DirtySnapshot): boolean {
    // An incomplete whole-cache walk handled none of its marks.
    if (!snap.incomplete) {
      for (const [path, gen] of snap.paths) {
        if (snap.unhandled.has(path)) continue;
        if (this.dirtyPaths.get(path) === gen) this.dirtyPaths.delete(path);
      }
      if (snap.bulkInvalidated && this.bulkGen === snap.bulkGen) {
        this.bulkInvalidated = false;
      }
      if (snap.overflowed && this.overflowGen === snap.overflowGen) {
        this.dirtyPathsOverflowed = false;
      }
    }
    return this.hasDirtyMarks();
  }

  /** Whether every commit after `from`, up to `to`, is this instance's own. */
  private ownCommitsCover(from: number | undefined, to: number): boolean {
    if (from === undefined || from > to) return false;
    for (let seq = from + 1; seq <= to; seq++) {
      if (!this.ownCommits.has(seq)) return false;
    }
    return true;
  }

  private recordOwnCommit(commitSeq: number): void {
    this.ownCommits.add(commitSeq);
    if (this.ownCommits.size > OciCacheSyncService.OWN_COMMITS_CAP) {
      this.ownCommits.delete(this.ownCommits.values().next().value!);
    }
  }

  /**
   * What to arm at `seq`: not below a newer commit of this instance's that
   * armed first, as an overlapping push can (swamp-club#4102).
   */
  private armedCommitSeq(seq: number, current: number | undefined): number {
    return current !== undefined && current > seq &&
        this.ownCommits.has(current)
      ? current
      : seq;
  }

  /** Whether `rel` lies at or under a path with a live per-path dirty mark. */
  private isMarkedPath(rel: string): boolean {
    const local = this.localRelPath(rel);
    if (this.dirtyPaths.has(local)) return true;
    for (
      let i = local.indexOf("/");
      i !== -1;
      i = local.indexOf("/", i + 1)
    ) {
      if (this.dirtyPaths.has(local.slice(0, i))) return true;
    }
    return false;
  }

  /**
   * The local index file's mtime in ms, or null with no local index yet
   * (e.g. first push against an empty cache).
   */
  private async localIndexMtimeMs(): Promise<number | null> {
    try {
      const stat = await Deno.stat(this.indexPath);
      return stat.mtime?.getTime() ?? 0;
    } catch {
      return null;
    }
  }

  /**
   * Record a verified-clean state: the local cache matches the remote
   * index whose etag is `remoteIndexEtag`. Empty/zero
   * etags are rejected — they can't be fingerprints, so saving
   * one would make every subsequent fast-path comparison succeed
   * spuriously.
   *
   * Correctness invariant (swamp-club #168): `remoteIndexEtag`
   * MUST come from the same GET response (`etag` header
   * on the object GET) that delivered the bytes we verified the
   * local cache against, OR from our own putObject response for the
   * bytes we just wrote. A standalone post-walk `getMetadata` is
   * TOCTOU-racy: a concurrent writer can bump the remote index
   * between our GET and our metadata call, and recording their
   * etag as ours would mask their data on the next fast-path
   * sync until any future mutation invalidates. Callers must thread
   * the fingerprint through `pullIndex`'s return value (or use
   * `putResult.etag` in the writeback path) — never re-
   * `getMetadata` for it.
   *
   * `lastVerifiedAt` is forced strictly past the local index file's
   * mtime (by 1 ms when the wall clock would otherwise tie). The
   * fast-path probe uses `>=` to bail on any local edit, so a tied
   * timestamp would spuriously bail out of the happy path on fast
   * machines — paying the slow path on every second sync.
   */
  private async markSynced(
    remoteIndexEtag: string,
    handled: DirtySnapshot | "pull",
  ): Promise<void> {
    if (!remoteIndexEtag || remoteIndexEtag === "0") return;
    let baselineMs = Date.now();
    const mtimeMs = await this.localIndexMtimeMs();
    if (mtimeMs !== null && mtimeMs >= baselineMs) baselineMs = mtimeMs + 1;
    // A pull records the remote it verified against but keeps a cache
    // with unpushed changes dirty, so the next push still sends them. Read
    // after the stat above: a mark made while it ran is a change too
    // (swamp-club #3860). A push clears only the marks it handled.
    let localDirty: boolean;
    if (handled === "pull") {
      localDirty = this.syncState?.localDirty === true;
      if (!localDirty) {
        this.dirtyPaths.clear();
        this.bulkInvalidated = false;
        this.dirtyPathsOverflowed = false;
      }
    } else {
      localDirty = this.clearHandledMarks(handled);
    }
    await this.writeSyncState({
      version: 2,
      remoteIndexEtag,
      lastVerifiedAt: new Date(baselineMs).toISOString(),
      localDirty,
      dirtyPaths: [...this.dirtyPaths.keys()],
      bulkInvalidated: this.bulkInvalidated,
      lazyPullActive: this.lazyPullActive,
      dirtyPathsOverflowed: this.dirtyPathsOverflowed,
      lastCatalogHash: this.lastCatalogHash ?? undefined,
    });
  }

  /**
   * Fast-path probe using commitSeq from _meta.json. Returns `0` if
   * the sidecar's commitSeq matches the remote _meta.json; `null` to
   * fall through to the slow path.
   */
  private async tryCommitSeqFastPath(
    signal: AbortSignal | undefined,
  ): Promise<number | null> {
    const sidecar = await this.loadSyncState();
    if (!sidecar || sidecar.version !== 2) return null;
    const v2 = sidecar as DatastoreSyncStateV2;
    if (v2.commitSeq === undefined) return null;

    const meta = await this.readPartitionMeta(signal);
    if (!meta || meta.version !== 2) return null;
    if ((meta as PartitionMetaV2).commitSeq !== v2.commitSeq) return null;
    return 0;
  }

  /**
   * Fast-path probe for `pullChanged`. Tries commitSeq first (shard-first
   * remotes), then falls back to etag comparison (pre-shard remotes).
   * Returns `0` when the sidecar proves nothing changed; `null` to fall
   * through to the slow path.
   */
  private async tryFastPullChanged(
    signal: AbortSignal | undefined,
  ): Promise<number | null> {
    const commitSeqResult = await this.tryCommitSeqFastPath(signal);
    if (commitSeqResult !== null) return commitSeqResult;

    // On a v2 remote the monolith is stale: migrating never deletes it and
    // shard-first pushes never update it. A sidecar armed from it would match
    // forever and skip every commit to the shards.
    try {
      if ((await this.readPartitionMeta(signal))?.version === 2) return null;
    } catch {
      return null;
    }

    const sidecar = await this.loadSyncState();
    if (!sidecar) return null;
    if (
      !sidecar.remoteIndexEtag || sidecar.remoteIndexEtag === "0"
    ) {
      return null;
    }
    let indexMtime: Date | null = null;
    try {
      const stat = await Deno.stat(this.indexPath);
      indexMtime = stat.mtime;
    } catch {
      return null;
    }
    if (!indexMtime) return null;
    const verifiedAt = Date.parse(sidecar.lastVerifiedAt);
    if (Number.isNaN(verifiedAt) || indexMtime.getTime() >= verifiedAt) {
      return null;
    }
    let meta;
    try {
      meta = await this.oci.getMetadata(this.indexKey(), signal);
    } catch {
      return null;
    }
    if (!meta.exists || !meta.etag || meta.etag === "0") {
      return null;
    }
    if (meta.etag !== sidecar.remoteIndexEtag) return null;
    return 0;
  }

  /**
   * Fast-path probe for `pushChanged`. Tries commitSeq first, then falls
   * back to etag. Also checks localDirty -- a dirty cache must always
   * take the slow path.
   */
  private async tryFastPushChanged(
    _signal: AbortSignal | undefined,
  ): Promise<number | null> {
    const sidecar = await this.loadSyncState();
    if (!sidecar) return null;
    // localDirty is the authority on whether local changes need pushing.
    // No need to verify commitSeq/etag — those track remote state,
    // which is irrelevant to whether WE have something to push.
    if (!sidecar.localDirty) return 0;
    return null;
  }

  /**
   * Removes zombie internal-file entries from the in-memory index.
   * Runs whenever the index is populated from disk or remote so the
   * invariant "internal files never cross the sync boundary" is
   * enforced at the persistence boundary.
   *
   * Returns true if any entries were removed. See
   * `isInternalCacheFile` for the exclusion criteria and swamp-club
   * issue #29 for the motivating bug.
   */
  private scrubIndex(): boolean {
    if (!this.index || !this.index.entries) return false;
    let mutated = false;
    for (const rel of Object.keys(this.index.entries)) {
      if (isInternalCacheFile(rel)) {
        delete this.index.entries[rel];
        mutated = true;
      }
    }
    return mutated;
  }

  /**
   * Pulls the metadata index from OCI (lightweight, single GET).
   * Uses a local cache with a 60-second TTL to avoid redundant fetches.
   *
   * Pass `forceRemote: true` to bypass the local TTL cache and always
   * fetch from OCI. `pushChanged()` uses this to guarantee the
   * writeback merges onto the current remote state — without it, a
   * stale local cache (< 60 s old) could silently clobber updates
   * pushed by another writer in the intervening window.
   *
   * Both entry paths (cache-hit and OCI-fetch) scrub the in-memory
   * index after parsing so zombie internal-file entries never reach
   * the rest of the sync pipeline (see swamp-club#29). On the
   * OCI-fetch path the local cache file is rewritten with the scrubbed
   * JSON when scrub mutated — keeping the on-disk and in-memory views
   * consistent. The cache-hit path does NOT rewrite the local file;
   * its on-disk view self-heals on the next OCI fetch.
   */
  async pullIndex(
    options?: {
      forceRemote?: boolean;
      signal?: AbortSignal;
      // False leaves `.datastore-index.json` as it was, for a caller that
      // first removes peer-deleted files against it (swamp-club #2999) and
      // saves the fetched index itself.
      persist?: boolean;
      // Set to true only when the index was fetched from the remote index
      // object. The TTL cache hit and the NotFound/discovery fallback
      // return null too, so callers read this, not the return value, before
      // trusting the index's absences. Per call, so a concurrent pullIndex
      // on this instance cannot reset it.
      report?: { fromRemote: boolean };
    },
  ): Promise<string | null> {
    const signal = options?.signal;
    if (options?.report) options.report.fromRemote = false;
    await this.formatGate.ensureWithinOperation(signal);
    // Cache-hit returns null: no remote fetch happened, so we have no
    // fingerprint the caller can safely record. The alternative —
    // `getMetadata`'ing remote to synthesize a fingerprint —
    // reintroduces the TOCTOU race this refactor exists to close.
    if (!options?.forceRemote) {
      try {
        const stat = await Deno.stat(this.indexPath);
        const ageMs = Date.now() - (stat.mtime?.getTime() ?? 0);
        if (ageMs < INDEX_CACHE_TTL_MS && this.index === null) {
          const content = await Deno.readTextFile(this.indexPath);
          this.index = JSON.parse(content) as DatastoreIndex;
          this.indexMutated ||= this.scrubIndex();
          return null;
        }
      } catch {
        // No local index — fetch from OCI
      }
    }

    // Fetch the remote index. Only `NotFoundError` (OCI 404 —
    // bucket exists but no index object yet) is treated as the
    // brand-new-bucket case and falls back to an empty in-memory
    // index. Any other error (auth failure, 5xx, network timeout,
    // JSON parse failure, local write failure) propagates so callers
    // abort rather than treating a transient failure as "no data" —
    // critical for `pushChanged`, which would otherwise write an
    // empty index back to the remote and wipe the real one.
    let data: Uint8Array;
    let etag: string | undefined;
    try {
      const response = await this.oci.getObject(
        this.indexKey(),
        signal,
      );
      data = response.data;
      etag = response.etag;
    } catch (err) {
      if (err instanceof NotFoundError) {
        // Bucket has no index file. Two sub-cases:
        //   (1) Brand-new empty bucket — fall back to an empty
        //       in-memory index, return null. Existing behaviour.
        //   (2) Bucket pre-dates the indexed-sync model and holds data
        //       under standard prefixes but was never written by a
        //       swamp version that publishes `.datastore-index.json`.
        // Discovery: list, filter via isInternalCacheFile, build an
        // index, publish it, and continue. See discoverIndexFromBucket
        // for the full inline rationale (matches the @swamp/s3-datastore
        // sibling implementation; swamp-club#225 follow-up to #220).
        return await this.discoverIndexFromBucket(signal);
      }
      throw err;
    }

    const text = new TextDecoder().decode(data);
    this.index = JSON.parse(text) as DatastoreIndex;
    if (options?.report) options.report.fromRemote = true;
    if (options?.persist === false) {
      this.indexMutated ||= this.scrubIndex();
      return etag ?? null;
    }
    await ensureDir(this.cachePath);
    if (this.scrubIndex()) {
      this.indexMutated = true;
      await this.writeLastSynced(this.index);
    } else {
      await this.writeLastSynced(this.index, text);
    }
    return etag ?? null;
  }

  /**
   * Self-healing fallback for `pullIndex` when the remote
   * `.datastore-index.json` is absent. Lists the bucket, filters
   * internal cache files, builds an index from the listing, publishes
   * it, and writes the local copy — leaving the caller's slow-path
   * bookkeeping behaving identically to a normal index fetch.
   *
   * Inline-comment requirements (mirror of the s3-datastore sibling;
   * a future reader must not "fix" any of these without understanding
   * the trade-off):
   *
   *   i. The PutObject is unconditional. Discovery is functionally
   *      idempotent across racing peers — entry keys and sizes match,
   *      but metadata timestamps (`lastPulled`, and the `lastModified`
   *      fallback when the listing didn't surface an `updated` value)
   *      are evaluated per peer so the JSON bodies are NOT byte-
   *      identical. Sync behaviour depends on keys + sizes, not
   *      timestamps, so last-writer-wins is benign. Do NOT add a
   *      content-fingerprint optimization here on the assumption of
   *      byte-equality. Matches the existing pushChanged writeback
   *      pattern; `ifMatch=0` is available on OCI but skipped
   *      to keep symmetry with the s3-datastore sibling.
   *
   *  ii. `this.index` is set in-memory BEFORE the put, mirroring the
   *      post-fetch order. If put throws, the in-memory state reflects
   *      an unpublished snapshot, no local file is written
   *      (atomicWriteTextFile happens after put), and the next
   *      forceRemote call re-triggers discovery — idempotent with no
   *      orphaned state.
   *
   * iii. All callers of pullIndex (both pullChanged and pushChanged)
   *      inherit this fallback automatically.
   *
   * OCI list eventual consistency: generally strong since 2020, but a
   * freshly-uploaded object may briefly miss from a listing. Discovery
   * is convergent — re-running setup picks up any missed objects on
   * the next pass.
   */
  private async discoverIndexFromBucket(
    signal?: AbortSignal,
  ): Promise<string | null> {
    const discoverStart = Date.now();
    const subPrefix = this.namespace ? `${this.namespace}/` : undefined;
    const listing = await this.oci.listAllObjects(subPrefix, signal);
    const nsPrefix = this.namespace ? `${this.namespace}/` : "";
    const remoteNamespaces = new Set<string>();
    if (!this.namespace) {
      for (const entry of listing) {
        if (entry.key.endsWith("/.namespace.json")) {
          const ns = entry.key.substring(
            0,
            entry.key.length - "/.namespace.json".length,
          );
          if (ns) remoteNamespaces.add(ns);
        }
      }
    }
    const filtered = listing.filter((entry) => {
      const rel = nsPrefix && entry.key.startsWith(nsPrefix)
        ? entry.key.slice(nsPrefix.length)
        : entry.key;
      if (isInternalCacheFile(rel)) return false;
      if (
        remoteNamespaces.size > 0 &&
        isInsideNamespaceDir(entry.key, remoteNamespaces)
      ) return false;
      return true;
    });

    // Sub-case (1): genuinely empty bucket. Initialize with shard-first
    // (v2) indexing so all subsequent writes use shards from the start —
    // no migration needed. The meta write is best-effort: if it fails
    // (permissions, transient error), the bucket falls back to v1 on
    // this run and retries v2 init on the next.
    if (filtered.length === 0) {
      this.index = {
        version: 1,
        lastPulled: new Date().toISOString(),
        entries: {},
      };
      try {
        const meta: PartitionMetaV2 = {
          version: 2,
          partitions: [],
          commitSeq: 0,
        };
        await this.writePartitionMeta(meta, signal);
        this.freshV2Initialized = true;
        tracePhase("pullIndex.discover", discoverStart, "n=0 v2-init");
      } catch {
        tracePhase("pullIndex.discover", discoverStart, "n=0 v2-init-failed");
      }
      // This cache has now synced an empty remote. Without a saved index it
      // could not tell a file it wrote from one a peer deleted. An index it
      // already holds stays: an empty listing reads the same as a wiped one.
      if (await this.readLastSyncedEntries() === null) {
        await ensureDir(this.cachePath);
        await this.writeLastSynced(this.index);
      }
      return null;
    }

    const entries: Record<string, IndexEntry> = {};
    for (const entry of filtered) {
      const rel = nsPrefix && entry.key.startsWith(nsPrefix)
        ? entry.key.slice(nsPrefix.length)
        : entry.key;
      entries[rel] = {
        key: rel,
        size: entry.size,
        lastModified: (entry.updated ?? new Date()).toISOString(),
      };
    }
    this.index = {
      version: 1,
      lastPulled: new Date().toISOString(),
      entries,
    };
    const indexData = new TextEncoder().encode(JSON.stringify(this.index));
    const putResult = await retryWithBackoff(
      () => this.oci.putObject(this.indexKey(), indexData, signal),
      { signal },
    );
    await ensureDir(this.cachePath);
    await this.writeLastSynced(this.index);
    tracePhase(
      "pullIndex.discover",
      discoverStart,
      `n=${filtered.length}`,
    );
    // The returned `etag` is the raw form from the PUT response
    // (a numeric string). Matches the post-fetch path's contract —
    // callers compare it byte-for-byte against the sidecar's recorded
    // etag. No normalization needed (unlike S3's quoted ETag).
    return putResult?.etag ?? null;
  }

  /**
   * Prefixes covering every remote key the index could resolve to, for the
   * bulk-diff listing. `<namespace>/` catches the namespaced objects, and one
   * prefix per distinct leading path segment catches the pre-namespace root
   * keys `pullFile` falls back to on a 404.
   *
   * Derived from the index rather than `DATA_SUBDIRS` because
   * `migrateRootDataToNamespace` only ever migrated keys in that set — root
   * keys outside it still exist and must stay visible to the pruning pass.
   *
   * An empty result means the index is empty and there is no namespace, so
   * the pruning loop has nothing to walk. It never widens to the whole
   * prefix: that is the O(all co-tenant objects) listing this exists to
   * avoid (swamp-club #2242).
   */
  private bulkDiffPrefixes(
    rels: Iterable<string> = Object.keys(this.index?.entries ?? {}),
  ): string[] {
    const prefixes = new Set<string>();
    if (this.namespace) prefixes.add(`${this.namespace}/`);
    for (const rel of rels) {
      const slash = rel.indexOf("/");
      // A slash-less entry is a root key and becomes its own prefix, so the
      // listing can over-match a sibling like `topfileXYZ`. Harmless: the
      // resulting `remoteKeys` set is only ever probed with keys already in
      // the index, so an extra key is never read (swamp-club #2242).
      prefixes.add(slash > 0 ? rel.slice(0, slash + 1) : rel);
    }
    return [...prefixes];
  }

  /**
   * The prefixes that list every path in `rels`, each at the root and under
   * the namespace: per first segment, the deepest directory its paths share.
   * Taken from the entries a pull walks, because the walk reads an entry the
   * listing lacks as deleted (swamp-club#4102). A wider prefix only costs a
   * longer listing, since the result is only probed with these paths.
   */
  private entryListPrefixes(
    rels: Iterable<string>,
    // "" for the root prefixes alone
    ns: string | undefined = this.namespace,
  ): string[] {
    const shared = new Map<string, string>();
    for (const rel of rels) {
      const first = rel.indexOf("/");
      const top = first > 0 ? rel.slice(0, first) : rel;
      const dir = first > 0 ? rel.slice(0, rel.lastIndexOf("/") + 1) : rel;
      const prior = shared.get(top);
      if (prior === undefined) {
        shared.set(top, dir);
        continue;
      }
      let end = 0;
      for (
        let i = prior.indexOf("/");
        i !== -1 && dir.startsWith(prior.slice(0, i + 1));
        i = prior.indexOf("/", i + 1)
      ) {
        end = i + 1;
      }
      // A slash-less path and a path under it share no directory; listing the
      // segment itself still covers both without widening to the bucket.
      shared.set(top, prior.slice(0, end) || top);
    }
    const nsPrefix = ns ? `${ns}/` : "";
    return [...shared.values()].flatMap((prefix) =>
      nsPrefix ? [prefix, `${nsPrefix}${prefix}`] : [prefix]
    );
  }

  /**
   * Writes `.datastore-index.json` after a push, and reports whether the
   * on-disk index is complete afterwards.
   *
   * A dirty-path-scoped push assembles only the dirty shards, so `this.index`
   * is a partial view (`indexIsPartial`). Writing it verbatim truncates the
   * on-disk index, dropping every untouched shard's entries. Until
   * swamp-club #2242 that was survivable only because the stale commitSeq
   * forced the next pull down the slow path, which rebuilt the index from
   * all shards. Now that a scoped push can re-arm the fast path, the write
   * has to preserve what it did not touch: merge the delta into the complete
   * on-disk index instead of replacing it.
   *
   * Returns false when the index could not be written or merged. That is not
   * fatal — the caller declines to arm the fast path, so the next pull takes
   * the slow path and rebuilds, exactly as before.
   *
   * Writes run one at a time, and each merges the entries its push uploaded
   * rather than reading them back from the shared index: overlapping pushes
   * would otherwise each write back a file read before the other's merge, and
   * an own commit lets the fast path arm over that loss (swamp-club#4102).
   */
  private writeLocalIndexAfterPush(
    changed: Record<string, IndexEntry>,
    removed: Iterable<string>,
  ): Promise<boolean> {
    const run = this.localIndexWrites.then(() =>
      this.mergeLocalIndexAfterPush(changed, removed)
    );
    this.localIndexWrites = run.catch(() => {});
    return run;
  }

  private async mergeLocalIndexAfterPush(
    changed: Record<string, IndexEntry>,
    removed: Iterable<string>,
  ): Promise<boolean> {
    if (!this.index) return false;
    if (!this.indexIsPartial) {
      Object.assign(this.index.entries, changed);
      for (const rel of removed) delete this.index.entries[rel];
      try {
        await this.writeLastSynced(this.index);
        return true;
      } catch (err) {
        console.warn(
          `[oci-sync] Index writeback failed, fast path stays unarmed: ${err}`,
        );
        return false;
      }
    }
    try {
      const onDisk = JSON.parse(
        await Deno.readTextFile(this.indexPath),
      ) as DatastoreIndex;
      if (!onDisk?.entries) return false;
      Object.assign(onDisk.entries, changed);
      for (const rel of removed) {
        delete onDisk.entries[rel];
      }
      onDisk.lastPulled = this.index.lastPulled;
      await this.writeLastSynced(onDisk);
      // Keep the in-memory view in step with disk: a re-armed fast path
      // returns early on the next pull and would otherwise leave this
      // process reading a partial index for the rest of its life.
      //
      // `indexIsPartial` deliberately stays set. The merge is only provably
      // complete when the on-disk baseline was current, and that is the
      // caller's condition to check (`committed.upToDate` plus
      // `priorCommitSeq`), not something visible from here. Clearing it
      // would let the `localHasAllRemoteEntries()` arm validate a baseline
      // that is stale because another writer committed — the exact case
      // the compare-and-swap verdict exists to catch (swamp-club #2242).
      this.index = onDisk;
      return true;
    } catch (err) {
      console.warn(
        `[oci-sync] Index merge failed, fast path stays unarmed: ${err}`,
      );
      return false;
    }
  }

  /**
   * Fetches a single file from OCI to the local cache, through a temp file
   * and a rename, so a reader or an abort never sees part of it. With `expected`
   * (the target's stat before the download, null for no file), a target that
   * has since changed wins and the download is discarded. Resolves to whether
   * the target was replaced.
   */
  async pullFile(
    relativePath: string,
    signal?: AbortSignal,
    expected?: Deno.FileInfo | null,
  ): Promise<boolean> {
    return await getTracer().startActiveSpan(
      "oci-datastore pullFile",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_FILE, relativePath);
          await this.formatGate.ensureWithinOperation(signal);

          const localPath = assertSafePath(
            this.cachePath,
            this.localRelPath(relativePath),
          );
          await ensureDir(dirname(localPath));
          // Set by the attempt that wrote the file, so a retry's values win.
          let written: { stat?: Deno.FileInfo } = {};
          let readVersion: string | undefined;
          const streamToDisk = async (key: string, primary: boolean) => {
            const { body, etag, contentLength } = await this.oci
              .getObjectStream(key, signal);
            const attempt: { stat?: Deno.FileInfo } = {};
            const replaced = await atomicWriteStream(
              localPath,
              body,
              expected === undefined
                ? undefined
                : async () =>
                  sameLocalFile(expected, await statOrNull(localPath)),
              attempt,
            );
            written = attempt;
            // A etag read at a root key never vouches for the entry's own
            // key, and a body shorter than announced vouches for nothing.
            readVersion = primary && contentLength !== undefined &&
                attempt.stat?.size === contentLength
              ? etag
              : undefined;
            return replaced;
          };
          let replaced: boolean;
          try {
            replaced = await retryWithBackoff(
              () => streamToDisk(this.dataKey(relativePath), true),
              { signal },
            );
          } catch (err) {
            if (this.namespace && err instanceof NotFoundError) {
              replaced = await retryWithBackoff(
                () => streamToDisk(relativePath, false),
                { signal },
              );
            } else {
              throw err;
            }
          }
          if (!replaced) return false;
          try {
            await this.recordOwnMtime(
              relativePath,
              written.stat ?? await Deno.stat(localPath),
              this.index?.entries[relativePath]?.sha256,
              written.stat ? readVersion : undefined,
            );
            // The file is the bucket's copy now, which may be older than what
            // this cache held. Earlier hashes no longer say what is behind it.
            await this.clearOwnHistory(relativePath);
          } catch {
            // Non-fatal: an unrecorded file is hashed next time.
          }
          return true;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  /**
   * Pulls only new or modified files from OCI to the local cache.
   * Fetches the remote index, compares against local files, and only
   * downloads files that are missing locally or have a different size.
   *
   * Fast path: before doing any of that, HEAD the remote index and
   * compare its etag to the sidecar; if nothing has changed since
   * the last verified-clean walk, return `0` immediately without the
   * 1+ MB index GET or the multi-thousand-stat walk. Any fall-through
   * condition (no sidecar, etag mismatch, empty/zero etag,
   * local index mtime newer than `lastVerifiedAt`, HEAD failure) drops
   * into the slow path below.
   */
  async pullChanged(
    options?: DatastoreSyncOptions,
  ): Promise<number | void> {
    return await getTracer().startActiveSpan(
      "oci-datastore pull",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const signal = options?.signal;
          this.bindNamespace(options?.namespace);
          throwIfAborted(signal);
          await this.ensureSyncable(signal);

          // Subdir-scoped pull (configRefresh): only list, walk, prune and
          // download entries under these prefixes. A scoped pull never
          // claims the whole cache is in sync — it must not advance the
          // fast-path sidecar or clear lazy hydration, or a later unscoped
          // pull would skip the out-of-scope changes (swamp-club #2246).
          const subdirs = (options?.subdirs ?? [])
            .map((d) => d.replace(/\/+$/, ""))
            .filter((d) => d.length > 0);
          const scoped = subdirs.length > 0;

          const skipFastPath = this.lazyPullActive && !options?.metadataOnly;
          const fastStart = Date.now();
          const fastResult = skipFastPath
            ? null
            : await this.tryFastPullChanged(signal);
          tracePhase(
            "pullChanged.fastpath",
            fastStart,
            skipFastPath
              ? "skip(lazy→full)"
              : fastResult === 0
              ? "hit"
              : "miss",
          );
          if (fastResult !== null) {
            span.setAttribute(Attr.DATASTORE_FAST_PATH_HIT, true);
            span.setAttribute(Attr.DATASTORE_FILES_PULLED, 0);
            return fastResult;
          }
          span.setAttribute(Attr.DATASTORE_FAST_PATH_HIT, false);

          const indexStart = Date.now();
          const models = options?.context?.models;
          let modelsScopedRead = false;
          // A models-scoped read's own entries: the rest of the in-memory index
          // is other models', which this pull has not read (swamp-club#4102).
          let modelEntries: Record<string, IndexEntry> | null = null;
          let indexEtag: string | null = null;
          let v2CommitSeq: number | null = null;
          // What this cache last synced, read before the remote index
          // replaces it. A models-scoped pull that finds its partitions only
          // merges them into the index, so it never sees a removal and skips
          // this.
          let lastSynced: Record<string, IndexEntry> | null = null;
          let indexFromRemote = false;
          // Reads the whole remote index — shards, else the monolith — and
          // leaves saving it until peer-deleted files are removed below.
          const readWholeIndex = async () => {
            lastSynced = await this.readLastSyncedEntries();
            const assembled = await this.assembleIndexFromShards(signal);
            if (assembled) {
              this.index = {
                version: 1,
                lastPulled: new Date().toISOString(),
                entries: assembled.entries,
              };
              this.scrubIndex();
              indexEtag = null;
              v2CommitSeq = assembled.commitSeq;
              indexFromRemote = true;
            } else {
              const report = { fromRemote: false };
              indexEtag = await this.pullIndex({
                forceRemote: true,
                signal,
                persist: false,
                report,
              });
              indexFromRemote = report.fromRemote;
            }
            this.indexIsPartial = false;
          };

          if (models && models.length > 0) {
            const partitionEntries = await this.pullPartitionedIndex(
              models,
              signal,
            );
            if (partitionEntries) {
              if (!this.index) {
                this.index = {
                  version: 1,
                  lastPulled: new Date().toISOString(),
                  entries: {},
                };
              }
              for (const [rel, entry] of Object.entries(partitionEntries)) {
                this.index.entries[rel] = entry;
              }
              // Only these models' shards were read: no later arm in this
              // process may trust the index as complete (swamp-club #3193).
              this.indexIsPartial = true;
              modelsScopedRead = true;
              modelEntries = partitionEntries;
              indexEtag = null;
            } else {
              // A model with no shard: read the whole index the way an
              // unscoped pull does, so it is reconciled before it is saved.
              await readWholeIndex();
            }
          } else {
            await readWholeIndex();
          }
          tracePhase("pullChanged.pullIndex", indexStart);

          // Drop local copies of files a peer deleted, so the next push
          // does not upload them again (swamp-club #2999). A subdir-scoped
          // pull still read, and saves, the whole index: a deletion it left
          // out of scope would be gone from the saved index by the next
          // pull, so it reconciles every entry, not only its subdirs.
          if (indexFromRemote) {
            await this.removePeerDeletedFiles(lastSynced, () => true, signal);
          }
          // The fetched index is saved only now. Saved before the removal,
          // an interrupted pull would leave the unremoved files out of the
          // last-synced index, where no later sync would find them.
          if (indexFromRemote) await this.saveIndex();

          const metadataOnly = !!options?.metadataOnly;

          // Bulk-diff: fetch a remote listing to know which files
          // actually exist, pruning stale index entries without per-file
          // getObject 404s — O(files/1000) list calls instead of
          // O(files) round-trips (swamp-club #2033).
          //
          // The listing is scoped to `bulkDiffPrefixes()` — the namespace
          // subtree plus the root segments the index references — never the
          // whole prefix, which would walk every co-tenant namespace sharing
          // it (swamp-club #2242).
          //
          // On listing failure (permissions, network), fall back to the
          // pre-#2033 per-file behavior — no pruning, 404s discovered
          // during download. `Promise.all` keeps that all-or-nothing: one
          // failed prefix aborts into the catch and leaves `remoteKeys`
          // null. Partial listings must never drive pruning — an entry
          // missing only because its listing failed would be deleted.
          //
          // Scoped pulls list each subdir at both root and namespace so the
          // same pre-namespace root-key fallback still holds.
          const listStart = Date.now();
          const listNsPrefix = this.namespace ? `${this.namespace}/` : "";
          let remoteKeys: Set<string> | null = null;
          try {
            const listPrefixes = scoped
              ? subdirs.flatMap((d) => [
                `${d}/`,
                ...(listNsPrefix ? [`${listNsPrefix}${d}/`] : []),
              ])
              : modelEntries
              ? this.entryListPrefixes(Object.keys(modelEntries))
              : this.bulkDiffPrefixes();
            // No prefixes means no index entries to diff, so there is
            // nothing to prune. `remoteKeys` stays null rather than
            // becoming an empty set, because an empty listing must never
            // be read as "every entry is gone from the remote"
            // (swamp-club #2242).
            if (listPrefixes.length > 0) {
              const remoteListing = (await Promise.all(
                listPrefixes.map((p) =>
                  retryWithBackoff(() => this.oci.listAllObjects(p, signal), {
                    signal,
                  })
                ),
              )).flat();
              remoteKeys = new Set<string>();
              for (const listEntry of remoteListing) {
                if (listNsPrefix && listEntry.key.startsWith(listNsPrefix)) {
                  remoteKeys.add(listEntry.key.slice(listNsPrefix.length));
                } else {
                  remoteKeys.add(listEntry.key);
                }
              }
            }
          } catch {
            // Non-fatal: listing failed, skip bulk pruning.
          }
          tracePhase(
            "pullChanged.remoteListing",
            listStart,
            remoteKeys ? `keys=${remoteKeys.size}` : "fallback",
          );

          const walkStart = Date.now();
          const toPull: string[] = [];
          const lazyDirsToCreate: Set<string> = new Set();
          const pull404Rels = new Set<string>();
          // This copy's mtime for content it verified: files it downloaded
          // or hash-matched. Never a hashless entry it only compared by size,
          // whose mtime would hide a same-size local edit.
          const verifiedMtimes = new Map<string, string>();
          for (
            const [rel, entry] of Object.entries(
              modelEntries ?? this.index?.entries ?? {},
            )
          ) {
            if (isInternalCacheFile(rel)) {
              continue;
            }
            // Doubled-path entry pushed by the swamp-club#2404 bug: neither
            // pulled nor pruned. Silent, because the remote entry stays and a
            // warning here would repeat on every pull.
            if (isStrayNamespacePath(rel, this.namespace)) continue;
            // Out of scope: not listed, so must not be pruned or pulled.
            if (scoped && !isInSubdirs(rel, subdirs)) {
              continue;
            }
            // Prune entries whose remote object no longer exists — the
            // listing already told us, no per-file getObject needed.
            // Skipped when the listing failed (remoteKeys is null).
            if (remoteKeys && !remoteKeys.has(rel)) {
              if (this.index) {
                pull404Rels.add(rel);
                delete this.index.entries[rel];
                this.indexMutated = true;
              }
              continue;
            }
            if (metadataOnly && isLazySkippable(rel)) {
              const localPath = assertSafePath(
                this.cachePath,
                this.localRelPath(rel),
              );
              lazyDirsToCreate.add(dirname(localPath));
              continue;
            }
            // A poll or config refresh must not undo a write its push has not
            // sent yet (swamp-club#4102). A model-lock pull still replaces its
            // own marked files: core relies on that to see which versions
            // another clone also wrote.
            if (scoped && this.isMarkedPath(rel)) continue;
            const localPath = assertSafePath(
              this.cachePath,
              this.localRelPath(rel),
            );
            try {
              const stat = await Deno.stat(localPath);
              if (stat.size === entry.size) {
                // Same size — skip the hash only when this copy's own record
                // says the file still holds the entry's sha256. The entry's
                // localMtime is the pusher's, so it cannot vouch for this
                // copy's bytes (swamp-club#3546). Hashless entries stay
                // size-only.
                if (entry.sha256) {
                  const own = await this.ownRecordFor(rel, stat, true);
                  if (own?.sha256 !== entry.sha256) {
                    const localHash = await streamingSha256(localPath);
                    if (localHash !== entry.sha256) {
                      toPull.push(rel);
                      continue;
                    }
                    await this.recordOwnMtime(rel, stat, localHash);
                  }
                  await this.clearOwnHistory(rel);
                  if (stat.mtime) {
                    verifiedMtimes.set(rel, stat.mtime.toISOString());
                  }
                }
                if (
                  this.index && stat.mtime &&
                  entry.sha256 &&
                  entry.localMtime !== stat.mtime.toISOString()
                ) {
                  this.index.entries[rel].localMtime = stat.mtime.toISOString();
                }
                continue;
              }
            } catch {
              // File doesn't exist locally — needs pull
            }
            toPull.push(rel);
          }
          await Promise.all([...lazyDirsToCreate].map((d) => ensureDir(d)));
          tracePhase("pullChanged.walk", walkStart, `toPull=${toPull.length}`);

          // A write after this stat wins over the download. A poll already skips
          // what is marked. The keep rule covers only run records, so a model
          // lock still replaces its own data files (swamp-club#4411).
          const expectedStats = new Map<string, Deno.FileInfo | null>();
          const keptLocal: string[] = [];
          const toDownload: string[] = [];
          const mayKeep = !scoped;
          let guard: Promise<PullGuardState> | undefined;
          const guardState = () => guard ??= this.readPullGuardState();
          for (const rel of toPull) {
            const stat = await statOrNull(
              assertSafePath(this.cachePath, this.localRelPath(rel)),
            ).catch(() => undefined);
            if (stat !== undefined) expectedStats.set(rel, stat);
            const keep = mayKeep && stat
              ? await this.runRecordKeep(rel, stat, guardState)
              : "no";
            if (keep === "no") {
              toDownload.push(rel);
              continue;
            }
            keptLocal.push(rel);
            // Unmarked writes must reach the next push even if their writer is
            // gone. Only those: later pulls read a mark as a writer's, and on a
            // file with nothing to send it would hold back a peer's update.
            if (keep === "changed") {
              await this.markDirty({ relPath: this.localRelPath(rel) });
            }
          }

          const downloadStart = Date.now();
          let pulled = 0;
          const failures: Array<{ file: string; error: unknown }> = [];
          for (let i = 0; i < toDownload.length; i += this.pullConcurrency) {
            throwIfAborted(signal);
            const batch = toDownload.slice(i, i + this.pullConcurrency);
            const results = await Promise.allSettled(
              batch.map(async (rel) => {
                const replaced = await this.pullFile(
                  rel,
                  signal,
                  expectedStats.get(rel),
                );
                if (!replaced) return false;
                try {
                  const localPath = join(
                    this.cachePath,
                    this.localRelPath(rel),
                  );
                  const stat = await Deno.stat(localPath);
                  if (stat.mtime && this.index) {
                    this.index.entries[rel].localMtime = stat.mtime
                      .toISOString();
                    verifiedMtimes.set(rel, stat.mtime.toISOString());
                  }
                } catch {
                  // Non-fatal: mtime recording is best-effort
                }
                return true;
              }),
            );
            for (let j = 0; j < results.length; j++) {
              const result = results[j];
              if (result.status === "fulfilled") {
                if (result.value) pulled++;
                else keptLocal.push(batch[j]);
              } else {
                const err = result.reason;
                if (err instanceof NotFoundError && this.index) {
                  pull404Rels.add(batch[j]);
                  delete this.index.entries[batch[j]];
                  this.indexMutated = true;
                } else {
                  failures.push({ file: batch[j], error: err });
                }
              }
            }
          }
          tracePhase("pullChanged.download", downloadStart, `pulled=${pulled}`);

          if (keptLocal.length > 0) {
            const shown = keptLocal.slice(0, 5).join(", ");
            console.warn(
              `[oci-sync] Kept ${keptLocal.length} local file(s) instead of the ` +
                `bucket's copy: ${shown}${
                  keptLocal.length > 5 ? ", ..." : ""
                }. ` +
                "To use the bucket's copy, delete the local file and pull again.",
            );
          }
          // A kept file is not in step with this remote, so the next pull must
          // look at it again rather than take the fast path.
          const armsFastPath = !scoped && keptLocal.length === 0;

          if (failures.length > 0) {
            throw new Error(formatBatchFailure("pull", failures));
          }

          // A shard read saved the index before this walk, and a models-scoped
          // read saved nothing, so record what the walk verified now. Field
          // by field, and before the sidecar writes below (see the ordering
          // invariant above).
          if (v2CommitSeq !== null || modelsScopedRead) {
            try {
              const upserts: Record<string, IndexEntry> = {};
              if (modelsScopedRead && this.index) {
                for (const [rel, mtime] of verifiedMtimes) {
                  const entry = this.index.entries[rel];
                  if (entry) upserts[rel] = { ...entry, localMtime: mtime };
                }
              }
              await this.mergeIntoLastSynced({
                upserts,
                mtimes: verifiedMtimes,
              });
            } catch (err) {
              console.warn(
                `[oci-sync] Could not update the local index: ${err}`,
              );
            }
          }

          if (indexEtag) {
            try {
              if ((pulled > 0 || this.indexMutated) && this.index) {
                await this.writeLastSynced(this.index);
                if (this.indexMutated) {
                  const indexData = new TextEncoder().encode(
                    JSON.stringify(this.index),
                  );
                  const putResult = await retryWithBackoff(
                    () =>
                      this.oci.putObject(this.indexKey(), indexData, signal),
                    { signal },
                  );
                  this.indexMutated = false;
                  indexEtag = putResult?.etag ?? indexEtag;
                }
              }
              if (armsFastPath) {
                await this.markSynced(indexEtag, "pull");
              }
            } catch {
              // Non-fatal: sidecar update is opportunistic.
            }
          } else if (
            v2CommitSeq !== null && this.indexMutated &&
            pull404Rels.size > 0 && this.index
          ) {
            // Shard-first path: 404 cleanup removed stale entries from
            // the in-memory index. CAS-remove only those entries from the
            // affected shards so they don't reappear on the next boot
            // (swamp-club #2063) and concurrent additions survive
            // (swamp-club#2245).
            try {
              const committed = await this.commitShardChanges(
                {},
                pull404Rels,
                v2CommitSeq,
                signal,
              );

              await this.mergeIntoLastSynced({ removals: pull404Rels });
              this.indexMutated = false;

              if (armsFastPath) {
                // Keeps localDirty: see the clean-pull branch below.
                const sidecar = this.buildV2State();
                if (committed.upToDate) {
                  sidecar.commitSeq = committed.commitSeq;
                }
                sidecar.remoteIndexEtag = "";
                await this.writeSyncState(sidecar);
              }
            } catch {
              // Non-fatal: shard writeback is opportunistic. A missed
              // cleanup only costs repeated 404s on the next boot —
              // the same behavior as before this fix.
            }
          } else if (v2CommitSeq !== null && armsFastPath) {
            // Shard-first path, clean pull (no 404 cleanup, no monolithic
            // index etag). Record commitSeq in the sidecar so the
            // fast path can arm on the next pull (swamp-club #1931).
            try {
              // A pull records the remote it verified but leaves
              // localDirty as it is: only a push sends the changes a dirty
              // sidecar tracks, and a failed push leaves some unsent.
              const sidecar = this.buildV2State();
              sidecar.commitSeq = v2CommitSeq;
              sidecar.remoteIndexEtag = "";
              await this.writeSyncState(sidecar);
            } catch {
              // Non-fatal: missed sidecar update only costs one slow-path
              // sync next time.
            }
          }

          if (metadataOnly) {
            this.lazyPullActive = true;
            await this.writeSyncState(
              this.buildV2State({ lazyPullActive: true }),
            );
          } else if (
            this.lazyPullActive && !options?.context?.models?.length &&
            !scoped
          ) {
            this.lazyPullActive = false;
            await this.writeSyncState(
              this.buildV2State({ lazyPullActive: false }),
            );
          }

          span.setAttribute(Attr.DATASTORE_FILES_PULLED, pulled);
          return pulled;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          await this.flushOwnMtimes();
          span.end();
        }
      },
    );
  }

  /**
   * Pushes a single file from the local cache to OCI.
   *
   * Pessimistically marks the sidecar `localDirty: true` BEFORE the
   * upload so a crash mid-batch never strands an unpushed local change
   * behind a clean fast-path flag — the next `pushChanged` will see
   * `localDirty: true` and do the full walk. The flag is cleared only
   * by `pushChanged` after a successful index writeback.
   */
  async pushFile(
    relativePath: string,
    signal?: AbortSignal,
    overrideLocalPath?: string,
  ): Promise<void> {
    return await getTracer().startActiveSpan(
      "oci-datastore pushFile",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_FILE, relativePath);
          await this.formatGate.ensureWithinOperation(signal);

          await this.markDirty();
          let localPath: string;
          if (overrideLocalPath) {
            const resolved = normalize(overrideLocalPath);
            if (!isWithinDir(this.cachePath, resolved)) {
              throw new Error(`Path traversal detected: ${overrideLocalPath}`);
            }
            localPath = resolved;
          } else {
            localPath = assertSafePath(this.cachePath, relativePath);
          }
          // Stat before the read: a write racing the read then leaves the
          // file at another mtime, so the record cannot vouch for it.
          const preReadStat = await Deno.stat(localPath);
          const data = await Deno.readFile(localPath);
          const hashBuffer = await crypto.subtle.digest("SHA-256", data);
          const sha256 = Array.from(new Uint8Array(hashBuffer))
            .map((b) => b.toString(16).padStart(2, "0"))
            .join("");
          await retryWithBackoff(
            () => this.oci.putObject(this.dataKey(relativePath), data, signal),
            { signal },
          );
          await this.recordOwnMtime(relativePath, preReadStat, sha256);

          if (this.index) {
            const stat = await Deno.stat(localPath);
            this.index.entries[relativePath] = {
              key: relativePath,
              size: data.length,
              lastModified: new Date().toISOString(),
              localMtime: stat.mtime?.toISOString(),
              sha256,
            };
          }
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  /**
   * Pushes only new or modified files from the local cache to OCI.
   * Compares each file's size and mtime against the index to detect
   * changes.
   *
   * Fast path: before doing any of that, HEAD the remote index and
   * compare etag against the sidecar; if nothing has changed
   * (and `localDirty` is false), short-circuit. Otherwise fall through
   * to the slow walk + upload path, which always fetches the current
   * remote index (bypassing the local TTL cache) so the writeback
   * merges new/modified entries onto remote state instead of clobbering
   * it. Without forceRemote here, any client with a smaller or stale
   * local cache (e.g. a fresh reader running `datastore setup`, or a
   * writer whose cached index is < 60 s old but another writer has
   * since pushed) would overwrite the remote `.datastore-index.json`
   * with a subset of entries, leaving the other writer's data
   * orphaned. See swamp-club#30.
   */
  async pushChanged(
    options?: DatastoreSyncOptions,
  ): Promise<number | void> {
    return await getTracer().startActiveSpan(
      "oci-datastore push",
      async (span) => {
        let releaseIndexLock: (() => void) | null = null;
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const signal = options?.signal;
          this.bindNamespace(options?.namespace);
          throwIfAborted(signal);
          await this.ensureSyncable(signal);

          const syncState = await this.loadSyncState() as
            | DatastoreSyncStateV2
            | null;
          // Captured before any intermediate sidecar write. This is the
          // commitSeq the on-disk index baseline was built at; the arm below
          // needs it to see commits that landed BEFORE this push read its
          // base, which the compare-and-swap verdict cannot (swamp-club
          // #2242, swamp-club #2245).
          const priorCommitSeq = syncState?.version === 2
            ? syncState.commitSeq
            : undefined;
          const needsDataKeyMigration = this.namespace != null &&
            !syncState?.dataKeyMigrated;
          const needsControlPlaneMigration = this.namespace != null &&
            !syncState?.controlPlaneKeysMigrated;

          const fastStart = Date.now();
          const fastResult = needsDataKeyMigration || needsControlPlaneMigration
            ? null
            : await this.tryFastPushChanged(signal);
          tracePhase(
            "pushChanged.fastpath",
            fastStart,
            fastResult === 0 ? "hit" : "miss",
          );
          if (fastResult !== null) {
            span.setAttribute(Attr.DATASTORE_FAST_PATH_HIT, true);
            span.setAttribute(Attr.DATASTORE_FILES_PUSHED, 0);
            span.setAttribute(Attr.DATASTORE_FILES_DELETED, 0);
            return fastResult;
          }
          span.setAttribute(Attr.DATASTORE_FAST_PATH_HIT, false);

          // The marks this push walks, taken before it reads anything: it
          // clears only these, so a mark made while it runs survives it
          // (swamp-club #3860).
          const snap = this.takeDirtySnapshot();
          const indexStart = Date.now();
          let indexEtag: string | null = null;
          let v2CommitSeq: number | null = null;
          const lastSynced = await this.readLastSyncedEntries();
          const willScopeWalk = !snap.bulkInvalidated && snap.paths.size > 0;
          // Shard reads and the control-plane migration leave `index` alone,
          // so they run before the index lock, as in preparePush: a commit
          // waiting on the lock never waits on this push's remote calls
          // (swamp-club#5606).
          const assembled = willScopeWalk
            ? await this.assembleDirtyShardsOnly(snap.paths.keys(), signal)
            : await this.assembleIndexFromShards(signal);
          if (assembled) {
            tracePhase(
              "pushChanged.shardAssembly",
              indexStart,
              willScopeWalk ? `scoped=${snap.paths.size}` : `full`,
            );
            if (needsDataKeyMigration) {
              // v2 shard-first index is in place — data is already
              // namespaced, skip root migration (swamp-club #2091).
              try {
                // Leaves localDirty as it is: nothing is pushed yet.
                const sidecar = this.buildV2State();
                sidecar.dataKeyMigrated = true;
                await this.writeSyncState(sidecar);
              } catch { /* non-fatal */ }
            }
            if (needsControlPlaneMigration) {
              await this.migrateControlPlaneForPush(signal);
            }
          }

          // Held from here to the end of the walk, so the index this push
          // walks against is the one it read, and a concurrent prepare's
          // walk is not judged against this push's index (swamp-club#5606).
          const lockStart = Date.now();
          releaseIndexLock = await this.acquireIndexLock(signal);
          tracePhase("pushChanged.indexLock", lockStart);

          let indexFromRemote = assembled !== null;
          if (assembled) {
            this.index = {
              version: 1,
              lastPulled: new Date().toISOString(),
              entries: assembled.entries,
            };
            this.indexIsPartial = willScopeWalk;
            this.scrubIndex();
            v2CommitSeq = assembled.commitSeq;
          } else {
            // The legacy monolith path reads into `index` itself, so it runs
            // under the lock.
            const report = { fromRemote: false };
            indexEtag = await this.pullIndex({
              forceRemote: true,
              signal,
              persist: false,
              report,
            });
            this.indexIsPartial = false;
            indexFromRemote = report.fromRemote;
            if (this.freshV2Initialized) {
              v2CommitSeq = 0;
              indexEtag = null;
            }
            tracePhase("pushChanged.pullIndex", indexStart);

            if (needsDataKeyMigration) {
              const { copied, total } = await this.migrateRootDataToNamespace(
                signal,
              );
              const allMigrated = total === 0 || copied === total;
              if (copied > 0) {
                try {
                  const sidecar = this.buildV2State();
                  if (allMigrated) sidecar.dataKeyMigrated = true;
                  await this.writeSyncState(sidecar);
                } catch { /* non-fatal */ }
                span.setAttribute(Attr.DATASTORE_FILES_PUSHED, copied);
                span.setAttribute(Attr.DATASTORE_FILES_DELETED, 0);
                return copied;
              }
              try {
                const sidecar = this.buildV2State();
                if (allMigrated) sidecar.dataKeyMigrated = true;
                await this.writeSyncState(sidecar);
              } catch { /* non-fatal */ }
            }
            if (needsControlPlaneMigration) {
              await this.migrateControlPlaneForPush(signal);
            }
          }

          // A peer's deletions must not come back with this push
          // (swamp-club #2999).
          if (indexFromRemote) {
            await this.removePeerDeletedFiles(
              lastSynced,
              this.assembledScope(assembled?.readKeys),
              signal,
            );
          }
          // pullIndex left the fetched monolith unsaved so the removal above
          // could run against the last-synced index first (swamp-club #2999).
          if (assembled === null && indexFromRemote) await this.saveIndex();

          const walkStart = Date.now();
          const { toPush, toDelete } = await this.collectPushWork(snap, true);
          // Uploads and deletes run alongside other pushes; only the walk is
          // held. What they change is merged into `index` under the lock at
          // writeback.
          releaseIndexLock();
          releaseIndexLock = null;
          tracePhase(
            "pushChanged.walk",
            walkStart,
            `toPush=${toPush.length} toDelete=${toDelete.length}`,
          );

          const uploadStart = Date.now();
          if (toPush.length > 0) {
            await this.formatGate.ensureWithinOperation(signal);
          }
          const uploaded: string[] = [];
          // Kept here: an overlapping push can replace the shared index before
          // this one commits (swamp-club#4102), and `index` is written only
          // under the index lock (swamp-club#5606).
          const uploadedEntries: Record<string, IndexEntry> = {};
          const failures = await this.uploadPushCandidates(
            toPush,
            snap,
            signal,
            (rel, entry) => {
              uploaded.push(rel);
              uploadedEntries[rel] = entry;
            },
            // Reuses only uploads no commit has indexed yet.
            ++this.prepareSeq,
          );
          const pushed = uploaded.length;
          tracePhase("pushChanged.upload", uploadStart, `pushed=${pushed}`);

          if (failures.length > 0) {
            throw new Error(formatBatchFailure("push", failures));
          }

          const deleteStart = Date.now();
          let deleted = 0;
          const deleteFailures: Array<{ file: string; error: unknown }> = [];
          for (let i = 0; i < toDelete.length; i += this.pushConcurrency) {
            throwIfAborted(signal);
            const batch = toDelete.slice(i, i + this.pushConcurrency);
            const results = await Promise.allSettled(
              batch.map((key) =>
                retryWithBackoff(
                  () =>
                    this.oci.deleteObject(
                      this.dataKey(key),
                      undefined,
                      signal,
                    ),
                  { signal },
                )
              ),
            );
            for (let j = 0; j < results.length; j++) {
              const result = results[j];
              if (result.status === "fulfilled") {
                deleted++;
              } else {
                deleteFailures.push({ file: batch[j], error: result.reason });
              }
            }
          }
          tracePhase("pushChanged.delete", deleteStart, `deleted=${deleted}`);

          if (deleteFailures.length > 0) {
            throw new Error(formatBatchFailure("delete", deleteFailures));
          }
          if (deleted > 0) {
            this.indexMutated = true;
          }

          if ((pushed > 0 || deleted > 0 || this.indexMutated) && this.index) {
            const writebackStart = Date.now();

            const dirtyPartitionKeys = new Set<string>();
            for (const rel of uploaded) {
              const key = OciCacheSyncService.partitionKeyFromPath(rel);
              if (key) dirtyPartitionKeys.add(key);
            }
            for (const rel of toDelete) {
              const key = OciCacheSyncService.partitionKeyFromPath(rel);
              if (key) dirtyPartitionKeys.add(key);
            }

            if (v2CommitSeq !== null) {
              // v2: CAS-merge only this push's upserts and deletes into
              // the dirty shards and _meta.json (swamp-club#2245).
              // Failures propagate so the push stays dirty.
              // The merged-index arm below assumes this push is the only
              // delta since the sidecar was armed. That holds only when the
              // walk turned every local absence into a remote delete: a
              // scoped walk stats each dirty path, and a bulk walk
              // reconciles only under `dirtyPathsOverflowed`. A bare
              // `markDirty()` bulk walk deliberately keeps remote files
              // whose local copies are gone, and lazy pull leaves entries
              // un-hydrated on purpose — in both cases the cache is less
              // complete than when it was armed, and only
              // `localHasAllRemoteEntries()` can see it (swamp-club #2242).
              const deletionsReconciled = !this.lazyPullActive &&
                OciCacheSyncService.snapshotReconcilesDeletions(snap);
              const committed = await this.commitShardChanges(
                uploadedEntries,
                toDelete,
                v2CommitSeq,
                signal,
                false,
                deletionsReconciled,
                true,
              );

              // From here on it merges into the index a concurrent prepare
              // may be replacing, so it holds the index lock; nothing below
              // calls OCI (swamp-club#5606). The remote commit has landed, so
              // the wait is not abortable, as in commitPush.
              const lockStart = Date.now();
              const release = await this.acquireIndexLock(undefined);
              tracePhase("pushChanged.commitIndexLock", lockStart);
              try {
                // A namespace prune may have cleared the index while this
                // waited: it is left cleared, so the local index write reports
                // incomplete and nothing arms (swamp-club#5606).
                if (this.index) {
                  this.mergePushIntoIndex(
                    this.index,
                    uploadedEntries,
                    toDelete,
                    pushed > 0 || deleted > 0,
                  );
                }
                const indexComplete = await this.writeLocalIndexAfterPush(
                  uploadedEntries,
                  toDelete,
                );
                this.indexMutated = false;
                this.forgetCommittedUploads(uploadedEntries, toDelete);

                try {
                  // Clears only the marks this push handled; one made while
                  // it ran keeps the cache dirty (swamp-club #3860).
                  // Two windows have to be clean for the merged-index arm.
                  // `committed.upToDate` is the compare-and-swap's verdict
                  // that nothing landed between the base commitSeq and this
                  // commit (swamp-club #2245); `ownCommitsCover` says nothing
                  // but this instance's own commits landed before this push
                  // read that base, so the on-disk index it merged into is
                  // not itself stale (swamp-club #2242, #4102). A full index
                  // still arms the old way, via the stat walk, but
                  // `indexComplete` gates both arms: a failed index write
                  // leaves disk missing this push's entries, and an armed
                  // commitSeq would stop the next pull from ever rebuilding
                  // it.
                  // Re-checked here, after the earlier pushes' index writes:
                  // an own commit `upToDate` counted is dropped if its write
                  // failed.
                  const armCommitSeq = committed.upToDate && indexComplete &&
                    this.ownCommitsCover(
                      v2CommitSeq,
                      committed.commitSeq - 1,
                    ) &&
                    ((deletionsReconciled &&
                      this.ownCommitsCover(priorCommitSeq, v2CommitSeq)) ||
                      (!this.indexIsPartial &&
                        await this.localHasAllRemoteEntries()));
                  // Cleared after the await above, next to the write, so the
                  // marks it clears are exactly the ones it persists.
                  const localDirty = this.clearHandledMarks(snap);
                  const sidecar = this.buildV2State({ localDirty });
                  if (armCommitSeq) {
                    sidecar.commitSeq = this.armedCommitSeq(
                      committed.commitSeq,
                      sidecar.commitSeq,
                    );
                  }
                  if (!indexComplete) {
                    // Disk lacks this commit's entries, so nothing may arm
                    // past them, and an overlapping push must not have.
                    this.ownCommits.delete(committed.commitSeq);
                    if ((sidecar.commitSeq ?? 0) > committed.commitSeq) {
                      sidecar.commitSeq = undefined;
                    }
                  }
                  sidecar.remoteIndexEtag = "";
                  await this.writeSyncState(sidecar);
                } catch {
                  // Non-fatal: sidecar update is opportunistic.
                }
              } finally {
                release();
              }
              tracePhase("pushChanged.v2writeback", writebackStart);
            } else {
              // v1: write monolith + dual-write partitions. The merged index
              // is copied under the lock, and the copy, not `index`, is what
              // goes out: a concurrent prepare may replace `index` once the
              // lock is released (swamp-club#5606).
              let merged: DatastoreIndex;
              const mergeRelease = await this.acquireIndexLock(signal);
              try {
                if (!this.index) {
                  // Cleared (a namespace prune) while this push waited for the
                  // lock. Writing back only this push's entries would drop
                  // every other entry from the remote monolith, so nothing is
                  // written and the marks stay for the next push.
                  throw new Error(
                    "[oci-sync] This push's uploads and deletes landed, but the index was cleared while it waited to write the index back, so the remote index was left unchanged; the next push re-walks the same changes and writes it.",
                  );
                }
                this.mergePushIntoIndex(
                  this.index,
                  uploadedEntries,
                  toDelete,
                  pushed > 0 || deleted > 0,
                );
                merged = {
                  ...this.index,
                  entries: { ...this.index.entries },
                };
              } finally {
                mergeRelease();
              }
              const indexData = new TextEncoder().encode(
                JSON.stringify(merged),
              );
              const putResult = await retryWithBackoff(
                () => this.oci.putObject(this.indexKey(), indexData, signal),
                { signal },
              );
              await this.writeLastSynced(merged);
              this.indexMutated = false;
              this.forgetCommittedUploads(uploadedEntries, toDelete);

              await this.writePartitionedIndex(
                merged,
                signal,
                dirtyPartitionKeys.size > 0 ? dirtyPartitionKeys : undefined,
              );

              if (putResult.etag && putResult.etag !== "0") {
                await this.markSyncedIfComplete(
                  putResult.etag,
                  snap,
                  merged,
                );
              }
              tracePhase("pushChanged.writeback", writebackStart);
            }
          } else if (v2CommitSeq !== null && this.index) {
            // Reads the index a concurrent prepare may be replacing, so it
            // holds the index lock; nothing in it calls OCI
            // (swamp-club#5606).
            const release = await this.acquireIndexLock(undefined);
            try {
              const armCommitSeq = !this.indexIsPartial &&
                await this.localHasAllRemoteEntries();
              // Cleared after the await above, next to the write, so the
              // marks it clears are exactly the ones it persists.
              const localDirty = this.clearHandledMarks(snap);
              const sidecar = this.buildV2State({ localDirty });
              if (armCommitSeq) {
                sidecar.commitSeq = this.armedCommitSeq(
                  v2CommitSeq,
                  sidecar.commitSeq,
                );
              }
              sidecar.remoteIndexEtag = "";
              await this.writeSyncState(sidecar);
            } catch {
              // Non-fatal: sidecar update is opportunistic.
            } finally {
              release();
            }
          } else if (indexEtag && this.index) {
            await this.markSyncedIfComplete(indexEtag, snap);
          }

          span.setAttribute(Attr.DATASTORE_FILES_PUSHED, pushed);
          span.setAttribute(Attr.DATASTORE_FILES_DELETED, deleted);
          return pushed + deleted;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          releaseIndexLock?.();
          await this.flushOwnMtimes();
          span.end();
        }
      },
    );
  }

  async preparePush(
    options?: DatastoreSyncOptions,
  ): Promise<PushManifest> {
    return await getTracer().startActiveSpan(
      "oci-datastore preparePush",
      async (span) => {
        let releaseIndexLock: (() => void) | null = null;
        let counted = false;
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const signal = options?.signal;
          this.bindNamespace(options?.namespace);
          throwIfAborted(signal);
          await this.ensureSyncable(signal);

          const prepareStart = Date.now();

          const prepSyncState = await this.loadSyncState() as
            | DatastoreSyncStateV2
            | null;
          const needsDataKeyMigration = this.namespace != null &&
            !prepSyncState?.dataKeyMigrated;
          const needsControlPlaneMigration = this.namespace != null &&
            !prepSyncState?.controlPlaneKeysMigrated;

          // Returned when the push walks nothing, so its commit clears no
          // mark (swamp-club #3860).
          const emptyManifest: InternalPushManifest = {
            newEntries: {},
            deletedKeys: [],
            pushed: 0,
            deleted: 0,
            dirtyPartitionKeys: [],
            dirtySnapshot: this.emptyDirtySnapshot(),
          };

          const fastStart = Date.now();
          const fastResult = needsDataKeyMigration || needsControlPlaneMigration
            ? null
            : await this.tryFastPushChanged(signal);
          tracePhase(
            "preparePush.fastpath",
            fastStart,
            fastResult !== null ? "hit" : "miss",
          );
          if (fastResult !== null) {
            return {
              ...emptyManifest,
              indexUnread: true,
            } as unknown as PushManifest;
          }

          this.preparesInFlight++;
          counted = true;
          const startSeq = ++this.prepareSeq;
          // The marks this push walks, taken before it reads anything; the
          // manifest carries them to commitPush, which clears only these
          // (swamp-club #3860).
          const snap = this.takeDirtySnapshot();
          // A model-scoped push leaves other models' data marks to their own
          // push, so concurrent step pushes never send each other's files
          // (swamp-club#5586). A bulk or overflow walk covers the whole cache.
          const models = options?.context?.models;
          if (
            models && models.length > 0 && !snap.bulkInvalidated &&
            !snap.overflowed && snap.paths.size > 0
          ) {
            for (const path of [...snap.paths.keys()]) {
              if (isForeignModelMark(path, models, this.namespace)) {
                snap.paths.delete(path);
              }
            }
            if (snap.paths.size === 0) {
              // Nothing of this push's own to walk: an empty per-path
              // snapshot would otherwise walk the whole cache. Any pending
              // key migration waits for a push with marks of its own. It
              // read no index, so its commit must not arm the commitSeq
              // (swamp-club #1225, #3193).
              tracePhase("preparePush.scope", prepareStart, "empty");
              return {
                ...emptyManifest,
                indexUnread: true,
              } as unknown as PushManifest;
            }
          }
          const indexStart = Date.now();
          // Read before the remote index: a commit landing in between can
          // only leave this push fewer peer deletions to apply.
          const lastSynced = await this.readLastSyncedEntries();
          const prepWillScope = !snap.bulkInvalidated && snap.paths.size > 0;
          // Shard reads and the control-plane migration leave `index` alone,
          // so they run before the index lock: a commit waiting on the lock
          // (holding the global datastore lock) never waits on this push's
          // remote calls (swamp-club#5586).
          const prepAssembled = prepWillScope
            ? await this.assembleDirtyShardsOnly(snap.paths.keys(), signal)
            : await this.assembleIndexFromShards(signal);
          if (prepAssembled) {
            tracePhase(
              "preparePush.shardAssembly",
              indexStart,
              prepWillScope ? `scoped=${snap.paths.size}` : `full`,
            );
            if (needsDataKeyMigration) {
              // v2 shard-first index is in place — data is already
              // namespaced, skip root migration (swamp-club #2091).
              try {
                // Leaves localDirty as it is: nothing is pushed yet.
                const sidecar = this.buildV2State();
                sidecar.dataKeyMigrated = true;
                await this.writeSyncState(sidecar);
              } catch { /* non-fatal */ }
            }
            if (needsControlPlaneMigration) {
              await this.migrateControlPlaneForPush(signal);
            }
          }

          // Held from here to the end of the walk, so the index this push
          // walks against is the one it read (swamp-club#5586).
          const lockStart = Date.now();
          releaseIndexLock = await this.acquireIndexLock(signal);
          tracePhase("preparePush.indexLock", lockStart);

          let indexFromRemote = prepAssembled !== null;
          if (prepAssembled) {
            this.index = {
              version: 1,
              lastPulled: new Date().toISOString(),
              entries: prepAssembled.entries,
            };
            this.indexIsPartial = prepWillScope;
            this.scrubIndex();
          } else {
            // The legacy monolith path reads into `index` itself, so it runs
            // under the lock.
            const report = { fromRemote: false };
            await this.pullIndex({
              forceRemote: true,
              signal,
              persist: false,
              report,
            });
            this.indexIsPartial = false;
            indexFromRemote = report.fromRemote;
            tracePhase("preparePush.pullIndex", indexStart);

            if (needsDataKeyMigration) {
              const { copied, total } = await this.migrateRootDataToNamespace(
                signal,
              );
              const allMigrated = total === 0 || copied === total;
              try {
                const sidecar = this.buildV2State();
                if (allMigrated) sidecar.dataKeyMigrated = true;
                await this.writeSyncState(sidecar);
              } catch { /* non-fatal */ }
              if (total > 0) return emptyManifest as unknown as PushManifest;
            }
            if (needsControlPlaneMigration) {
              await this.migrateControlPlaneForPush(signal);
            }
          }

          // A peer's deletions must not come back with this push
          // (swamp-club #2999).
          if (indexFromRemote) {
            await this.removePeerDeletedFiles(
              lastSynced,
              this.assembledScope(prepAssembled?.readKeys),
              signal,
            );
          }
          // pullIndex left the fetched monolith unsaved so the removal above
          // could run against the last-synced index first (swamp-club #2999).
          if (prepAssembled === null && indexFromRemote) await this.saveIndex();

          const { toPush, toDelete } = await this.collectPushWork(snap, false);
          // Uploads run alongside other prepares; only the walk is held.
          releaseIndexLock();
          releaseIndexLock = null;
          tracePhase(
            "preparePush.walk",
            prepareStart,
            `toPush=${toPush.length} toDelete=${toDelete.length}`,
          );

          const uploadStart = Date.now();
          const newEntries: Record<string, IndexEntry> = {};
          const failures = await this.uploadPushCandidates(
            toPush,
            snap,
            signal,
            (rel, entry) => {
              newEntries[rel] = entry;
            },
            startSeq,
          );
          const pushed = Object.keys(newEntries).length;

          tracePhase("preparePush.upload", uploadStart, `pushed=${pushed}`);

          if (failures.length > 0) {
            throw new Error(formatBatchFailure("push", failures));
          }

          const deleteStart = Date.now();
          const deletedKeys: string[] = [];
          let deleted = 0;
          const deleteFailures: Array<{ file: string; error: unknown }> = [];
          for (let i = 0; i < toDelete.length; i += this.pushConcurrency) {
            throwIfAborted(signal);
            const batch = toDelete.slice(i, i + this.pushConcurrency);
            const results = await Promise.allSettled(
              batch.map((key) =>
                retryWithBackoff(
                  () =>
                    this.oci.deleteObject(this.dataKey(key), undefined, signal),
                  { signal },
                )
              ),
            );
            for (let j = 0; j < results.length; j++) {
              if (results[j].status === "fulfilled") {
                deleted++;
                deletedKeys.push(batch[j]);
              } else {
                deleteFailures.push({
                  file: batch[j],
                  error: (results[j] as PromiseRejectedResult).reason,
                });
              }
            }
          }
          tracePhase("preparePush.delete", deleteStart, `deleted=${deleted}`);

          if (deleteFailures.length > 0) {
            throw new Error(formatBatchFailure("delete", deleteFailures));
          }

          const dirtyPartitionKeys: string[] = [];
          for (const rel of Object.keys(newEntries)) {
            const key = OciCacheSyncService.partitionKeyFromPath(rel);
            if (key && !dirtyPartitionKeys.includes(key)) {
              dirtyPartitionKeys.push(key);
            }
          }
          for (const rel of toDelete) {
            const key = OciCacheSyncService.partitionKeyFromPath(rel);
            if (key && !dirtyPartitionKeys.includes(key)) {
              dirtyPartitionKeys.push(key);
            }
          }

          const manifest: InternalPushManifest = {
            newEntries,
            deletedKeys,
            pushed,
            deleted,
            dirtyPartitionKeys,
            dirtySnapshot: snap,
          };
          return manifest as unknown as PushManifest;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          releaseIndexLock?.();
          if (counted && --this.preparesInFlight === 0) {
            this.purgeCommittedUploads();
          }
          await this.flushOwnMtimes();
          span.end();
        }
      },
    );
  }

  async commitPush(
    manifest: PushManifest,
    options?: DatastoreSyncOptions,
  ): Promise<number | void> {
    return await getTracer().startActiveSpan(
      "oci-datastore commitPush",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const commitStart = Date.now();
          const data = manifest as unknown as InternalPushManifest;
          // The marks preparePush walked. A manifest without them clears
          // nothing (swamp-club #3860).
          const snap = data.dirtySnapshot ?? this.emptyDirtySnapshot();
          const signal = options?.signal;
          // The second half of preparePush's operation: it reuses the outcome
          // preparePush saw, so a push never stops between its two phases.
          await this.formatGate.ensureWithinOperation(signal);

          if (data.pushed === 0 && data.deleted === 0) {
            const noopMeta = await this.readPartitionMeta(signal);
            if (noopMeta && noopMeta.version === 2) {
              // v2: the dirty paths were walked and nothing needed pushing,
              // so mark the push as clean. commitSeq is only recorded when
              // the local cache is complete — pull fast path uses the same
              // commitSeq and must not skip unfetched shards (#1225).
              // Reads the index a concurrent prepare may be replacing, so it
              // holds the index lock; nothing in it calls OCI
              // (swamp-club#5586). Taken without the signal: this sidecar
              // update is non-fatal and must not turn into an abort, and the
              // holder is bounded by its own signal.
              const release = await this.acquireIndexLockTraced(undefined);
              try {
                // A fast-path manifest read no index, so the existing
                // commitSeq stays: arming here would vouch for commits
                // this cache never read (swamp-club #3193).
                const armCommitSeq = !data.indexUnread &&
                  !this.indexIsPartial && this.index &&
                  await this.localHasAllRemoteEntries();
                // Cleared after the await above, next to the write, so the
                // marks it clears are exactly the ones it persists.
                const localDirty = this.clearHandledMarks(snap);
                const sidecar = this.buildV2State({ localDirty });
                if (armCommitSeq) {
                  sidecar.commitSeq = this.armedCommitSeq(
                    (noopMeta as PartitionMetaV2).commitSeq,
                    sidecar.commitSeq,
                  );
                }
                sidecar.remoteIndexEtag = "";
                await this.writeSyncState(sidecar);
              } catch {
                // Non-fatal: sidecar update is opportunistic.
              } finally {
                release();
              }
              tracePhase("commitPush", commitStart, "v2noop");
              return 0;
            }

            const indexEtag = await this.pullIndex({
              forceRemote: true,
              signal,
            });
            if (
              indexEtag && this.index &&
              indexEtag !== "0" &&
              await this.localHasAllRemoteEntries()
            ) {
              try {
                await this.markSynced(indexEtag, snap);
              } catch {
                // Non-fatal: sidecar update is opportunistic.
              }
            }
            tracePhase("commitPush", commitStart, "noop");
            return 0;
          }

          const meta = await this.readPartitionMeta(signal);

          if (meta && meta.version === 2) {
            const result = await this.commitPushShardFirst(
              data,
              snap,
              meta as PartitionMetaV2,
              signal,
            );
            tracePhase(
              "commitPush",
              commitStart,
              `shard-first changes=${result}`,
            );
            return result;
          }

          console.info(
            "[oci-sync] Index is using monolithic format. Run 'swamp datastore migrate-index' to enable shard-first commits for improved concurrency.",
          );
          const result = await this.commitPushMonolith(data, snap, signal);
          tracePhase("commitPush", commitStart, `monolith changes=${result}`);
          return result;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  private async commitPushShardFirst(
    data: InternalPushManifest,
    snap: DirtySnapshot,
    v2Meta: PartitionMetaV2,
    signal?: AbortSignal,
  ): Promise<number> {
    // Captured before any intermediate sidecar write. `markSynced` writes a
    // sidecar literal with no commitSeq field at all, so reading the value
    // back after the push can lose it.
    const priorCommitSeq = this.syncState?.version === 2
      ? (this.syncState as DatastoreSyncStateV2).commitSeq
      : undefined;
    // Mirrors `preparePush`'s walk: only a scoped walk (or a bulk walk that
    // overflowed) turns local absences into remote deletes, and lazy pull
    // leaves entries un-hydrated on purpose (swamp-club #2242). Read from
    // the snapshot preparePush walked, not the live marks, which may have
    // changed since (swamp-club #3860).
    const deletionsReconciled = !this.lazyPullActive &&
      OciCacheSyncService.snapshotReconcilesDeletions(snap);
    const shardStart = Date.now();
    const committed = await this.commitShardChanges(
      data.newEntries,
      data.deletedKeys,
      v2Meta.commitSeq,
      signal,
      false,
      deletionsReconciled,
      true,
    );
    tracePhase(
      "commitPush.shards",
      shardStart,
      `dirty=${data.dirtyPartitionKeys.length}`,
    );

    // From here on it merges into the index a concurrent prepare may be
    // replacing, so it holds the index lock; nothing below calls OCI
    // (swamp-club#5586). The remote commit has landed, so the wait is not
    // abortable: an abort here would leave a live commit unmerged locally,
    // its marks uncleared. The holder is bounded by its own signal.
    const release = await this.acquireIndexLockTraced(undefined);
    try {
      return await this.finishShardFirstCommit(
        data,
        snap,
        v2Meta,
        committed,
        deletionsReconciled,
        priorCommitSeq,
      );
    } finally {
      release();
    }
  }

  /** The local half of a shard-first commit, run under the index lock. */
  private async finishShardFirstCommit(
    data: InternalPushManifest,
    snap: DirtySnapshot,
    v2Meta: PartitionMetaV2,
    committed: { commitSeq: number; upToDate: boolean },
    deletionsReconciled: boolean,
    priorCommitSeq: number | undefined,
  ): Promise<number> {
    // Update the local index cache from the in-memory state so
    // pullIndex's TTL cache and the fast-path sidecar stay coherent.
    // The monolithic remote upload is intentionally skipped — shards
    // are the source of truth in v2 and the monolith re-upload was
    // pure overhead (swamp-club#1034).
    const localStart = Date.now();
    if (!this.index) {
      this.index = {
        version: 1,
        lastPulled: new Date().toISOString(),
        entries: {},
      };
    }
    for (const [rel, entry] of Object.entries(data.newEntries)) {
      this.index.entries[rel] = entry;
    }
    for (const key of data.deletedKeys) {
      delete this.index.entries[key];
    }
    this.forgetCommittedUploads(data.newEntries, data.deletedKeys);
    this.index.lastPulled = new Date().toISOString();
    const indexComplete = await this.writeLocalIndexAfterPush(
      data.newEntries,
      data.deletedKeys,
    );
    this.indexMutated = false;
    tracePhase("commitPush.localIndex", localStart);

    try {
      // Record commitSeq when the index is complete (not a scoped
      // assembly) AND local cache has all remote entries — pull fast
      // path uses commitSeq and must not skip unfetched shards (#1225).
      //
      // A scoped push can arm too, without that walk: if the sidecar was
      // already at the commitSeq this push read, then nobody else committed
      // in between and this process wrote the only delta, so the cache is
      // still as complete as it was when it was last armed. That needs the
      // merged index to have persisted, or the next fast-path hit would
      // serve a truncated view, and it needs the push to have reconciled
      // its deletions — otherwise this push is itself what made the cache
      // incomplete (swamp-club #2242). `indexComplete` gates the stat-walk
      // arm too: a failed index write leaves disk missing this push's
      // entries, and an armed commitSeq would stop the next pull from ever
      // rebuilding it. Cheap checks first — the other arm is an O(index)
      // stat walk.
      // Re-checked here, after the earlier pushes' index writes: an own commit
      // `upToDate` counted is dropped if its write failed.
      const armCommitSeq = committed.upToDate && indexComplete &&
        this.ownCommitsCover(v2Meta.commitSeq, committed.commitSeq - 1) &&
        ((deletionsReconciled &&
          this.ownCommitsCover(priorCommitSeq, v2Meta.commitSeq)) ||
          (!this.indexIsPartial &&
            await this.localHasAllRemoteEntries()));
      // Cleared after the await above, next to the write, so the
      // marks it clears are exactly the ones it persists.
      const localDirty = this.clearHandledMarks(snap);
      const sidecar = this.buildV2State({ localDirty });
      if (armCommitSeq) {
        sidecar.commitSeq = this.armedCommitSeq(
          committed.commitSeq,
          sidecar.commitSeq,
        );
      }
      if (!indexComplete) {
        // Disk lacks this commit's entries, so nothing may arm past them, and
        // an overlapping push must not have.
        this.ownCommits.delete(committed.commitSeq);
        if ((sidecar.commitSeq ?? 0) > committed.commitSeq) {
          sidecar.commitSeq = undefined;
        }
      }
      sidecar.remoteIndexEtag = "";
      await this.writeSyncState(sidecar);
    } catch {
      // Non-fatal: sidecar update is opportunistic.
    }

    return data.pushed + data.deleted;
  }

  private async commitPushMonolith(
    data: InternalPushManifest,
    snap: DirtySnapshot,
    signal?: AbortSignal,
  ): Promise<number> {
    const monolithStart = Date.now();
    await this.pullIndex({ forceRemote: true, signal });

    if (this.index) {
      for (const [rel, entry] of Object.entries(data.newEntries)) {
        this.index.entries[rel] = entry;
      }
      for (const key of data.deletedKeys) {
        delete this.index.entries[key];
      }
      this.index.lastPulled = new Date().toISOString();

      const indexData = new TextEncoder().encode(JSON.stringify(this.index));
      const putResult = await retryWithBackoff(
        () => this.oci.putObject(this.indexKey(), indexData, signal),
        { signal },
      );
      await this.writeLastSynced(this.index);
      this.indexMutated = false;
      this.forgetCommittedUploads(data.newEntries, data.deletedKeys);

      const dirtyKeys = data.dirtyPartitionKeys.length > 0
        ? new Set(data.dirtyPartitionKeys)
        : undefined;
      await this.writePartitionedIndex(this.index, signal, dirtyKeys);
      tracePhase("commitPushMonolith.writeback", monolithStart);

      if (
        putResult.etag && putResult.etag !== "0" &&
        await this.localHasAllRemoteEntries()
      ) {
        try {
          await this.markSynced(putResult.etag, snap);
        } catch {
          // Non-fatal: sidecar update is opportunistic.
        }
      }
    }

    return data.pushed + data.deleted;
  }

  /**
   * Replaces `.datastore-index.json`. Every write of that file comes through
   * here, so a key an operation drops from it while a file stays at its path
   * is recorded first (swamp-club#4112). `text` is what to write when it is
   * not a re-serialized `index`.
   */
  private async writeLastSynced(
    index: DatastoreIndex,
    text?: string,
  ): Promise<void> {
    await this.beforeIndexWrite();
    await this.recordPeerDeleted(index.entries);
    await atomicWriteTextFile(
      this.indexPath,
      text ?? JSON.stringify(index, null, 2),
    );
  }

  /**
   * Field-level update of `.datastore-index.json`. It reads the file fresh,
   * so entries a concurrent push committed since the last read survive, and
   * it writes only when something changed, and never when there is no file.
   * `mtimes` is this copy's verified mtime for entries the file already holds.
   */
  private async mergeIntoLastSynced(changes: {
    upserts?: Record<string, IndexEntry>;
    removals?: Iterable<string>;
    mtimes?: ReadonlyMap<string, string>;
  }): Promise<void> {
    let onDisk: DatastoreIndex | null = null;
    try {
      onDisk = JSON.parse(
        await Deno.readTextFile(this.indexPath),
      ) as DatastoreIndex;
    } catch (err) {
      if (!(err instanceof Deno.errors.NotFound)) throw err;
    }
    // A partial index made here would read as a cache that has synced, and
    // defeat the refusal in repairUnpushedFiles.
    if (!onDisk?.entries) return;
    const target: DatastoreIndex = onDisk;
    let changed = false;
    for (const [rel, entry] of Object.entries(changes.upserts ?? {})) {
      const current = target.entries[rel];
      if (
        current && sameRemoteEntry(current, entry) &&
        current.localMtime === entry.localMtime
      ) {
        continue;
      }
      target.entries[rel] = entry;
      changed = true;
    }
    for (const rel of changes.removals ?? []) {
      if (target.entries[rel]) {
        delete target.entries[rel];
        changed = true;
      }
    }
    for (const [rel, mtime] of changes.mtimes ?? []) {
      const entry = target.entries[rel];
      if (entry && entry.localMtime !== mtime) {
        entry.localMtime = mtime;
        changed = true;
      }
    }
    if (!changed) return;
    await this.writeLastSynced(target);
  }

  /** Whether a regular file sits at `rel`; a symlink is never followed. */
  private async isRegularCacheFile(rel: string): Promise<boolean> {
    let localPath: string;
    try {
      localPath = assertSafePath(this.cachePath, this.localRelPath(rel));
    } catch {
      return false;
    }
    try {
      return (await Deno.lstat(localPath)).isFile;
    } catch (err) {
      // A path under a file that replaced its directory has no file either.
      if (
        err instanceof Deno.errors.NotFound ||
        err instanceof Deno.errors.NotADirectory
      ) {
        return false;
      }
      throw err;
    }
  }

  /**
   * The peer-deleted record; empty when there is none. A record that cannot be
   * read throws: reading it as empty would let a repair upload the copies it
   * lists, undoing peers' deletes.
   */
  private async readPeerDeleted(): Promise<Set<string>> {
    let text: string;
    try {
      text = await Deno.readTextFile(this.peerDeletedPath);
    } catch (err) {
      if (err instanceof Deno.errors.NotFound) return new Set();
      throw err;
    }
    const parsed = JSON.parse(text);
    if (parsed?.version !== 1 || !Array.isArray(parsed.keys)) {
      throw new Error(`${PEER_DELETED_FILE} is not a version 1 record`);
    }
    return new Set(parsed.keys.filter((k: unknown) => typeof k === "string"));
  }

  /**
   * Updates the peer-deleted record before last-synced becomes `next`. A key
   * `next` drops while a regular file stays at its path is recorded, because
   * that copy would otherwise read as a file the remote never received and
   * `repairUnpushedFiles` would bring the delete back. A key is forgotten once
   * `next` holds it again or its file is gone. Never throws: a lost record
   * must not fail a sync that otherwise succeeded.
   */
  private async recordPeerDeleted(
    next: Record<string, IndexEntry>,
  ): Promise<void> {
    try {
      const recorded = await this.readPeerDeleted();
      let changed = false;
      const prior = await this.readLastSyncedEntries() ?? {};
      for (const rel of Object.keys(prior)) {
        if (next[rel] || recorded.has(rel)) continue;
        if (isInternalCacheFile(rel)) continue;
        if (isStrayNamespacePath(rel, this.namespace)) continue;
        if (await this.isRegularCacheFile(rel)) {
          recorded.add(rel);
          changed = true;
        }
      }
      for (const rel of [...recorded]) {
        if (next[rel] || !(await this.isRegularCacheFile(rel))) {
          recorded.delete(rel);
          changed = true;
        }
      }
      if (!changed) return;
      await ensureDir(this.cachePath);
      await atomicWriteTextFile(
        this.peerDeletedPath,
        JSON.stringify({ version: 1, keys: [...recorded].sort() }, null, 2),
      );
    } catch (err) {
      console.warn(
        `[oci-sync] Could not update the peer-deleted record: ${err}. A copy a ` +
          `peer deleted may now read as unpushed, and a real repair would ` +
          `upload it.`,
      );
    }
  }

  /** Saves the in-memory index as `.datastore-index.json`. */
  private async saveIndex(): Promise<void> {
    if (!this.index) return;
    await ensureDir(this.cachePath);
    await this.writeLastSynced(this.index);
  }

  /**
   * Entries of the on-disk `.datastore-index.json`: what this cache last
   * synced. Read before a pull or push replaces the index. Only remote reads
   * and committed pushes write that file, so unlike the in-memory index it
   * never holds an entry from a push whose commit failed. Null when absent
   * or unreadable.
   */
  private async readLastSyncedEntries(): Promise<
    Record<string, IndexEntry> | null
  > {
    try {
      const parsed = JSON.parse(
        await Deno.readTextFile(this.indexPath),
      ) as DatastoreIndex;
      return parsed?.entries ?? null;
    } catch {
      return null;
    }
  }

  /**
   * Which entries an assembled index speaks for. A dirty-shards-only
   * assembly read some shards, so only entries those shards hold can be
   * missing because a peer removed them; a full assembly or monolith read
   * speaks for every entry.
   */
  private assembledScope(
    readKeys: ReadonlySet<string> | null | undefined,
  ): (rel: string) => boolean {
    if (!readKeys) return () => true;
    return (rel) => {
      const key = OciCacheSyncService.partitionKeyFromPath(rel);
      return key !== undefined && readKeys.has(key);
    };
  }

  /**
   * Removes local copies of files a peer deleted from the remote
   * (swamp-club #2999). A file is a candidate when its entry was in
   * `prior` (the last-synced index), is in scope, and is absent from the
   * index just read from the remote. Without this, a pull leaves the file
   * behind with no index entry, and the next push walk uploads it again —
   * undoing the peer's `swamp data gc`.
   *
   * Callers pass `prior` only when `this.index` is an authoritative remote
   * read. Nothing is removed when no in-scope entry remains remotely: an
   * empty index reads the same as a wiped one, and removing every file on
   * that evidence would empty the cache.
   */
  private async removePeerDeletedFiles(
    prior: Record<string, IndexEntry> | null,
    inScope: (rel: string) => boolean,
    signal?: AbortSignal,
  ): Promise<number> {
    if (!prior || !this.index) return 0;
    const current = this.index.entries;
    const candidates: Array<[string, IndexEntry]> = [];
    for (const [rel, entry] of Object.entries(prior)) {
      if (isInternalCacheFile(rel)) continue;
      if (isStrayNamespacePath(rel, this.namespace)) continue;
      if (!inScope(rel) || current[rel]) continue;
      candidates.push([rel, entry]);
    }
    if (candidates.length === 0) return 0;
    if (!Object.keys(current).some(inScope)) return 0;
    return await this.removeUnchangedFiles(candidates, signal);
  }

  /**
   * Removes each local file whose content is provably what `entry`
   * recorded at sync time — same size, plus a matching sha256 (or, for a
   * hashless entry, this copy's own mtime record) — then any parent
   * directories the
   * removal emptied.
   * A file that changed locally holds work no remote has, so it is kept
   * for the next push to send. Returns how many files were removed.
   */
  private async removeUnchangedFiles(
    candidates: ReadonlyArray<[string, IndexEntry]>,
    signal?: AbortSignal,
  ): Promise<number> {
    let removed = 0;
    let kept = 0;
    const failed: string[] = [];
    for (let i = 0; i < candidates.length; i += this.pullConcurrency) {
      throwIfAborted(signal);
      const batch = candidates.slice(i, i + this.pullConcurrency);
      const results = await Promise.all(
        batch.map(([rel, entry]) => this.removeIfUnchanged(rel, entry)),
      );
      for (let j = 0; j < results.length; j++) {
        if (results[j] === "removed") removed++;
        else if (results[j] === "changed") kept++;
        else if (results[j] === "failed") failed.push(batch[j][0]);
      }
    }
    if (kept > 0) {
      console.warn(
        `[oci-sync] Kept ${kept} local file(s) that a peer deleted from the ` +
          `remote, because they changed locally. A later push that walks ` +
          `them uploads them.`,
      );
    }
    if (failed.length > 0) {
      console.warn(
        `[oci-sync] Could not remove ${failed.length} local file(s) that a peer ` +
          `deleted from the remote (first: ${failed[0]}). Remove them by ` +
          `hand, or a later push that walks them uploads them again.`,
      );
    }
    return removed;
  }

  private async removeIfUnchanged(
    rel: string,
    entry: IndexEntry,
  ): Promise<"removed" | "changed" | "absent" | "failed"> {
    const localRel = this.localRelPath(rel);
    if (this.dirtyPaths.has(localRel)) return "changed";
    let localPath: string;
    try {
      localPath = assertSafePath(this.cachePath, localRel);
    } catch {
      return "absent";
    }
    try {
      const stat = await Deno.stat(localPath);
      if (!stat.isFile) return "absent";
      if (stat.size !== entry.size) return "changed";
      // Removal destroys the copy, so the hash decides whenever there is
      // one: on a coarse-mtime filesystem a same-size rewrite in the same
      // second keeps the recorded mtime. Only a hashless entry falls back
      // to this copy's own mtime record, which also requires the file to
      // be over a second old. The entry's localMtime is the pusher's and
      // cannot vouch for this copy (swamp-club#3546).
      if (entry.sha256) {
        if (await streamingSha256(localPath) !== entry.sha256) {
          return "changed";
        }
      } else if (!(await this.ownRecordFor(rel, stat, true))) {
        return "changed";
      }
    } catch {
      return "absent";
    }
    try {
      await Deno.remove(localPath);
    } catch (err) {
      return err instanceof Deno.errors.NotFound ? "absent" : "failed";
    }
    await this.forgetOwnMtime(rel);
    await this.removeEmptyParents(localPath);
    return "removed";
  }

  /**
   * Removes directories emptied by a file removal, walking up from the
   * file's directory. Stops at the first non-empty directory and never
   * removes a top-level subdir (`data/`, `outputs/`, ...) or the namespace
   * root. A peer's GC leaves no empty version directories, so this one
   * should not either.
   */
  private async removeEmptyParents(filePath: string): Promise<void> {
    const keepDepth = this.namespace ? 2 : 1;
    let dir = dirname(filePath);
    while (true) {
      const rel = relative(this.cachePath, dir);
      if (rel === "" || rel.startsWith("..")) return;
      if (rel.split(/[\\/]/).length <= keepDepth) return;
      try {
        await Deno.remove(dir);
      } catch {
        return;
      }
      dir = dirname(dir);
    }
  }

  /**
   * Returns true iff every entry in the in-memory remote index has a
   * local file with matching size. Used by `pushChanged`'s no-writeback
   * branch to distinguish "local matches remote" from "local is missing
   * remote files" — the per-local-file walk above can't tell them
   * apart on its own.
   */
  private async localHasAllRemoteEntries(
    index: DatastoreIndex | null = this.index,
  ): Promise<boolean> {
    if (!index) return false;
    if (this.lazyPullActive) return false;
    for (const [rel, entry] of Object.entries(index.entries)) {
      if (isInternalCacheFile(rel)) continue;
      // Never pulled, so never local; must not keep the fast path unarmed.
      if (isStrayNamespacePath(rel, this.namespace)) continue;
      const localPath = assertSafePath(this.cachePath, this.localRelPath(rel));
      try {
        const stat = await Deno.stat(localPath);
        if (stat.size !== entry.size) {
          if (traceEnabled()) {
            console.debug(
              `[oci-sync] localHasAllRemoteEntries: size mismatch for ${rel} (local=${stat.size}, index=${entry.size})`,
            );
          }
          return false;
        }
      } catch {
        if (traceEnabled()) {
          console.debug(
            `[oci-sync] localHasAllRemoteEntries: missing locally: ${rel}`,
          );
        }
        return false;
      }
    }
    return true;
  }

  /**
   * Walks what a push must send: the snapshot's dirty paths when it lists
   * any and no bulk mark stands, otherwise the whole cache. Returns the
   * files to upload and the index entries to delete remotely.
   *
   * Only a dirty path's own stat reporting it absent turns its entries into
   * remote deletes (markDirty contract rule #2). A file that vanishes later
   * in the walk is skipped and its mark kept, recorded on `snap`, never a
   * delete and never a failure (swamp-club #3860, swamp-club #2421). A
   * whole-cache walk that throws after the cache root was found aborts the
   * push: what it did not visit would otherwise read as deleted.
   *
   * Dirty marks overlap: core marks a data name with its version directory
   * and `latest` in one command. Each key is listed once however many marks
   * cover it, so nothing is uploaded twice and no key gets two concurrent
   * deletes (swamp-club#4583). A file keeps the mark it was first found
   * under; every mark that covers it contains it, so whichever one stays
   * unhandled still finds it on the next push.
   */
  private async collectPushWork(
    snap: DirtySnapshot,
    warnSkips: boolean,
  ): Promise<{ toPush: PushCandidate[]; toDelete: string[] }> {
    const nsPrefix = this.namespace ? `${this.namespace}/` : "";
    const toPush: PushCandidate[] = [];
    const toDelete: string[] = [];
    const useScopedWalk = !snap.bulkInvalidated && snap.paths.size > 0;
    // Doubled-path strays (swamp-club#2404) are never pushed; the ones
    // the index can vouch for are removed from disk.
    let straysRemoved = 0;
    let straysKept = 0;
    const skipStray = async (bareRel: string, absPath: string) => {
      if (!isStrayNamespacePath(bareRel, this.namespace)) return false;
      if (await this.removeVerifiedStray(absPath, bareRel)) {
        straysRemoved++;
      } else {
        straysKept++;
      }
      return true;
    };

    if (useScopedWalk) {
      // Files whose verdict an earlier mark already took, and keys already
      // queued for delete (swamp-club#4583).
      const checked = new Set<string>();
      const queuedDeletes = new Set<string>();
      const queueDelete = (key: string) => {
        if (queuedDeletes.has(key)) return;
        queuedDeletes.add(key);
        toDelete.push(key);
      };
      for (const dirtyPath of snap.paths.keys()) {
        const absPath = join(this.cachePath, dirtyPath);
        const bareDirtyPath = nsPrefix && dirtyPath.startsWith(nsPrefix)
          ? dirtyPath.substring(nsPrefix.length)
          : dirtyPath;
        let stat: Deno.FileInfo;
        try {
          stat = await Deno.stat(absPath);
        } catch (err) {
          if (!(err instanceof Deno.errors.NotFound)) {
            // Non-absence error (permission, I/O, NFS timeout) — do not
            // assume deletion intent. Skip this dirty path and keep its
            // mark; the next push retries it.
            snap.unhandled.add(dirtyPath);
            continue;
          }
          // Path is genuinely absent — collect matching index entries
          // for OCI deletion (markDirty contract rule #2). Skip when
          // lazy pull is active: absent files are un-hydrated, not
          // deleted.
          if (!this.lazyPullActive && this.index) {
            for (const key of Object.keys(this.index.entries)) {
              if (isInternalCacheFile(key)) continue;
              if (isStrayNamespacePath(key, this.namespace)) continue;
              if (
                key === bareDirtyPath ||
                key.startsWith(bareDirtyPath + "/")
              ) {
                queueDelete(key);
              }
            }
          }
          continue;
        }
        if (stat.isFile) {
          // Again without the namespace: `<ns>/_control/x` is a control-plane
          // key, and `<ns>/.datastore-index.json` would be a monolith.
          if (
            isInternalCacheFile(dirtyPath) ||
            isInternalCacheFile(bareDirtyPath) ||
            await skipStray(bareDirtyPath, absPath)
          ) {
            continue;
          }
          if (checked.has(bareDirtyPath)) continue;
          let verdict: "push" | "skip" | "vanished";
          try {
            verdict = await this.fileNeedsPush(absPath, bareDirtyPath);
          } catch {
            // Unreadable (permission, I/O): keep the mark, as above.
            snap.unhandled.add(dirtyPath);
            continue;
          }
          checked.add(bareDirtyPath);
          if (verdict === "vanished") {
            snap.unhandled.add(dirtyPath);
          } else if (verdict === "push") {
            toPush.push({
              rel: bareDirtyPath,
              path: absPath,
              mark: dirtyPath,
              base: this.indexVersion(bareDirtyPath),
            });
          }
        } else if (stat.isDirectory) {
          const localFilesInDir = new Set<string>();
          // A subdirectory removed mid-walk is skipped; what it held is
          // unknown, so the mark stays and nothing under it is deleted.
          let subtreeVanished = false;
          try {
            for await (
              const entry of this.walkCacheFiles(absPath, () => {
                subtreeVanished = true;
              })
            ) {
              const rel = toKeyPath(relative(this.cachePath, entry.path));
              if (isInternalCacheFile(rel)) continue;
              const bareRel = nsPrefix && rel.startsWith(nsPrefix)
                ? rel.substring(nsPrefix.length)
                : rel;
              // Again without the namespace, as for a dirty file above.
              if (isInternalCacheFile(bareRel)) continue;
              if (await skipStray(bareRel, entry.path)) continue;
              // Listed even when it vanishes below: a file seen in the walk
              // is never a delete in the same push.
              localFilesInDir.add(bareRel);
              // Only after the add above: a file checked under another mark
              // is still present for this mark's deletes below.
              if (checked.has(bareRel)) continue;
              const verdict = await this.fileNeedsPush(entry.path, bareRel);
              checked.add(bareRel);
              if (verdict === "vanished") {
                snap.unhandled.add(dirtyPath);
              } else if (verdict === "push") {
                toPush.push({
                  rel: bareRel,
                  path: entry.path,
                  mark: dirtyPath,
                  base: this.indexVersion(bareRel),
                });
              }
            }
          } catch {
            // A directory under it could not be read. What was not visited
            // is unknown, so queue no deletes under it and keep its mark.
            snap.unhandled.add(dirtyPath);
            continue;
          }
          if (subtreeVanished) {
            snap.unhandled.add(dirtyPath);
            continue;
          }
          // Check for index entries under this directory that no
          // longer have local files (file deleted but dir remains).
          if (!this.lazyPullActive && this.index) {
            const prefix = bareDirtyPath.endsWith("/")
              ? bareDirtyPath
              : bareDirtyPath + "/";
            for (const key of Object.keys(this.index.entries)) {
              if (isInternalCacheFile(key)) continue;
              if (isStrayNamespacePath(key, this.namespace)) continue;
              if (key.startsWith(prefix) && !localFilesInDir.has(key)) {
                queueDelete(key);
              }
            }
          }
        }
      }
    } else {
      // Detect foreign namespace directories to exclude from the walk.
      // The bound namespace is exempt — its files are pushed with the
      // namespace prefix stripped from rel so dataKey() produces the
      // correct remote key (swamp-club#1280).
      const namespaceDirs = this.namespace
        ? await detectNamespaceDirs(this.cachePath, this.namespace)
        : new Set<string>();
      let namespaceDirSkips = 0;
      let soloLayoutSkips = 0;
      const localFiles = new Set<string>();
      // A cache directory that does not exist yet holds nothing to push.
      // Once it exists, a walk that cannot read a directory aborts the
      // push: a truncated walk would read every file it never reached as
      // deleted. A directory that vanished is skipped instead.
      let cacheExists = true;
      try {
        await Deno.stat(this.cachePath);
      } catch (err) {
        if (!(err instanceof Deno.errors.NotFound)) throw err;
        cacheExists = false;
      }
      if (cacheExists) {
        // A directory removed mid-walk (a peer step's GC) is skipped and
        // the walk goes on; the marks stay, as for a vanished file.
        for await (
          const entry of this.walkCacheFiles(this.cachePath, () => {
            snap.incomplete = true;
          })
        ) {
          const rel = toKeyPath(relative(this.cachePath, entry.path));
          if (isInternalCacheFile(rel)) continue;
          if (nsPrefix && !rel.startsWith(nsPrefix)) {
            soloLayoutSkips++;
            continue;
          }
          if (isInsideNamespaceDir(rel, namespaceDirs)) {
            namespaceDirSkips++;
            continue;
          }
          const bareRel = nsPrefix && rel.startsWith(nsPrefix)
            ? rel.substring(nsPrefix.length)
            : rel;
          // Again without the namespace, as for a dirty file above.
          if (isInternalCacheFile(bareRel)) continue;
          if (await skipStray(bareRel, entry.path)) continue;
          localFiles.add(bareRel);
          const verdict = await this.fileNeedsPush(entry.path, bareRel);
          if (verdict === "vanished") {
            snap.incomplete = true;
          } else if (verdict === "push") {
            toPush.push({
              rel: bareRel,
              path: entry.path,
              mark: null,
              base: this.indexVersion(bareRel),
            });
          }
        }
      }
      if (warnSkips && soloLayoutSkips > 0) {
        console.warn(
          `[oci-sync] Skipped ${soloLayoutSkips} solo-layout file(s) outside the bound ` +
            `namespace "${this.namespace}". These are stale leftovers — ` +
            `investigate and remove them.`,
        );
      }
      if (warnSkips && namespaceDirSkips > 0) {
        console.warn(
          `[oci-sync] Skipped ${namespaceDirSkips} file(s) inside namespace directories ` +
            `found under the cache root (${[...namespaceDirs].join(", ")}). ` +
            `These directories should not be inside this cache — investigate and remove them.`,
        );
      }
      // Compare index against local files to find deletions (rule #2).
      // Only when per-path dirty tracking overflowed — a no-path
      // markDirty() is a modification signal, not a deletion signal.
      // Also skip when lazy pull is active to avoid deleting un-hydrated
      // content.
      if (snap.overflowed && !this.lazyPullActive && this.index) {
        for (const key of Object.keys(this.index.entries)) {
          if (isInternalCacheFile(key)) continue;
          if (isStrayNamespacePath(key, this.namespace)) continue;
          if (isInsideNamespaceDir(key, namespaceDirs)) continue;
          if (localFiles.has(key)) continue;
          if (this.lazyPullActive && isLazySkippable(key)) continue;
          toDelete.push(key);
        }
      }
    }
    this.warnStrays(straysRemoved, straysKept);
    return { toPush, toDelete };
  }

  /**
   * Yields every non-directory entry under `dir` (files and symlinks, which
   * are not followed), as `@std/fs` `walk` with `includeDirs: false` does.
   * Unlike `walk`, a directory that vanishes before it is listed does not
   * end the iteration: it calls `onVanished` and the walk goes on. Any other
   * read error is thrown. Each listing is read in full before recursing, as
   * a lazy listing can skip entries while others are removed.
   */
  private async *walkCacheFiles(
    dir: string,
    onVanished: () => void,
  ): AsyncGenerator<{ path: string }> {
    let entries: Deno.DirEntry[];
    try {
      entries = await this.listCacheDir(dir);
    } catch (err) {
      if (!(err instanceof Deno.errors.NotFound)) throw err;
      onVanished();
      return;
    }
    for (const entry of entries) {
      const path = join(dir, entry.name);
      if (entry.isDirectory) {
        yield* this.walkCacheFiles(path, onVanished);
      } else {
        yield { path };
      }
    }
  }

  /** One directory's entries, read in full. */
  private async listCacheDir(dir: string): Promise<Deno.DirEntry[]> {
    const entries: Deno.DirEntry[] = [];
    for await (const entry of Deno.readDir(dir)) entries.push(entry);
    return entries;
  }

  /**
   * Uploads a push walk's files in batches of `pushConcurrency`, calling
   * `onUploaded` for each one sent. A file that vanished before it could
   * be read is skipped and its mark kept on `snap`. Returns the failures.
   *
   * A failed push leaves its marks as they were, so the retry sends what
   * did not go. A file a whole-cache walk found under no mark at all gets a
   * bulk mark, or the next push could take the clean fast path past it.
   */
  private async uploadPushCandidates(
    toPush: PushCandidate[],
    snap: DirtySnapshot,
    signal: AbortSignal | undefined,
    onUploaded: (rel: string, entry: IndexEntry) => void,
    startSeq: number,
  ): Promise<Array<{ file: string; error: unknown }>> {
    const failures: Array<{ file: string; error: unknown }> = [];
    let unmarkedFailure = false;
    for (let i = 0; i < toPush.length; i += this.pushConcurrency) {
      if (signal?.aborted) {
        if (unmarkedFailure || toPush.slice(i).some((c) => c.mark === null)) {
          await this.markDirty();
        }
        throwIfAborted(signal);
      }
      const batch = toPush.slice(i, i + this.pushConcurrency);
      const results = await Promise.allSettled(
        batch.map(({ rel, path, base }) =>
          this.uploadWalkedFile(rel, path, base, startSeq, signal)
        ),
      );
      for (let j = 0; j < results.length; j++) {
        const result = results[j];
        const candidate = batch[j];
        if (result.status === "rejected") {
          failures.push({ file: candidate.rel, error: result.reason });
          if (candidate.mark === null) unmarkedFailure = true;
        } else if (result.value === null) {
          if (candidate.mark === null) snap.incomplete = true;
          else snap.unhandled.add(candidate.mark);
        } else {
          onUploaded(candidate.rel, result.value);
        }
      }
    }
    if (unmarkedFailure) await this.markDirty();
    return failures;
  }

  /**
   * Uploads one file a push walk found, without marking the cache dirty:
   * the push's own snapshot already covers it, and a mark here would be
   * newer than the snapshot, so no push could ever clear it (swamp-club
   * #3860). Returns the file's new index entry, or null when the file
   * vanished before it could be read — the caller keeps its mark.
   */
  private async uploadWalkedFile(
    rel: string,
    localPath: string,
    base: string | null,
    startSeq: number,
    signal?: AbortSignal,
  ): Promise<IndexEntry | null> {
    if (!isWithinDir(this.cachePath, normalize(localPath))) {
      throw new Error(`Path traversal detected: ${localPath}`);
    }
    let preReadStat: Deno.FileInfo;
    try {
      // Stat before the read, as in pushFile.
      preReadStat = await Deno.stat(localPath);
    } catch (err) {
      if (err instanceof Deno.errors.NotFound) return null;
      throw err;
    }
    // A concurrent prepare on this service already sent this file, and it
    // has not changed since: reuse that upload, so N overlapping step pushes
    // send it once, not N times. The entry still goes in this push's
    // manifest, so this commit indexes it even if that push never commits
    // (swamp-club#5586). Only while the index still holds the version that
    // walk judged the file against: once another writer has committed the
    // key, the object may hold its bytes, so the file is sent again. An
    // upload a commit has indexed is reused only by a prepare that started
    // before that commit, which may have read the index before it: any later
    // prepare reads the index the commit wrote, and a key deleted since then
    // must not come back from an old upload. Records expire with the push
    // timeout. Checked and recorded with no await between, so two prepares
    // never both miss.
    const mtimeMs = preReadStat.mtime?.getTime() ?? null;
    const reusable = (w: WalkUpload | undefined): w is WalkUpload =>
      w !== undefined && mtimeMs !== null && w.mtimeMs === mtimeMs &&
      w.size === preReadStat.size && w.base === base &&
      Date.now() - w.createdAt <= WALK_UPLOAD_TTL_MS &&
      (w.committedAtSeq === undefined || startSeq <= w.committedAtSeq);
    let sent = this.walkUploads.get(rel);
    let localHash: string | null = null;
    while (reusable(sent)) {
      const entry = await waitUnlessAborted(
        sent.entry.catch(() => null),
        signal,
      );
      if (entry) {
        // Size and mtime can match after a rewrite within one mtime tick:
        // reuse only bytes that hash the same as the file now.
        localHash ??= await streamingSha256(localPath).catch(() => null);
        if (localHash !== null && localHash === entry.sha256) return entry;
        break;
      }
      // That upload failed. If another waiter has already sent it again,
      // wait for that one instead of sending a third copy.
      const next = this.walkUploads.get(rel);
      if (next === sent) break;
      sent = next;
    }
    const upload = this.sendWalkedFile(rel, localPath, preReadStat, signal);
    this.walkUploads.set(rel, {
      size: preReadStat.size,
      mtimeMs,
      base,
      entry: upload,
      createdAt: Date.now(),
    });
    try {
      const entry = await upload;
      if (entry === null) this.forgetWalkUpload(rel, upload);
      return entry;
    } catch (err) {
      // A failed upload is never reused: the next prepare sends it again.
      this.forgetWalkUpload(rel, upload);
      throw err;
    }
  }

  /**
   * Identifies the index entry for `rel` the walk sees: its sha256, or its
   * size and lastModified for a hashless entry; null when there is none.
   */
  private indexVersion(rel: string): string | null {
    const entry = this.index?.entries[rel];
    if (!entry) return null;
    return entry.sha256 ?? `${entry.size}@${entry.lastModified}`;
  }

  /** Drops `rel`'s upload record if it is still `upload`. */
  private forgetWalkUpload(
    rel: string,
    upload: Promise<IndexEntry | null>,
  ): void {
    if (this.walkUploads.get(rel)?.entry === upload) {
      this.walkUploads.delete(rel);
    }
  }

  /**
   * Stamps the upload records a commit has now indexed with the current
   * prepare sequence number, and drops those of keys it deleted. Stamped
   * records are dropped once no prepare is running: one already running may
   * have read the index before this commit and still judge those files
   * against it.
   */
  private forgetCommittedUploads(
    entries: Record<string, IndexEntry>,
    deleted: Iterable<string>,
  ): void {
    for (const rel of deleted) this.walkUploads.delete(rel);
    const seq = this.prepareSeq;
    for (const [rel, entry] of Object.entries(entries)) {
      const sent = this.walkUploads.get(rel);
      if (!sent) continue;
      void sent.entry.then((uploaded) => {
        if (uploaded?.sha256 !== entry.sha256) return;
        sent.committedAtSeq ??= seq;
        if (this.preparesInFlight === 0) this.purgeCommittedUploads();
      }, () => {});
    }
  }

  /** Drops every upload record a commit has indexed, or that has expired. */
  private purgeCommittedUploads(): void {
    const now = Date.now();
    for (const [rel, sent] of this.walkUploads) {
      if (
        sent.committedAtSeq !== undefined ||
        now - sent.createdAt > WALK_UPLOAD_TTL_MS
      ) {
        this.walkUploads.delete(rel);
      }
    }
  }

  /**
   * Reads, hashes and uploads one walked file whose stat was taken before
   * the read. Returns its index entry, or null when it vanished first.
   */
  private async sendWalkedFile(
    rel: string,
    localPath: string,
    preReadStat: Deno.FileInfo,
    signal?: AbortSignal,
  ): Promise<IndexEntry | null> {
    let data: Uint8Array<ArrayBuffer>;
    try {
      data = await Deno.readFile(localPath);
    } catch (err) {
      if (err instanceof Deno.errors.NotFound) return null;
      throw err;
    }
    const hashBuffer = await crypto.subtle.digest("SHA-256", data);
    const sha256 = Array.from(new Uint8Array(hashBuffer))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");
    await retryWithBackoff(
      () => this.oci.putObject(this.dataKey(rel), data, signal),
      { signal },
    );
    await this.recordOwnMtime(rel, preReadStat, sha256);
    let mtime = preReadStat.mtime;
    try {
      mtime = (await Deno.stat(localPath)).mtime;
    } catch (err) {
      // Removed after the upload: the bytes sent are still the entry.
      if (!(err instanceof Deno.errors.NotFound)) throw err;
    }
    return {
      key: rel,
      size: data.length,
      lastModified: new Date().toISOString(),
      localMtime: mtime?.toISOString(),
      sha256,
    };
  }

  /**
   * Change detection for a single file during push walk. Only this copy's
   * own mtime record may skip the hash: the index's localMtime is the
   * pusher's (swamp-club#3546).
   * 1. Size differs → needs push
   * 2. Own record matches, index has sha256 → push iff the recorded hash
   *    differs from the index's
   * 3. No matching own record, index has sha256 → SHA-256 comparison
   * 4. Index has no sha256 → skip with a matching own record, else push
   *    (the upload records a sha256, so the entry migrates)
   *
   * Returns "vanished" when the file is gone by the time it is read: the
   * walk listed it, then a rename or a delete took it away (swamp-club
   * #3860). A dangling symlink is "skip": it is not data, and it would
   * read as vanished on every walk, so its mark could never clear.
   */
  private async fileNeedsPush(
    absPath: string,
    rel: string,
  ): Promise<"push" | "skip" | "vanished"> {
    try {
      return await this.fileChanged(absPath, rel) ? "push" : "skip";
    } catch (err) {
      if (!(err instanceof Deno.errors.NotFound)) throw err;
      try {
        if ((await Deno.lstat(absPath)).isSymlink) return "skip";
      } catch (lstatErr) {
        if (!(lstatErr instanceof Deno.errors.NotFound)) throw lstatErr;
      }
      return "vanished";
    }
  }

  private async fileChanged(absPath: string, rel: string): Promise<boolean> {
    const stat = await Deno.stat(absPath);
    const existing = this.index?.entries[rel];
    if (!existing) return true;

    if (existing.size !== stat.size) return true;

    // Hashless: nothing to hash against, so any matching record skips,
    // as the index mtime did before.
    if (!existing.sha256) return !(await this.ownRecordFor(rel, stat, false));
    const own = await this.ownRecordFor(rel, stat, true);
    if (own?.sha256) return own.sha256 !== existing.sha256;

    const localHash = await streamingSha256(absPath);
    if (localHash !== existing.sha256) return true;
    await this.recordOwnMtime(rel, stat, localHash);
    return false;
  }

  /**
   * Derives a partition key from a relative path. Covers all datastore
   * subdirectories:
   *
   * Per-model (data/, outputs/, definitions-evaluated/):
   *   `{subdir}--{type segments}--{modelId}`
   *
   * Per-workflow (workflow-runs/):
   *   `{subdir}--{workflowId}`
   *
   * Single-shard (workflows-evaluated, auto-definitions, audit, telemetry, logs, files):
   *   `{subdir}`
   *
   * Unknown/legacy prefixes (bundles, vault-bundles, report-bundles, etc.):
   *   `{subdir}`
   *
   * Root-level files (single segment, no subdirectory):
   *   `_root`
   */
  static partitionKeyFromPath(rel: string): string | undefined {
    const segments = rel.split("/");
    if (segments.length < 2) {
      return segments.length === 1 && segments[0] !== "" ? "_root" : undefined;
    }
    const subdir = segments[0];

    switch (subdir) {
      case "data":
      case "outputs":
      case "definitions-evaluated": {
        if (segments.length < 4) return undefined;
        const prefixEnd = segments.length >= 6
          ? segments.length - 3
          : segments.length - 1;
        return segments.slice(0, prefixEnd).join("--");
      }
      case "workflow-runs": {
        if (segments.length < 3) return undefined;
        return `${subdir}--${segments[1]}`;
      }
      case "workflows-evaluated":
      case "auto-definitions":
      case "audit":
      case "telemetry":
      case "logs":
      case "files":
      case "config":
        return subdir;
      default:
        return subdir;
    }
  }

  private static groupEntriesByPartition(
    entries: Record<string, IndexEntry>,
  ): Map<string, Record<string, IndexEntry>> {
    const partitions = new Map<string, Record<string, IndexEntry>>();
    const dropped: string[] = [];

    for (const [rel, entry] of Object.entries(entries)) {
      const key = OciCacheSyncService.partitionKeyFromPath(rel);
      if (!key) {
        dropped.push(rel);
        continue;
      }

      let bucket = partitions.get(key);
      if (!bucket) {
        bucket = {};
        partitions.set(key, bucket);
      }
      bucket[rel] = entry;
    }

    if (dropped.length > 0) {
      console.warn(
        `[oci-sync] ${dropped.length} index entry/entries could not be partitioned and were skipped: ${
          dropped.slice(0, 5).join(", ")
        }${dropped.length > 5 ? ` (and ${dropped.length - 5} more)` : ""}`,
      );
    }

    return partitions;
  }

  /** Derives partition keys for all per-model subdirectories from a SyncModelRef. */
  private static partitionKeysFromModel(
    modelType: string,
    modelId: string,
  ): string[] {
    const slug = modelType.replace(/\//g, "--");
    return [
      `data--${slug}--${modelId}`,
      `outputs--${slug}--${modelId}`,
      `definitions-evaluated--${slug}--${modelId}`,
    ];
  }

  /**
   * Writes partitioned index files to OCI alongside the monolithic index.
   * Used by the legacy pushChanged path. Non-fatal -- errors are swallowed
   * because the monolith is still the source of truth in this code path.
   */
  private async writePartitionedIndex(
    index: DatastoreIndex,
    signal?: AbortSignal,
    dirtyKeys?: Set<string>,
  ): Promise<void> {
    const partitions = OciCacheSyncService.groupEntriesByPartition(
      index.entries,
    );
    if (partitions.size === 0) return;

    const partitionKeys: string[] = [];
    const writes: Promise<void>[] = [];

    for (const [key, entries] of partitions) {
      partitionKeys.push(key);
      if (dirtyKeys && !dirtyKeys.has(key)) continue;
      const partition: PartitionIndex = { version: 1, entries };
      const data = new TextEncoder().encode(JSON.stringify(partition));
      writes.push(
        retryWithBackoff(
          () => this.oci.putObject(this.shardKey(key), data, signal),
          { signal },
        ).then(() => {}).catch(() => {
          // Non-fatal: partition files are an optimization in this path.
        }),
      );
    }

    // Preserve v2 meta if it already exists (migration already happened).
    // Only write v1 meta when no v2 is present — avoids demoting a
    // migrated bucket back to v1 on a legacy pushChanged call.
    writes.push(
      (async () => {
        try {
          const existing = await this.readPartitionMeta(signal);
          if (existing && existing.version === 2) return;
          const meta: PartitionMetaV1 = {
            version: 1,
            partitions: partitionKeys,
          };
          const metaData = new TextEncoder().encode(
            JSON.stringify(meta),
          );
          await retryWithBackoff(
            () => this.oci.putObject(this.metaKey(), metaData, signal),
            { signal },
          );
        } catch {
          // Non-fatal: _meta.json is advisory in this path.
        }
      })(),
    );

    await Promise.allSettled(writes);
  }

  /**
   * Reads partition files for specific models across all per-model
   * subdirectories (data/, outputs/, definitions-evaluated/). Returns
   * merged entries or null if any partition is missing (triggers
   * monolithic fallback). Missing shards for outputs/ and
   * definitions-evaluated/ are tolerated -- only the data/ shard is
   * required for fallback decisions.
   */
  private async pullPartitionedIndex(
    models: ReadonlyArray<{ modelType: string; modelId: string }>,
    signal?: AbortSignal,
  ): Promise<Record<string, IndexEntry> | null> {
    const merged: Record<string, IndexEntry> = {};
    const absent: string[] = [];

    for (const model of models) {
      const keys = OciCacheSyncService.partitionKeysFromModel(
        model.modelType,
        model.modelId,
      );
      for (const key of keys) {
        const entries = await this.readShard(key, signal);
        if (entries === null && key.startsWith("data--")) {
          return null;
        }
        if (entries === null) absent.push(key);
        if (entries) {
          for (const [rel, entry] of Object.entries(entries)) {
            merged[rel] = entry;
          }
        }
      }
    }

    // A model's latest markers can live outside its own shard: the marker of
    // a two-segment type is in the type's shard, with every other model's
    // (swamp-club#4102). Only this model's rows are kept, and a shard that is
    // listed but absent is no reason to read the whole index.
    const meta = await this.readPartitionMeta(signal);
    if (meta?.version === 2) {
      const listed = new Set(meta.partitions);
      const missing = absent.filter((key) => listed.has(key));
      for (const model of models) {
        const own = new Set(
          OciCacheSyncService.partitionKeysFromModel(
            model.modelType,
            model.modelId,
          ),
        );
        const dir = `data/${model.modelType}/${model.modelId}`;
        const keys = OciCacheSyncService.partitionsForPaths(
          meta.partitions,
          [dir],
          undefined,
        );
        for (const key of keys) {
          if (own.has(key) || !listed.has(key)) continue;
          const entries = await this.readShard(key, signal, false);
          if (entries === null) missing.push(key);
          for (const [rel, entry] of Object.entries(entries ?? {})) {
            if (rel.startsWith(`${dir}/`)) merged[rel] = entry;
          }
        }
      }
      this.warnMissingShards(missing, meta.commitSeq);
    }

    return merged;
  }

  /**
   * A scoped pull reads past a lost shard as empty, so a damaged bucket stays
   * usable; each lost shard is named once per service.
   */
  private warnMissingShards(missing: readonly string[], commitSeq: number) {
    const fresh = missing.filter((key) => !this.warnedMissingShards.has(key));
    if (fresh.length === 0) return;
    for (const key of fresh) this.warnedMissingShards.add(key);
    console.warn(
      `${
        this.missingShardsError(fresh, commitSeq).message
      } This scoped pull reads them as empty.`,
    );
  }

  capabilities(): SyncCapabilities {
    return {
      scopedSync: true,
      lazyHydration: true,
      namespacedSync: true,
      twoPhaseSync: true,
      controlPlane: true,
      configRefresh: true,
    };
  }

  controlPlaneStore(): ControlPlaneStore {
    const ensureBound = () => {
      if (!this.namespaceBound) this.bindNamespace(undefined);
    };
    return {
      put: async (key: string, data: Uint8Array): Promise<void> => {
        ensureBound();
        await this.ensurePreflight();
        await retryWithBackoff(
          () => this.oci.putObject(this.controlKey(key), data),
        );
      },
      get: async (key: string): Promise<Uint8Array | null> => {
        ensureBound();
        await this.ensurePreflight();
        try {
          const { data } = await retryWithBackoff(
            () => this.oci.getObject(this.controlKey(key)),
          );
          return data;
        } catch (error) {
          if (error instanceof NotFoundError) {
            return null;
          }
          throw error;
        }
      },
      delete: async (key: string): Promise<void> => {
        ensureBound();
        await this.ensurePreflight();
        await retryWithBackoff(
          () => this.oci.deleteObject(this.controlKey(key)),
        );
      },
      list: async (prefix: string): Promise<string[]> => {
        ensureBound();
        await this.ensurePreflight();
        const cpPrefix = this.controlPrefixPath();
        const entries = await retryWithBackoff(
          () => this.oci.listAllObjects(cpPrefix + prefix),
        );
        return entries.map((e) => e.key.slice(cpPrefix.length));
      },
      putIfAbsent: async (
        key: string,
        data: Uint8Array,
      ): Promise<boolean> => {
        ensureBound();
        await this.ensurePreflight();
        const result = await retryWithBackoff(
          () => this.oci.putObjectConditional(this.controlKey(key), data),
        );
        return result !== null;
      },
    };
  }

  async hydrateFile(
    relPath: string,
    options?: DatastoreSyncOptions,
  ): Promise<boolean> {
    return await getTracer().startActiveSpan(
      "oci-datastore hydrateFile",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_FILE, relPath);
          await this.formatGate.ensure(options?.signal);
          // Core passes a cache-relative path, which starts with the
          // namespace; pullFile expects a namespace-relative one and adds
          // the namespace itself (swamp-club#2404).
          const nsPrefix = this.namespace ? `${this.namespace}/` : "";
          const nsRelPath = nsPrefix && relPath.startsWith(nsPrefix)
            ? relPath.substring(nsPrefix.length)
            : relPath;

          await this.pullFile(nsRelPath, options?.signal);
          return true;
        } catch (error) {
          if (error instanceof NotFoundError) {
            return false;
          }
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: error instanceof Error ? error.message : String(error),
          });
          span.recordException(
            error instanceof Error ? error : new Error(String(error)),
          );
          throw error;
        } finally {
          span.end();
        }
      },
    );
  }

  /** A read for `ns` on a service bound to another namespace refuses. */
  private assertReadNamespace(ns: string | undefined): void {
    if (this.namespaceBound && this.namespace !== ns) {
      throw new Error(
        `[oci-sync] This service is bound to namespace ${
          JSON.stringify(this.namespace ?? "")
        } and cannot read namespace ${JSON.stringify(ns ?? "")}.`,
      );
    }
  }

  async readRemoteIndex(
    options?: RemoteIndexOptions,
  ): Promise<RemoteIndexSnapshot> {
    const ns = options?.namespace;
    const signal = options?.signal;
    this.assertReadNamespace(ns);
    // The gate fails open on a read error; a migration must not.
    assertSyncableDatastoreFormat(
      await this.readFormatMarker(signal ?? new AbortController().signal),
      options?.migrationNonce,
    );
    for (let attempt = 1;; attempt++) {
      const last = attempt >= REMOTE_INDEX_ATTEMPTS;
      let read: RemoteIndexRead;
      try {
        read = await this.readIndexOnce(ns, signal);
      } catch (err) {
        if (!(err instanceof IndexShardMissingError) || last) throw err;
        const { etag: etag } = await this.readPartitionMetaVersioned(
          signal,
          ns,
        );
        // Missing while the meta still lists it is real; a moved meta retries.
        if ((etag ?? undefined) === err.metaVersion) throw err;
        continue;
      }
      const unversioned = [...read.versions].find(([, v]) => v === "");
      if (unversioned) throw new VersionsUnavailableError(unversioned[0]);
      const nsPrefix = ns ? `${ns}/` : "";
      const listing = await retryWithBackoff(
        () => this.oci.listAllObjects(nsPrefix || undefined, signal),
        { signal },
      );
      const listed = new Map(listing.map((o) => [o.key, o]));
      const moved = [...read.versions].some(([key, version]) =>
        listed.get(key)?.etag !== version
      );
      if (moved) {
        if (last) throw new IndexMovedDuringReadError(attempt);
        continue;
      }
      const indexPrefix = `${nsPrefix}_index/`;
      if (read.kind === "monolith" && !read.dualWrite) {
        // Shards with no meta: the monolith beside them is older than they are.
        if (listing.some((o) => o.key.startsWith(indexPrefix))) {
          throw new IndexAbsentError(
            `${indexPrefix} holds index shards but there is no ${indexPrefix}_meta.json to list them.`,
          );
        }
      }
      if (read.kind === "none") {
        if (listing.some((o) => o.key.startsWith(indexPrefix))) {
          throw new IndexAbsentError(
            `${indexPrefix} holds index shards but there is no ${indexPrefix}_meta.json to list them.`,
          );
        }
        const data = listing.find((o) =>
          !isInternalCacheFile(o.key.slice(nsPrefix.length))
        );
        if (data) {
          throw new IndexAbsentError(
            `The remote holds ${data.key} but no index.`,
          );
        }
      }
      return await this.joinRemoteIndex(read, listed, ns, signal);
    }
  }

  /** One read of the index for `ns`, each object it read with its version. */
  private async readIndexOnce(
    ns: string | undefined,
    signal: AbortSignal | undefined,
  ): Promise<RemoteIndexRead> {
    const meta = await this.readPartitionMetaVersioned(signal, ns);
    if (meta.invalid) {
      throw new Error(
        `[oci-sync] ${
          this.metaKey(ns)
        } is present but is not a recognized partition meta. Repair it, then retry.`,
      );
    }
    if (meta.meta?.version === 2) {
      const v2 = meta.meta;
      const metaVersion = meta.etag ?? "";
      let shards;
      try {
        shards = await this.readListedShards(v2, undefined, signal, ns);
      } catch (err) {
        if (err instanceof IndexShardMissingError) {
          err.metaVersion = metaVersion;
        }
        throw err;
      }
      const entries: Record<string, IndexEntry> = {};
      const versions = new Map<string, string>([[
        this.metaKey(ns),
        metaVersion,
      ]]);
      for (const [partition, shard] of shards) {
        Object.assign(entries, shard.entries);
        versions.set(
          this.shardKey(partition, ns),
          shard.version ?? "",
        );
      }
      return {
        kind: "sharded",
        entries,
        versions,
        fingerprint: `seq:${v2.commitSeq}`,
      };
    }
    // No meta, or the dual-write v1 meta: the monolith is the index.
    let data: Uint8Array;
    let etag: string | undefined;
    try {
      ({ data, etag: etag } = await retryWithBackoff(
        () => this.oci.getObject(this.indexKey(ns), signal),
        { signal },
      ));
    } catch (err) {
      if (err instanceof NotFoundError) {
        if (meta.meta) {
          throw new IndexAbsentError(
            `${this.metaKey(ns)} is a v1 meta but ${
              this.indexKey(ns)
            } is missing.`,
          );
        }
        return {
          kind: "none",
          entries: {},
          versions: new Map(),
          fingerprint: "empty",
        };
      }
      throw err;
    }
    const parsed = JSON.parse(new TextDecoder().decode(data)) as DatastoreIndex;
    if (parsed?.version !== 1 || !parsed.entries) {
      throw new Error(
        `[oci-sync] ${
          this.indexKey(ns)
        } is present but is not a recognized index. Repair it, then retry.`,
      );
    }
    const version = etag ?? "";
    return {
      kind: "monolith",
      dualWrite: meta.meta !== null,
      entries: parsed.entries,
      // A v1 meta is read too, so an upgrade to v2 during the read retries.
      versions: new Map([
        [this.indexKey(ns), version],
        ...(meta.meta
          ? [[this.metaKey(ns), meta.etag ?? ""] as [string, string]]
          : []),
      ]),
      fingerprint: `etag:${version}`,
    };
  }

  /**
   * Joins each entry to its object: the namespaced key, then the root key
   * exactly as pullFile falls back to it, refusing a root object inside
   * another namespace's directory.
   */
  private async joinRemoteIndex(
    read: RemoteIndexRead,
    listed: ReadonlyMap<string, OciListedObject>,
    ns: string | undefined,
    signal: AbortSignal | undefined,
  ): Promise<RemoteIndexSnapshot> {
    const nsPrefix = ns ? `${ns}/` : "";
    const objectState = (
      o: OciListedObject,
    ): RemoteObjectState => {
      const md5 = ociMd5Candidate(o.md5Hash);
      return {
        size: o.size ?? 0,
        version: o.etag ?? "",
        ...(md5 ? { md5 } : {}),
      };
    };
    const joined: RemoteIndexEntry[] = [];
    const unmatched: string[] = [];
    for (const [rel, entry] of Object.entries(read.entries)) {
      const key = `${nsPrefix}${rel}`;
      const object = listed.get(key);
      const base = {
        relPath: rel,
        size: entry.size,
        ...(entry.sha256 ? { sha256: entry.sha256 } : {}),
      };
      if (object) {
        joined.push({ ...base, objectKey: key, object: objectState(object) });
      } else if (ns) unmatched.push(rel);
      else joined.push({ ...base, objectKey: key });
    }
    if (unmatched.length > 0) {
      const root = new Map<string, OciListedObject>();
      if (unmatched.length <= ROOT_HEAD_LIMIT) {
        for (let i = 0; i < unmatched.length; i += 10) {
          throwIfAborted(signal);
          const batch = unmatched.slice(i, i + 10);
          const heads = await Promise.all(
            batch.map((rel) =>
              retryWithBackoff(() => this.oci.getMetadata(rel, signal), {
                signal,
              })
            ),
          );
          heads.forEach((head, j) => {
            if (head.exists) root.set(batch[j], head);
          });
        }
      } else {
        for (const prefix of this.entryListPrefixes(unmatched, "")) {
          const objects = await retryWithBackoff(
            () => this.oci.listAllObjects(prefix, signal),
            { signal },
          );
          for (const o of objects) root.set(o.key, o);
        }
      }
      const foreign = await this.foreignNamespaceDirs(unmatched, ns, signal);
      const rejected: RejectedRootCandidate[] = [];
      for (const rel of unmatched) {
        const entry = read.entries[rel];
        const base = {
          relPath: rel,
          size: entry.size,
          ...(entry.sha256 ? { sha256: entry.sha256 } : {}),
        };
        const object = root.get(rel);
        if (!object) {
          joined.push({ ...base, objectKey: `${nsPrefix}${rel}` });
          continue;
        }
        const dir = rel.slice(0, Math.max(rel.indexOf("/"), 0));
        if (foreign.has(dir)) {
          rejected.push({ relPath: rel, rootKey: rel, namespaceDir: dir });
          continue;
        }
        joined.push({ ...base, objectKey: rel, object: objectState(object) });
      }
      if (rejected.length > 0) throw new RootCandidateRejectedError(rejected);
    }
    const unindexed = unindexedObjects(
      [...listed].map(([key, o]) => ({ key, size: o.size ?? 0 })),
      joined,
      nsPrefix,
      ns,
    );
    return {
      fingerprint: read.fingerprint,
      indexVersions: Object.fromEntries(read.versions),
      entries: (async function* () {
        yield* joined;
      })(),
      unindexed: (async function* () {
        yield* unindexed;
      })(),
    };
  }

  /**
   * The first segments of `rels` that are another namespace's directory at
   * the root. Built as the contamination repair builds its foreign set: this
   * namespace and the layout subdirectories are never foreign.
   */
  private async foreignNamespaceDirs(
    rels: readonly string[],
    ns: string | undefined,
    signal: AbortSignal | undefined,
  ): Promise<Set<string>> {
    const segments = new Set<string>();
    for (const rel of rels) {
      const slash = rel.indexOf("/");
      if (slash <= 0) continue;
      const seg = rel.slice(0, slash);
      if (seg !== ns && !LAYOUT_SUBDIRS.has(seg)) segments.add(seg);
    }
    const foreign = new Set<string>();
    for (const seg of segments) {
      const head = await retryWithBackoff(
        () => this.oci.getMetadata(`${seg}/.namespace.json`, signal),
        { signal },
      );
      if (head.exists) foreign.add(seg);
    }
    return foreign;
  }

  async localSyncState(options?: RemoteIndexOptions): Promise<LocalSyncState> {
    const ns = options?.namespace;
    this.assertReadNamespace(ns);
    const nsPrefix = ns ? `${ns}/` : "";
    let sidecar: Partial<DatastoreSyncStateV2> | null = null;
    try {
      const parsed = JSON.parse(await Deno.readTextFile(this.syncStatePath));
      if (parsed?.version === 2) sidecar = parsed;
    } catch { /* a missing or unreadable sidecar counts as dirty */ }
    let own = new Map<string, OwnMtimeRecord>();
    try {
      own = parseOwnMtimes(
        JSON.parse(await Deno.readTextFile(this.ownMtimesPath)),
      );
    } catch { /* no records: every file is fetched */ }
    const peerDeleted = [...await this.readPeerDeleted()].sort();
    // An unbound cache shows it holds this namespace by its directory.
    const owned = this.namespaceBound || !ns ||
      (await statOrNull(join(this.cachePath, ns)))?.isDirectory === true;
    const marks = Array.isArray(sidecar?.dirtyPaths)
      ? sidecar.dirtyPaths.filter((p): p is string => typeof p === "string")
      : [];
    const dirtyPaths: string[] = [];
    let overflowed = sidecar?.dirtyPathsOverflowed === true;
    for (const mark of marks) {
      if (!ns) dirtyPaths.push(mark);
      else if (mark.startsWith(nsPrefix)) {
        dirtyPaths.push(mark.slice(nsPrefix.length));
      } else if (mark === "" || nsPrefix.startsWith(`${mark}/`)) {
        overflowed = true;
      }
    }
    const fingerprint = !sidecar || !owned
      ? undefined
      : typeof sidecar.commitSeq === "number"
      ? `seq:${sidecar.commitSeq}`
      : sidecar.remoteIndexEtag
      ? `etag:${sidecar.remoteIndexEtag}`
      : undefined;
    return {
      dirty: !sidecar || !owned || sidecar.localDirty === true ||
        sidecar.bulkInvalidated === true || overflowed ||
        dirtyPaths.length > 0,
      dirtyPaths,
      dirtyPathsOverflowed: overflowed,
      lazy: sidecar?.lazyPullActive === true,
      peerDeleted,
      ...(typeof sidecar?.dataKeyMigrated === "boolean"
        ? { dataKeyMigrated: sidecar.dataKeyMigrated }
        : {}),
      // One flag per cache, for the namespace it holds; unknown otherwise.
      ...(ns !== undefined && owned &&
          typeof sidecar?.controlPlaneKeysMigrated === "boolean"
        ? { controlPlaneKeysMigrated: sidecar.controlPlaneKeysMigrated }
        : {}),
      ...(fingerprint ? { fingerprint } : {}),
      fileRecord: (relPath) => {
        const rec = own.get(relPath);
        if (!rec) return undefined;
        return {
          mtime: rec.mtime,
          size: rec.size,
          ...(rec.readVersion ? { readVersion: rec.readVersion } : {}),
          // The record holds the index's sha256; the bytes were never hashed.
          sha256Verified: false,
        };
      },
    };
  }

  isInternalPath(relPath: string): boolean {
    return isInternalCacheFile(relPath);
  }

  async readControlPlane(
    options?: ControlPlaneSnapshotOptions,
  ): Promise<ControlPlaneSnapshot> {
    const ns = options?.namespace || undefined;
    const signal = options?.signal;
    const skip = options?.skipPrefixes ?? [];
    assertSyncableDatastoreFormat(
      await this.readFormatMarker(signal ?? new AbortController().signal),
      options?.migrationNonce,
    );
    const kept = (key: string) =>
      !skip.some((prefix) => key.startsWith(prefix));
    // Built here, not through controlPrefixPath: its default would turn a solo
    // read on a bound service into a read of the bound namespace.
    const ownPrefix = ns === undefined ? "_control/" : `${ns}/_control/`;
    const ownListing = await retryWithBackoff(
      () => this.oci.listAllObjects(ownPrefix, signal),
      { signal },
    );
    const own = await this.readControlObjects(
      ownListing.map((o) => o.key)
        .filter((key) => kept(key.slice(ownPrefix.length))),
      ownPrefix,
      signal,
    );
    let rootCandidates: ControlPlaneCandidate[] = [];
    // The root-to-namespace move's own guard: a namespaced monolith.
    if (ns !== undefined) {
      const monolith = await retryWithBackoff(
        () => this.oci.getMetadata(this.indexKey(ns), signal),
        { signal },
      );
      if (monolith.exists) {
        const rootPrefix = "_control/";
        const listing = await retryWithBackoff(
          () => this.oci.listAllObjects(rootPrefix, signal),
          { signal },
        );
        rootCandidates = await this.readControlObjects(
          listing.map((o) => o.key).filter((key) =>
            !isDatastoreWideControlKey(key) &&
            kept(key.slice(rootPrefix.length))
          ),
          rootPrefix,
          signal,
        );
      }
    }
    return {
      own: (async function* () {
        yield* own;
      })(),
      rootCandidates,
    };
  }

  /**
   * Each key's bytes with the version from the GET that returned them; a key
   * gone by then is left out, since the plane changed under the read.
   */
  private async readControlObjects(
    keys: readonly string[],
    prefix: string,
    signal: AbortSignal | undefined,
  ): Promise<ControlPlaneEntry[]> {
    const read: ControlPlaneEntry[] = [];
    const sorted = [...keys].sort();
    for (let i = 0; i < sorted.length; i += 10) {
      throwIfAborted(signal);
      const batch = sorted.slice(i, i + 10);
      const results = await Promise.all(batch.map(async (objectKey) => {
        try {
          const { data, etag } = await retryWithBackoff(
            () => this.oci.getObject(objectKey, signal),
            { signal },
          );
          return { objectKey, data, etag };
        } catch (err) {
          if (err instanceof NotFoundError) {
            return undefined;
          }
          throw err;
        }
      }));
      for (const result of results) {
        if (result === undefined) continue;
        const version = result.etag;
        if (!version) throw new VersionsUnavailableError(result.objectKey);
        read.push({
          key: result.objectKey.slice(prefix.length),
          objectKey: result.objectKey,
          version,
          bytes: result.data,
        });
      }
    }
    return read;
  }

  /**
   * Reads one object by its cache-relative path and writes nothing locally:
   * no cache file, index, sidecar, dirty state or namespace binding changes.
   *
   * The object key is `relPath` as given, since a cache-relative path
   * already starts with the namespace. `options.namespace` only guards the
   * path. The pre-namespace root key that `pullFile` falls back to is not
   * read: nothing here shows that this namespace owns the object at it.
   * Transient failures are retried as `pullFile` retries them.
   */
  async fetchContent(
    relPath: string,
    options?: DatastoreSyncOptions,
  ): Promise<Uint8Array | null> {
    return await getTracer().startActiveSpan(
      "oci-datastore fetchContent",
      async (span) => {
        try {
          const namespace = options?.namespace || undefined;
          const signal = options?.signal;
          span.setAttribute(Attr.DATASTORE_FILE, relPath);
          if (namespace) {
            span.setAttribute(Attr.DATASTORE_NAMESPACE, namespace);
          }

          if (
            relPath === "" || /^([\\/]|[A-Za-z]:[\\/])/.test(relPath) ||
            relPath.split(/[\\/]/).some((seg) => seg === "..")
          ) {
            throw new Error(`Path traversal rejected: ${relPath}`);
          }
          if (namespace) {
            const nsPrefix = `${namespace}/`;
            const rest = relPath.startsWith(nsPrefix)
              ? relPath.substring(nsPrefix.length)
              : "";
            if (rest === "" || rest.startsWith("/")) {
              throw new Error(
                `fetchContent: ${JSON.stringify(relPath)} is not a file in ` +
                  `namespace ${JSON.stringify(namespace)}`,
              );
            }
          }

          if (options?.migrationNonce !== undefined) {
            await this.ensureMigrationRead(options.migrationNonce, signal);
          } else {
            await this.formatGate.ensure(signal);
          }
          try {
            const { data } = await retryWithBackoff(
              () => this.oci.getObject(relPath, signal),
              { signal },
            );
            return data;
          } catch (error) {
            if (!(error instanceof NotFoundError)) throw error;
          }

          // OCI answers 404 for a missing bucket too, and so does anything
          // answering in its place, so a 404 alone does not show the file
          // is gone. A listing answers 200 only for a bucket that exists,
          // and needs no permission a sync does not already use. Any other
          // failure of the check is rethrown as it is, so a caller still
          // sees an abort, a timeout or the HTTP status.
          try {
            await retryWithBackoff(
              () => this.oci.listObjects(relPath, undefined, signal),
              { signal },
            );
          } catch (cause) {
            if (!(cause instanceof NotFoundError)) throw cause;
            throw new Error(
              `OCI answered 404 for ${JSON.stringify(relPath)}, but the ` +
                `bucket could not be confirmed, so the file is not known ` +
                `to be missing: ${cause.message}`,
              { cause },
            );
          }
          return null;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  async exportCatalog(
    namespace: string,
    rows: CatalogExportRow[],
    signal?: AbortSignal,
  ): Promise<void> {
    return await getTracer().startActiveSpan(
      "oci-datastore exportCatalog",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, namespace);
          span.setAttribute(Attr.DATASTORE_ROWS, rows.length);
          await this.formatGate.ensure(signal);

          const key = `${namespace}/.catalog-export.json`;
          const data = new TextEncoder().encode(JSON.stringify(rows));
          const hashBuffer = await crypto.subtle.digest("SHA-256", data);
          const hash = Array.from(new Uint8Array(hashBuffer))
            .map((b) => b.toString(16).padStart(2, "0"))
            .join("");
          await this.loadSyncState();
          if (this.lastCatalogHash === hash) return;
          await retryWithBackoff(
            () => this.oci.putObject(key, data, signal),
            { signal },
          );
          this.lastCatalogHash = hash;
          await this.writeSyncState(this.buildV2State());
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  async pullForeignCatalogs(
    namespaces: string[],
    signal?: AbortSignal,
  ): Promise<CatalogExportEntry[]> {
    return await getTracer().startActiveSpan(
      "oci-datastore pullForeignCatalogs",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACES, namespaces.length);
          await this.formatGate.ensure(signal);

          const results: CatalogExportEntry[] = [];
          for (const ns of namespaces) {
            const key = `${ns}/.catalog-export.json`;
            try {
              const { data } = await this.oci.getObject(key, signal);
              const text = new TextDecoder().decode(data);
              const rows = JSON.parse(text) as CatalogExportRow[];
              if (!Array.isArray(rows)) continue;
              results.push({ namespace: ns, rows });
            } catch {
              // Missing or malformed — skip silently
            }
          }
          return results;
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  /**
   * Runs the push's root-to-namespace and control-plane migration gates before
   * a repair uploads, so it writes the keys a push would. Both can change the
   * remote, so a dry run never comes here. The sidecar's flags stay unset: they
   * also send the next push down the slow path, and that walk is what sends a
   * local edit a repair only reports. The next push runs the gates again and
   * finds nothing left to move.
   */
  private async runRepairMigrationGates(
    isV2: boolean,
    signal?: AbortSignal,
  ): Promise<void> {
    if (!this.namespace) return;
    const state = await this.loadSyncState() as DatastoreSyncStateV2 | null;
    if (!isV2 && !state?.dataKeyMigrated) {
      await this.migrateRootDataToNamespace(signal);
    }
    if (!state?.controlPlaneKeysMigrated) {
      await this.migrateRootControlPlaneToNamespace(signal);
    }
  }

  /** A streamed sha256 of the remote object, or null when it is gone. */
  private async remoteSha256(
    rel: string,
    signal?: AbortSignal,
  ): Promise<string | null> {
    try {
      const { body } = await retryWithBackoff(
        () => this.oci.getObjectStream(this.dataKey(rel), signal),
        { signal },
      );
      const hasher = createHash("sha256");
      for await (const chunk of body) hasher.update(chunk);
      return hasher.digest("hex");
    } catch (err) {
      if (err instanceof NotFoundError) return null;
      throw err;
    }
  }

  /**
   * Whether the object at `rel` holds `sha256`, read from the metadata a
   * repair recorded, else from a streamed hash. Null when no object exists.
   */
  private async remoteHolds(
    rel: string,
    sha256: string,
    signal?: AbortSignal,
  ): Promise<boolean | null> {
    const head = await retryWithBackoff(
      () => this.oci.getMetadata(this.dataKey(rel), signal),
      { signal },
    );
    if (!head.exists) return null;
    const recorded = head.metadata?.[SHA256_METADATA_KEY];
    if (recorded && /^[0-9a-f]{64}$/.test(recorded)) return recorded === sha256;
    const streamed = await this.remoteSha256(rel, signal);
    return streamed === null ? null : streamed === sha256;
  }

  /**
   * Uploads one unpushed file with a create-only write that records its
   * sha256, or settles a key something else already holds: its own bytes are
   * an earlier upload of ours and are indexed; other bytes are left alone.
   * Never goes through `pushFile`, which marks the cache dirty. A refusal that
   * left no object is retried up to a fixed limit, then rejects. Returns null
   * when the file vanished before it could be read.
   */
  private async createOrSettle(
    rel: string,
    localPath: string,
    listed: boolean,
    signal?: AbortSignal,
  ): Promise<{ entry: IndexEntry } | "alreadyPresent" | null> {
    if (!isWithinDir(this.cachePath, normalize(localPath))) {
      throw new Error(`Path traversal detected: ${localPath}`);
    }
    let preReadStat: Deno.FileInfo;
    let data: Uint8Array<ArrayBuffer>;
    try {
      // Stat before the read, as in pushFile.
      preReadStat = await Deno.lstat(localPath);
      if (!preReadStat.isFile) return null;
      data = await Deno.readFile(localPath);
    } catch (err) {
      if (err instanceof Deno.errors.NotFound) return null;
      throw err;
    }
    const hashBuffer = await crypto.subtle.digest("SHA-256", data);
    const sha256 = Array.from(new Uint8Array(hashBuffer))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");
    const metadata = { [SHA256_METADATA_KEY]: sha256 };
    const key = this.dataKey(rel);

    let tryCreate = !listed;
    for (let attempt = 1;; attempt++) {
      throwIfAborted(signal);
      if (tryCreate) {
        const created = await retryWithBackoff(
          () => this.oci.putObjectConditional(key, data, signal, { metadata }),
          { signal },
        );
        if (created !== null) break;
      }
      tryCreate = true;
      const holds = await this.remoteHolds(rel, sha256, signal);
      if (holds === true) break;
      if (holds === false) return "alreadyPresent";
      if (attempt >= OciCacheSyncService.REPAIR_CREATE_ATTEMPTS) {
        throw new Error(
          `[oci-sync] A create of ${key} was refused ${attempt} time(s) and left no object; retry the repair.`,
        );
      }
      await abortableSleep(casBackoffMs(attempt), signal);
    }
    await this.recordOwnMtime(rel, preReadStat, sha256);
    return {
      entry: {
        key: rel,
        size: data.length,
        lastModified: new Date().toISOString(),
        localMtime: preReadStat.mtime?.toISOString(),
        sha256,
      },
    };
  }

  async repairUnpushedFiles(
    options?: RepairUnpushedFilesOptions,
  ): Promise<UnpushedFilesSummary> {
    const dryRun = options?.dryRun ?? false;
    const exact = options?.exact ?? false;
    return await getTracer().startActiveSpan(
      "oci-datastore repairUnpushed",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_DRY_RUN, dryRun);
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");
          const signal = options?.signal;
          this.bindNamespace(options?.namespace);
          throwIfAborted(signal);
          await this.ensureSyncable(signal);

          // A repair commits to shards, so a monolith would be split from
          // them. A monolith need not have a _meta.json beside it.
          const meta = await this.readPartitionMeta(signal);
          const monolithAtRemote = meta === null &&
            (await retryWithBackoff(
              () => this.oci.getMetadata(this.indexKey(), signal),
              { signal },
            )).exists;
          if (monolithAtRemote || (meta !== null && meta.version !== 2)) {
            throw new RepairUnpushedRefusedError(
              "The remote index is a v1 monolith, which repairUnpushedFiles " +
                "cannot commit to. Run `swamp datastore sync --pull`, then " +
                "`swamp datastore migrate-index`, and repair again.",
            );
          }
          const lastSynced = await this.readLastSyncedEntries();
          if (!lastSynced) {
            throw new RepairUnpushedRefusedError(
              "This cache has no last-synced index, so unpushed files cannot " +
                "be told apart from files a peer deleted. Run " +
                "`swamp datastore sync --pull` first.",
            );
          }

          const assembled = await this.assembleIndexFromShards(signal);
          const live: Record<string, IndexEntry> = assembled?.entries ?? {};
          const baseCommitSeq = assembled?.commitSeq ?? 0;
          const nsPrefix = this.namespace ? `${this.namespace}/` : "";
          const listing = await retryWithBackoff(
            () => this.oci.listAllObjects(nsPrefix || undefined, signal),
            { signal },
          );
          const objects = new Map<string, number>();
          const remoteNamespaces = new Set<string>();
          for (const entry of listing) {
            if (!this.namespace && entry.key.endsWith("/.namespace.json")) {
              remoteNamespaces.add(entry.key.split("/")[0]);
            }
            objects.set(entry.key.substring(nsPrefix.length), entry.size);
          }
          const foreignDirs = this.namespace
            ? await detectNamespaceDirs(this.cachePath, this.namespace)
            : remoteNamespaces;
          // No _meta.json on a remote that holds shards or data: its index is
          // not readable, so everything would look absent, and a first commit
          // would create a _meta.json that unlists the other shards. Peers would
          // then read those files as deleted.
          if (
            meta === null && listing.some((entry) => {
              const rel = entry.key.substring(nsPrefix.length);
              return rel.startsWith("_index/") ||
                (!isInternalCacheFile(rel) &&
                  !isInsideNamespaceDir(rel, remoteNamespaces));
            })
          ) {
            throw new RepairUnpushedRefusedError(
              "The remote holds data but has no _meta.json, so its index " +
                "cannot be read. Run `swamp datastore migrate-index`, then " +
                "`swamp datastore sync --pull`, and repair again.",
            );
          }
          let recorded: Set<string>;
          try {
            recorded = await this.readPeerDeleted();
          } catch (err) {
            throw new RepairUnpushedRefusedError(
              `Could not read ${PEER_DELETED_FILE}: ${err}. Copies it lists ` +
                "would be uploaded, undoing peers' deletes. Repair the file. " +
                "Removing it makes those copies read as unpushed.",
            );
          }

          const unpushed: Array<
            { rel: string; path: string; listed: boolean }
          > = [];
          const alreadyPresent: string[] = [];
          const modified: string[] = [];
          const unknown: string[] = [];
          const peerDeleted: string[] = [];

          // Compared with last-synced, never the live remote: a stale copy is
          // not a local change.
          const classifySynced = async (
            rel: string,
            path: string,
            stat: Deno.FileInfo,
            synced: IndexEntry,
          ) => {
            if (stat.size !== synced.size) {
              modified.push(rel);
              return;
            }
            const own = await this.ownRecordFor(rel, stat, false);
            if (own?.sha256 && synced.sha256) {
              if (own.sha256 !== synced.sha256) modified.push(rel);
              return;
            }
            const mtime = stat.mtime?.toISOString();
            if (own || (mtime && mtime === synced.localMtime)) return;
            // A local hash needs no remote request, so this does not wait for
            // `exact`.
            if (synced.sha256) {
              if (await streamingSha256(path) !== synced.sha256) {
                modified.push(rel);
              }
              return;
            }
            const remote = live[rel];
            if (exact && remote && sameRemoteEntry(remote, synced)) {
              const remoteHash = await this.remoteSha256(rel, signal);
              if (remoteHash !== null) {
                if (await streamingSha256(path) !== remoteHash) {
                  modified.push(rel);
                }
                return;
              }
            }
            unknown.push(rel);
          };

          // A key the remote indexes that this cache never synced.
          const classifyLive = async (
            rel: string,
            path: string,
            stat: Deno.FileInfo,
            remote: IndexEntry,
          ) => {
            if (remote.size !== stat.size) {
              alreadyPresent.push(rel);
            } else if (remote.sha256) {
              if (await streamingSha256(path) !== remote.sha256) {
                alreadyPresent.push(rel);
              }
            } else if (exact) {
              const remoteHash = await this.remoteSha256(rel, signal);
              if (remoteHash === null) {
                unknown.push(rel);
              } else if (await streamingSha256(path) !== remoteHash) {
                alreadyPresent.push(rel);
              }
            } else {
              unknown.push(rel);
            }
          };

          // The push walk's filter, except that strays are never removed: a
          // repair deletes nothing.
          for await (
            const entry of this.walkCacheFiles(this.cachePath, () => {})
          ) {
            const localRel = toKeyPath(relative(this.cachePath, entry.path));
            if (isInternalCacheFile(localRel)) continue;
            if (nsPrefix && !localRel.startsWith(nsPrefix)) continue;
            if (isInsideNamespaceDir(localRel, foreignDirs)) continue;
            const rel = localRel.substring(nsPrefix.length);
            // Again without the namespace: `<ns>/_control/x` is a control-plane
            // key, and `<ns>/.datastore-index.json` would be a monolith.
            if (isInternalCacheFile(rel)) continue;
            if (isStrayNamespacePath(rel, this.namespace)) continue;
            let stat: Deno.FileInfo;
            try {
              stat = await Deno.lstat(entry.path);
            } catch (err) {
              if (err instanceof Deno.errors.NotFound) continue;
              throw err;
            }
            if (!stat.isFile) continue;

            const synced = lastSynced[rel];
            if (synced || live[rel]) {
              try {
                await (synced
                  ? classifySynced(rel, entry.path, stat, synced)
                  : classifyLive(rel, entry.path, stat, live[rel]));
              } catch (err) {
                // Removed since the walk listed it, as by a peer step's GC.
                if (!(err instanceof Deno.errors.NotFound)) throw err;
              }
            } else if (recorded.has(rel)) {
              peerDeleted.push(rel);
            } else {
              const objectSize = objects.get(rel);
              if (objectSize !== undefined && objectSize !== stat.size) {
                alreadyPresent.push(rel);
              } else {
                // An equal-size object cannot be compared from a listing: a
                // real run settles it, a dry run reports it here.
                unpushed.push({
                  rel,
                  path: entry.path,
                  listed: objectSize !== undefined,
                });
              }
            }
          }

          let remoteMovedOn = 0;
          for (const [rel, synced] of Object.entries(lastSynced)) {
            if (isInternalCacheFile(rel)) continue;
            if (isStrayNamespacePath(rel, this.namespace)) continue;
            if (live[rel] && !sameRemoteEntry(live[rel], synced)) {
              remoteMovedOn++;
            }
          }

          let uploaded = 0;
          const remaining: string[] = [];
          if (dryRun) {
            remaining.push(...unpushed.map((u) => u.rel));
          } else if (unpushed.length > 0) {
            await this.runRepairMigrationGates(meta !== null, signal);
            await this.formatGate.ensureWithinOperation(signal);
            let pending: Record<string, IndexEntry> = {};
            // Commits leave the sidecar alone: the next pull must still see
            // every commit this cache has not read, this one included.
            const commitPending = async () => {
              const count = Object.keys(pending).length;
              if (count === 0) return;
              await this.commitShardChanges(
                pending,
                [],
                baseCommitSeq,
                signal,
                true,
              );
              await this.mergeIntoLastSynced({ upserts: pending });
              if (this.index) Object.assign(this.index.entries, pending);
              uploaded += count;
              pending = {};
            };
            const failures: Array<{ file: string; error: unknown }> = [];
            const candidates = unpushed.filter(({ rel }) => {
              if (OciCacheSyncService.partitionKeyFromPath(rel)) return true;
              remaining.push(rel);
              return false;
            });
            for (let i = 0; i < candidates.length; i += this.pushConcurrency) {
              throwIfAborted(signal);
              const batch = candidates.slice(i, i + this.pushConcurrency);
              const results = await Promise.allSettled(
                batch.map(({ rel, path, listed }) =>
                  this.createOrSettle(rel, path, listed, signal)
                ),
              );
              for (let j = 0; j < results.length; j++) {
                const result = results[j];
                if (result.status === "rejected") {
                  failures.push({ file: batch[j].rel, error: result.reason });
                  remaining.push(batch[j].rel);
                } else if (result.value === "alreadyPresent") {
                  alreadyPresent.push(batch[j].rel);
                } else if (result.value !== null) {
                  pending[batch[j].rel] = result.value.entry;
                }
              }
              if (
                Object.keys(pending).length >=
                  OciCacheSyncService.REPAIR_COMMIT_BATCH
              ) {
                await commitPending();
              }
            }
            await commitPending();
            if (failures.length > 0) {
              throw new Error(formatBatchFailure("push", failures));
            }
          }

          span.setAttribute(Attr.DATASTORE_FILES_PUSHED, uploaded);
          const sample = (rels: string[]) =>
            rels.map((rel) => this.localRelPath(rel)).sort().slice(
              0,
              REPAIR_SAMPLE_LIMIT,
            );
          const sidecar = await this.loadSyncState();
          return {
            unpushed: remaining.length,
            samplePaths: sample(remaining),
            alreadyPresent: alreadyPresent.length,
            sampleAlreadyPresent: sample(alreadyPresent),
            locallyModified: modified.length,
            sampleModified: sample(modified),
            unknown: unknown.length,
            sampleUnknown: sample(unknown),
            peerDeleted: peerDeleted.length,
            samplePeerDeleted: sample(peerDeleted),
            remoteMovedOn,
            uploaded,
            pendingChanges: sidecar?.localDirty === true ||
              this.hasDirtyMarks(),
          };
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          if (!dryRun) await this.flushOwnMtimes();
          span.end();
        }
      },
    );
  }

  async repairNamespaceContamination(
    options?: RepairNamespaceContaminationOptions,
  ): Promise<NamespaceContaminationSummary> {
    return await getTracer().startActiveSpan(
      "oci-datastore repairContamination",
      async (span) => {
        try {
          const dryRun = options?.dryRun ?? true;
          span.setAttribute(Attr.DATASTORE_DRY_RUN, dryRun);
          span.setAttribute(Attr.DATASTORE_NAMESPACE, options?.namespace ?? "");

          const signal = options?.signal;

          this.bindNamespace(options?.namespace);
          await this.formatGate.ensure(signal);
          if (!this.namespace) {
            return {
              foreignNamespaces: [],
              totalForeignObjects: 0,
              deleted: 0,
            };
          }

          const nsPrefix = `${this.namespace}/`;

          const [nsListing, fullListing] = await Promise.all([
            retryWithBackoff(
              () => this.oci.listAllObjects(nsPrefix, signal),
              { signal },
            ),
            retryWithBackoff(
              () => this.oci.listAllObjects(undefined, signal),
              { signal },
            ),
          ]);

          const knownNamespaces = new Set<string>();
          for (const entry of nsListing) {
            const rel = entry.key.substring(nsPrefix.length);
            if (rel.endsWith("/.namespace.json")) {
              const ns = rel.substring(
                0,
                rel.length - "/.namespace.json".length,
              );
              if (ns && !ns.includes("/")) knownNamespaces.add(ns);
            }
          }
          for (const entry of fullListing) {
            if (entry.key.endsWith("/.namespace.json")) {
              const ns = entry.key.substring(
                0,
                entry.key.length - "/.namespace.json".length,
              );
              if (ns && ns !== this.namespace) knownNamespaces.add(ns);
            }
          }

          const foreignByNs = new Map<string, string[]>();
          for (const entry of nsListing) {
            const rel = entry.key.substring(nsPrefix.length);
            const slash = rel.indexOf("/");
            if (slash === -1) continue;
            const firstSeg = rel.substring(0, slash);
            if (knownNamespaces.has(firstSeg)) {
              const existing = foreignByNs.get(firstSeg);
              if (existing) {
                existing.push(entry.key);
              } else {
                foreignByNs.set(firstSeg, [entry.key]);
              }
            }
          }

          const foreignNamespaces: Array<
            { namespace: string; objectCount: number }
          > = [];
          const allForeignKeys: string[] = [];
          for (const [ns, keys] of foreignByNs) {
            foreignNamespaces.push({ namespace: ns, objectCount: keys.length });
            allForeignKeys.push(...keys);
          }
          const totalForeignObjects = allForeignKeys.length;

          if (dryRun || totalForeignObjects === 0) {
            return { foreignNamespaces, totalForeignObjects, deleted: 0 };
          }

          // Read before anything is deleted: the rewrite below must exceed
          // it, and an unreadable _meta.json stops the repair here.
          const priorMeta = await this.readPartitionMeta(signal);
          // A lost shard of this namespace refuses here, before any write; the
          // foreign shards are dropped by the repair either way.
          if (priorMeta?.version === 2) {
            const foreign = new Set(foreignByNs.keys());
            await this.readListedShards(
              priorMeta,
              priorMeta.partitions.filter((key) => !foreign.has(key)),
              signal,
            );
          }
          // Before the deletes, so a failure here leaves the foreign objects in
          // place and a rerun repeats all of it. After them, a rerun would find
          // nothing foreign and report success with the rewrite never done.
          if (priorMeta?.version === 2) {
            await this.rebuildMetaAfterContamination(
              priorMeta,
              new Set(foreignByNs.keys()),
              signal,
            );
          }

          let deleted = 0;
          for (
            let i = 0;
            i < allForeignKeys.length;
            i += this.pushConcurrency
          ) {
            throwIfAborted(signal);
            const batch = allForeignKeys.slice(i, i + this.pushConcurrency);
            const results = await Promise.allSettled(
              batch.map((key) =>
                retryWithBackoff(
                  () => this.oci.deleteObject(key, undefined, signal),
                  { signal },
                )
              ),
            );
            for (const result of results) {
              if (result.status === "fulfilled") deleted++;
            }
          }

          try {
            await retryWithBackoff(
              () => this.oci.deleteObject(this.indexKey(), undefined, signal),
              { signal },
            );
          } catch { /* may not exist */ }
          if (priorMeta?.version === 2) {
            // The shards are the index. pullIndex would find no monolith and
            // rediscover one from the listing, with no sha256.
            this.index = null;
            const assembled = await this.assembleIndexFromShards(signal);
            if (assembled) {
              this.index = {
                version: 1,
                lastPulled: new Date().toISOString(),
                entries: assembled.entries,
              };
              this.indexIsPartial = false;
              this.scrubIndex();
              await this.saveIndex();
            }
          } else {
            // A remote that is not v2 has no complete shard index to keep: its
            // monolith was the index, so rebuild it from what remains.
            try {
              await retryWithBackoff(
                () => this.oci.deleteObject(this.metaKey(), undefined, signal),
                { signal },
              );
            } catch { /* may not exist */ }
            this.index = null;
            await this.pullIndex({ forceRemote: true, signal });
          }

          return { foreignNamespaces, totalForeignObjects, deleted };
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }

  async fetchForeignContent(
    namespace: string,
    relPath: string,
    signal?: AbortSignal,
  ): Promise<Uint8Array | null> {
    return await getTracer().startActiveSpan(
      "oci-datastore fetchForeignContent",
      async (span) => {
        try {
          span.setAttribute(Attr.DATASTORE_NAMESPACE, namespace);
          span.setAttribute(Attr.DATASTORE_FILE, relPath);

          if (
            relPath.startsWith("/") || relPath.startsWith("\\") ||
            relPath.split("/").some((seg) => seg === "..")
          ) {
            throw new Error(`Path traversal rejected: ${relPath}`);
          }
          await this.formatGate.ensure(signal);
          const key = `${namespace}/${relPath}`;
          try {
            const { data } = await this.oci.getObject(key, signal);
            return data;
          } catch (error) {
            if (error instanceof NotFoundError) {
              return null;
            }
            throw error;
          }
        } catch (err) {
          span.setStatus({
            code: SpanStatusCode.ERROR,
            message: err instanceof Error ? err.message : String(err),
          });
          span.recordException(
            err instanceof Error ? err : new Error(String(err)),
          );
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }
}
