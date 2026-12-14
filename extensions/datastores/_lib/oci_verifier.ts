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

/**
 * Verifies an OCI Object Storage datastore is accessible.
 *
 * Issues a HEAD on the bucket to verify it exists, credentials are valid and
 * policies are sufficient, then probes ETag preconditions. Lock acquisition
 * is an upload with `if-none-match: *`, so an endpoint that silently ignores
 * the precondition (200 where a 412 is required) hands the lock to every
 * writer at once. The probe turns that into a failed
 * verification instead of silent corruption.
 */

import type { DatastoreHealthResult, DatastoreVerifier } from "./interfaces.ts";
import {
  OciClient,
  type OciClientConfig,
  OciOperationError,
} from "./oci_client.ts";

/**
 * Probe objects live under `_control/`, which `isInternalCacheFile` already
 * filters out of cache hydration — an object left behind by a rejected
 * delete can't surface as a phantom data file.
 */
const PROBE_PREFIX = "_control/conditional-write-probe-";

/**
 * Per-process memo with a 5-minute TTL. ETag-precondition
 * support is a static property of an endpoint, so caching the verdict is
 * correct rather than a shortcut; the TTL exists only so a repaired endpoint
 * recovers. Without it, `/api/v1/health/stream` re-collects on a 1s-floored
 * interval and reaches verify(), so one connected admin client would drive
 * 2 uploads + 1 delete per second, forever. Raise the TTL if that still costs
 * too much; lower it if slow recovery bites.
 */
const PROBE_TTL_MS = 5 * 60 * 1000;

type ConditionalWriteVerdict =
  | "supported"
  | "ignored"
  | "write-denied"
  | "inconclusive";

interface ProbeResult {
  verdict: ConditionalWriteVerdict;
  /** Best-effort cleanup outcome; never decides the verdict. */
  cleanup: "ok" | "failed";
  /** The probe key, so a failed cleanup leaves something discoverable. */
  key: string;
  /** Explanation, present whenever the verdict is not "supported". */
  detail?: string;
}

/**
 * Keyed on endpoint|region|namespace|bucket|prefix. Credentials are deliberately absent:
 * they must not end up in a cache key, and the only credential-dependent
 * verdict ("write-denied") is bounded by the TTL — a rotated, repaired or
 * refreshed credential is re-probed within 5 minutes.
 */
const probeMemo = new Map<string, { at: number; result: ProbeResult }>();

/**
 * OCI answers a write the policy does not allow with 404
 * `NotAuthorizedOrNotFound` (or 403 for some policy conditions), and a
 * rejected signature or expired token with 401. These are credential
 * problems, not compatibility problems, and must not be reported as one.
 */
function isWriteDenied(error: unknown): boolean {
  return error instanceof OciOperationError &&
    (error.httpStatusCode === 401 || error.httpStatusCode === 403 ||
      (error.httpStatusCode === 404 &&
        error.code === "NotAuthorizedOrNotFound"));
}

const DATASTORE_TYPE = "@dodgy-cloud/oci-object-storage-datastore";

/**
 * An ETag that provably differs from `etag`, for the stale-CAS step. Real
 * OCI ETags are UUIDs so a literal "1" is never live, but deriving it keeps
 * the step honest against any endpoint.
 */
function staleEtag(etag: string): string {
  return etag === "1" ? "2" : "1";
}

export class OciDatastoreVerifier implements DatastoreVerifier {
  private readonly oci: OciClient;
  private readonly bucket: string;
  private readonly memoKey: string;

  constructor(config: OciClientConfig) {
    this.bucket = config.bucket;
    this.memoKey = `${config.endpoint ?? ""}|${config.region ?? ""}|${
      config.namespace ?? ""
    }|${config.bucket}|${config.prefix ?? ""}`;
    this.oci = new OciClient(config);
  }

  async verify(): Promise<DatastoreHealthResult> {
    const start = performance.now();

    try {
      await this.oci.bucketExists();

      const probe = await this.probeConditionalWrites();
      const cleanupNote = probe.cleanup === "failed"
        ? ` The probe object '${probe.key}' could not be deleted and was left in the bucket.`
        : "";
      const details = {
        bucket: this.bucket,
        conditionalWrites: probe.verdict,
        probeCleanup: probe.cleanup,
      };

      if (probe.detail !== undefined) {
        return {
          healthy: false,
          message:
            `OCI bucket '${this.bucket}' is reachable but ${probe.detail}${cleanupNote}`,
          latencyMs: performance.now() - start,
          datastoreType: DATASTORE_TYPE,
          details,
        };
      }

      return {
        healthy: true,
        message: `OCI bucket '${this.bucket}' is accessible${cleanupNote}`,
        latencyMs: performance.now() - start,
        datastoreType: DATASTORE_TYPE,
        details,
      };
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      let hint = "";

      if (
        error instanceof Error && error.name === "CredentialsProviderError"
      ) {
        hint = " Configure OCI credentials: run 'oci setup config' for an " +
          "API key, 'oci session authenticate' for a session token, or set " +
          'auth to "instance_principal" on an OCI instance.';
      } else if (message.includes("No OCI region")) {
        hint = "";
      }

      return {
        healthy: false,
        message:
          `Cannot access OCI bucket '${this.bucket}': ${message}.${hint}`,
        latencyMs: performance.now() - start,
        datastoreType: DATASTORE_TYPE,
        details: { bucket: this.bucket },
      };
    }
  }

  private async probeConditionalWrites(): Promise<ProbeResult> {
    const cached = probeMemo.get(this.memoKey);
    if (cached !== undefined && Date.now() - cached.at < PROBE_TTL_MS) {
      return cached.result;
    }

    const key = `${PROBE_PREFIX}${crypto.randomUUID()}`;
    const { mayExist, ...verdict } = await this.classify(key);

    let cleanup: "ok" | "failed" = "ok";
    if (mayExist) {
      // Best-effort: an endpoint that honours preconditions but rejects the
      // delete is still safe for locking, so a failed cleanup must not flip a
      // demonstrably working endpoint to unhealthy.
      try {
        await this.oci.deleteObject(key);
      } catch {
        cleanup = "failed";
      }
    }

    const result: ProbeResult = { ...verdict, cleanup, key };
    probeMemo.set(this.memoKey, { at: Date.now(), result });
    return result;
  }

  /**
   * Runs the probe sequence. Never throws; `mayExist` drives cleanup.
   *
   * `mayExist` is deliberately not "we saw a success". An upload that OCI
   * committed before the connection dropped — or whose response we could not
   * parse — leaves an object behind while reporting a failure here, so those
   * ambiguous outcomes must still be cleaned up. Only a definitive rejection
   * (the credentials cannot write) and a pre-existing key are known not to
   * have left anything of ours.
   */
  private async classify(
    key: string,
  ): Promise<
    { mayExist: boolean; verdict: ConditionalWriteVerdict; detail?: string }
  > {
    const body = new TextEncoder().encode("swamp conditional-write probe");

    let etag: string;
    try {
      const first = await this.oci.putObjectConditional(key, body);
      if (first === null) {
        return {
          // The key is someone else's; deleting it is not ours to do.
          mayExist: false,
          verdict: "inconclusive",
          detail:
            `the ETag-precondition probe was inconclusive: probe key '${key}' already exists.`,
        };
      }
      etag = first.etag;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (isWriteDenied(error)) {
        return {
          // A rejected write leaves nothing behind.
          mayExist: false,
          verdict: "write-denied",
          detail:
            `the credentials cannot write to it: ${message}. Verification probes ETag preconditions, which needs OBJECT_CREATE, OBJECT_OVERWRITE and OBJECT_DELETE (the 'manage objects' verb) on the bucket — either the request was not authenticated, or it was authenticated without those permissions.`,
        };
      }
      // Ambiguous: a transport drop or an unparseable response can follow an
      // upload OCI already committed. Try the delete anyway — it is
      // best-effort, and a 404 on a key that was never written is a no-op.
      return {
        mayExist: true,
        verdict: "inconclusive",
        detail: `the ETag-precondition probe could not run: ${message}.`,
      };
    }

    try {
      // The same if-none-match: * upload must now fail the precondition.
      if (await this.oci.putObjectConditional(key, body) !== null) {
        return {
          mayExist: true,
          verdict: "ignored",
          detail:
            "this endpoint ignores ETag preconditions (if-none-match: *); distributed locking would not be safe.",
        };
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return {
        mayExist: true,
        verdict: "inconclusive",
        detail: `the ETag-precondition probe could not run: ${message}.`,
      };
    }

    try {
      // A deliberately stale if-match must fail the precondition too
      // — that is the precondition the shard-first index merge relies on.
      const cas = await this.oci.putObjectCas(
        key,
        body,
        staleEtag(etag),
      );
      if (cas !== null) {
        return {
          mayExist: true,
          verdict: "ignored",
          detail:
            "this endpoint ignores ETag preconditions (if-match: <etag>); distributed locking would not be safe.",
        };
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return {
        mayExist: true,
        verdict: "inconclusive",
        detail: `the ETag-precondition probe could not run: ${message}.`,
      };
    }

    return { mayExist: true, verdict: "supported" };
  }
}
