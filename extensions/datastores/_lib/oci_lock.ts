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
 * OCI-backed distributed lock using etag-based preconditions.
 *
 * Uses OCI `ifMatch=0` for atomic lock creation (etag 0
 * means "only if no live version exists"). Heartbeat extends the lock
 * via compare-and-swap writes using the tracked etag number,
 * ensuring we never accidentally extend a lock that was stolen.
 */

import { hostname } from "node:os";
import { SpanStatusCode } from "npm:@opentelemetry/api@1.9.0";
import type { DistributedLock, LockInfo, LockOptions } from "./interfaces.ts";
import { NotFoundError, type OciClient } from "./oci_client.ts";
import { Attr, getTracer } from "./tracing.ts";

const DEFAULT_TTL_MS = 30_000;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;
const DEFAULT_MAX_WAIT_MS = 60_000;
const DEFAULT_MAX_RETRY_INTERVAL_MS = 8_000;
const DEFAULT_LOCK_KEY = ".datastore.lock";

/** the longest a retained lock may keep others out; finish or revert ends it sooner */
export const MAX_RETAIN_TTL_MS = 7 * 24 * 60 * 60 * 1000;

/** a retain re-reads and re-writes this many times against our own heartbeat's writes */
const RETAIN_ATTEMPTS = 3;
/**
 * How far ahead of the TTL a holder concedes, at most. Absorbs a late timer
 * on a busy event loop; the deadline itself is already conservative because
 * it is measured from when a write was sent, not when it was answered.
 */
const MAX_CONCEDE_MARGIN_MS = 1_000;

/** Randomized sleep in [min, max) ms. */
function randomSleep(minMs: number, maxMs: number): Promise<void> {
  const delay = Math.floor(minMs + Math.random() * (maxMs - minMs));
  return new Promise((resolve) => setTimeout(resolve, delay));
}

/**
 * True when OCI said the object is not there, as opposed to failing to tell
 * us anything about it.
 *
 * A 403, a 5xx or a dropped connection is not evidence the lock is gone, and
 * a holder that read it that way would abandon a lock it still holds. The
 * only answer that settles ownership is a read that comes back and says the
 * object is absent: `NotFoundError` (404 `ObjectNotFound`) only. OCI also
 * answers 404 `BucketNotFound` and `NotAuthorizedOrNotFound` (a policy that
 * stopped allowing the read, say mid-change); those say nothing about the
 * lock object, so they are not absence.
 */
function isAbsent(error: unknown): boolean {
  return error instanceof NotFoundError;
}

/** Thrown when a lock cannot be acquired within the configured timeout. */
export class LockTimeoutError extends Error {
  override readonly name = "LockTimeoutError";
  readonly code = "LOCK_TIMEOUT" as const;
  readonly retryable = true as const;

  constructor(
    public readonly lockKey: string,
    public readonly holder: LockInfo | null,
    public readonly waitedMs: number,
  ) {
    const holderCtx = holder?.context
      ? ` [${
        Object.entries(holder.context).map(([k, v]) => `${k}=${v}`).join(", ")
      }]`
      : "";
    const msg = holder
      ? `Lock "${lockKey}" held by ${holder.holder} (pid ${holder.pid})${holderCtx} — ` +
        `timed out after ${waitedMs}ms`
      : `Lock "${lockKey}" — timed out after ${waitedMs}ms`;
    super(msg);
  }
}

/** Build a LockInfo for the current process. */
function buildLockInfo(
  ttlMs: number,
  nonce: string,
  context?: Record<string, string>,
): LockInfo {
  const host = hostname();
  const user = Deno.env.get("USER") ?? Deno.env.get("USERNAME") ?? "unknown";
  const info: LockInfo = {
    holder: `${user}@${host}`,
    hostname: host,
    pid: Deno.pid,
    acquiredAt: new Date().toISOString(),
    ttlMs,
    nonce,
  };
  if (context) info.context = context;
  return info;
}

/** Encode LockInfo as a UTF-8 Uint8Array. */
function encodeLockInfo(info: LockInfo): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(info, null, 2));
}

/** Decode a Uint8Array into LockInfo. */
function decodeLockInfo(data: Uint8Array): LockInfo {
  return JSON.parse(new TextDecoder().decode(data)) as LockInfo;
}

/**
 * OCI-backed distributed lock.
 *
 * Acquire uses `ifMatch=0` (create-only precondition).
 * Heartbeat uses `putObjectCas(etag)` for compare-and-swap; a mismatch
 * is settled by reading the lock's nonce, not taken as loss on its own.
 * Staleness detection: if the lock object's `updated` + ttlMs < now,
 * it's stale and will be cleaned up before retrying.
 */
export class OciLock implements DistributedLock {
  private readonly oci: OciClient;
  private readonly lockKey: string;
  private readonly ttlMs: number;
  private readonly retryIntervalMs: number;
  private readonly maxRetryIntervalMs: number;
  private readonly maxWaitMs: number;
  private readonly holderContext: Record<string, string> | undefined;
  private heartbeatId: ReturnType<typeof setInterval> | undefined;
  /** The heartbeat tick in flight, which a retain waits out before reading. */
  private tick: Promise<void> | undefined;
  /** A hold handed to its nonce: no late tick may delete its lock. */
  private retainedNonce: string | undefined;
  /** Ends the hold at its deadline even if no heartbeat tick comes back. */
  private deadlineId: ReturnType<typeof setTimeout> | undefined;
  private held = false;
  private releasing = false;
  private nonce: string | undefined;
  /** OCI etag of the lock object we currently hold. */
  private etag: string | undefined;
  /** Ticks in a row that could not settle ownership; 0 while healthy. */
  private unconfirmedExtends = 0;
  /**
   * When the last confirmed write of the lock body was *sent*. OCI stamps the
   * object's `updated` time when the write commits, which is never earlier,
   * so a deadline measured from here expires no later than the one every
   * contender applies — stamping on the answer instead would let a slow
   * response push our hold past the point where the lock may be stolen.
   */
  private lastConfirmedAt = 0;
  /**
   * When the earliest write whose outcome we never learned was sent, since
   * the last confirmation. If one of them turns out to have landed, the
   * object's `updated` time is no earlier than this.
   */
  private unansweredSince: number | undefined;
  /**
   * Nonce of the acquisition whose extend is in flight, if any. Keyed rather
   * than a bare flag because this instance is reusable: a request parked
   * across a release/re-acquire would otherwise leave the guard set for a
   * hold that no longer exists.
   */
  private extendingFor: string | undefined;

  constructor(oci: OciClient, options?: LockOptions) {
    this.oci = oci;
    const baseKey = options?.lockKey ?? DEFAULT_LOCK_KEY;
    this.lockKey = options?.namespace
      ? `${options.namespace}/${baseKey}`
      : baseKey;
    this.ttlMs = options?.ttlMs ?? DEFAULT_TTL_MS;
    this.retryIntervalMs = options?.retryIntervalMs ??
      DEFAULT_RETRY_INTERVAL_MS;
    this.maxRetryIntervalMs = options?.maxRetryIntervalMs ??
      DEFAULT_MAX_RETRY_INTERVAL_MS;
    this.maxWaitMs = options?.maxWaitMs ?? DEFAULT_MAX_WAIT_MS;
    this.holderContext = options?.holderContext;
  }

  async acquire(): Promise<void> {
    return await getTracer().startActiveSpan(
      "oci-datastore lock acquire",
      async (span) => {
        span.setAttributes({
          [Attr.LOCK_KEY]: this.lockKey,
          [Attr.LOCK_TIMEOUT_MS]: this.maxWaitMs,
          [Attr.LOCK_TTL_MS]: this.ttlMs,
        });
        const startTime = Date.now();
        this.releasing = false;
        const nonce = crypto.randomUUID();
        let contended = false;
        let attempt = 0;

        try {
          while (true) {
            const elapsed = Date.now() - startTime;
            if (elapsed >= this.maxWaitMs) {
              // Best-effort: this read only enriches the error message, so a
              // failure here must not replace LockTimeoutError with an OCI one.
              const existing = await this.readLockOrNull();
              const err = new LockTimeoutError(
                this.lockKey,
                existing,
                elapsed,
              );
              span.setStatus({
                code: SpanStatusCode.ERROR,
                message: err.message,
              });
              span.recordException(err);
              span.setAttribute(Attr.LOCK_CONTENDED, true);
              if (existing) {
                span.setAttribute(
                  Attr.LOCK_HOLDER,
                  `${existing.holder} (pid ${existing.pid})`,
                );
              }
              throw err;
            }

            const info = buildLockInfo(this.ttlMs, nonce, this.holderContext);
            const body = encodeLockInfo(info);

            const sentAt = Date.now();
            const result = await this.oci.putObjectConditional(
              this.lockKey,
              body,
            );
            if (result) {
              this.nonce = nonce;
              this.etag = result.etag;
              this.held = true;
              this.startHeartbeat();
              this.confirm(sentAt);
              span.setAttributes({
                [Attr.LOCK_WAIT_DURATION_MS]: Date.now() - startTime,
                [Attr.LOCK_CONTENDED]: contended,
              });
              return;
            }

            contended = true;

            // A failed read here only skips this round's staleness check;
            // the next attempt repeats it.
            const existing = await this.readLockOrNull();
            if (existing) {
              const meta = await this.oci.getMetadata(this.lockKey);
              if (meta.exists && meta.updated) {
                const lockAge = Date.now() - meta.updated.getTime();
                if (lockAge > existing.ttlMs) {
                  try {
                    if (meta.etag) {
                      await this.oci.deleteObject(this.lockKey, {
                        ifMatch: meta.etag,
                      });
                    } else {
                      await this.oci.deleteObject(this.lockKey);
                    }
                  } catch {
                    // Another process may have already cleaned it up
                  }
                  await randomSleep(200, 500);
                  continue;
                }
              }
            }

            // Exponential backoff with jitter: sleep in [base, min(cap, base * 2^attempt))
            const cap = Math.min(
              this.maxRetryIntervalMs,
              this.retryIntervalMs * Math.pow(2, attempt),
            );
            await randomSleep(this.retryIntervalMs, cap + 1);
            attempt++;
          }
        } finally {
          span.end();
        }
      },
    );
  }

  async release(): Promise<void> {
    return await getTracer().startActiveSpan(
      "oci-datastore lock release",
      async (span) => {
        span.setAttribute(Attr.LOCK_KEY, this.lockKey);
        try {
          this.releasing = true;
          this.stopHeartbeat();

          const wasHeld = this.held;
          const gen = this.etag;
          this.held = false;
          this.nonce = undefined;
          this.etag = undefined;

          // A hold that was given up still leaves our last write behind if
          // nobody has taken over, and every contender would wait out its TTL.
          // Deleting it fenced on our own etag is safe: the delete only
          // matches the version we wrote, never a successor's.
          if (!wasHeld) {
            if (!gen) return;
            try {
              await this.oci.deleteObject(this.lockKey, {
                ifMatch: gen,
              });
            } catch {
              // Already replaced or gone — nothing of ours to clean up.
            }
            return;
          }

          try {
            if (gen) {
              await this.oci.deleteObject(this.lockKey, {
                ifMatch: gen,
              });
            } else {
              await this.oci.deleteObject(this.lockKey);
            }
          } catch (error) {
            console.warn(
              `Failed to delete lock ${this.lockKey} during release: ${
                error instanceof Error ? error.message : String(error)
              }`,
            );
          }
        } finally {
          span.end();
        }
      },
    );
  }

  async withLock<T>(fn: () => Promise<T>): Promise<T> {
    return await getTracer().startActiveSpan(
      "oci-datastore lock withLock",
      async (span) => {
        span.setAttribute(Attr.LOCK_KEY, this.lockKey);
        try {
          await this.acquire();
          try {
            return await fn();
          } finally {
            await this.release();
          }
        } finally {
          span.end();
        }
      },
    );
  }

  async inspect(): Promise<LockInfo | null> {
    return await getTracer().startActiveSpan(
      "oci-datastore lock inspect",
      async (span) => {
        span.setAttribute(Attr.LOCK_KEY, this.lockKey);
        try {
          return await this.readLock();
        } finally {
          span.end();
        }
      },
    );
  }

  /**
   * Hands the hold to its nonce: re-writes the lock with `ttlMs` in its body,
   * fenced on the lock's own version, and stops the heartbeat. The lock then
   * keeps every other holder out after this process exits, until
   * `forceRelease(nonce)` or the TTL; `release()` no longer removes it. On a
   * throw the hold is given up and the lock lapses at its current TTL.
   */
  async retain(ttlMs: number): Promise<void> {
    if (!Number.isFinite(ttlMs) || ttlMs <= 0 || ttlMs > MAX_RETAIN_TTL_MS) {
      throw new Error(
        `Lock ${this.lockKey} cannot be retained for ${ttlMs}ms: the limit is ${MAX_RETAIN_TTL_MS}ms`,
      );
    }
    const nonce = this.nonce;
    if (!this.held || !nonce || this.releasing) {
      throw new Error(
        `Lock ${this.lockKey} is not held, so it cannot be retained`,
      );
    }
    // From here no heartbeat tick writes: one already past its read is fenced
    // on a etag this retain replaces, or replaces it and is read again below.
    this.held = false;
    this.nonce = undefined;
    this.etag = undefined;
    this.retainedNonce = nonce;
    this.stopHeartbeat();
    // a tick already sent may still land; its etag is then the one read below
    await this.tick;
    for (let attempt = 0; attempt < RETAIN_ATTEMPTS; attempt++) {
      const current = await this.readLockWithEtag();
      if (!current || current.info.nonce !== nonce) {
        throw new Error(
          `Lock ${this.lockKey} is no longer this holder's, so it was not retained`,
        );
      }
      if (current.etag === undefined) {
        throw new Error(
          `Lock ${this.lockKey} cannot be retained: the read returned no etag to fence the write on`,
        );
      }
      const body = encodeLockInfo(
        buildLockInfo(ttlMs, nonce, this.holderContext),
      );
      if (
        await this.oci.putObjectCas(this.lockKey, body, current.etag) !==
          null
      ) {
        return;
      }
    }
    throw new Error(
      `Lock ${this.lockKey} kept changing while it was retained, so it was not`,
    );
  }

  async forceRelease(expectedNonce: string): Promise<boolean> {
    return await getTracer().startActiveSpan(
      "oci-datastore lock forceRelease",
      async (span) => {
        span.setAttribute(Attr.LOCK_KEY, this.lockKey);
        try {
          const result = await this.readLockWithEtag();
          if (!result || result.info.nonce !== expectedNonce) {
            return false;
          }
          try {
            await this.oci.deleteObject(
              this.lockKey,
              result.etag ? { ifMatch: result.etag } : undefined,
            );
            return true;
          } catch {
            return false;
          }
        } finally {
          span.end();
        }
      },
    );
  }

  /**
   * Extends the lock with a compare-and-swap write on the etag.
   *
   * Three outcomes, and the whole of #2298 is in the difference between the
   * second and the third:
   *
   * - **Conclusive loss** — the lock is absent, or carries someone else's
   *   nonce. Ownership is gone; stop, and say so loudly.
   * - **Inconclusive** — the write threw, or the CAS missed and the lock
   *   could not be read back to say why. We have learned nothing about
   *   ownership, so hold on to the lock and let the next tick ask again —
   *   but only until `ttlMs` has passed with nothing confirmed, after which
   *   every contender is entitled to steal the object and the hold is a
   *   fiction.
   * - **Healthy** — extended.
   *
   * A CAS miss alone is not loss: a write that landed but whose response was
   * dropped leaves us fencing on a etag we ourselves replaced. Only the
   * nonce on the object can tell that apart from a steal.
   */
  private async extend(): Promise<void> {
    // Every check below is about the hold this tick started under, so that
    // hold's nonce travels with it. Without that, a request still parked
    // from a previous acquisition blocks and then judges the current one.
    const nonce = this.nonce;
    const etag = this.etag;
    if (!this.held || !nonce || !etag || this.releasing) return;

    // A tick that overlaps a slow one tells us nothing new and piles another
    // request onto a struggling endpoint. A request that stalls rather than
    // fails never comes back to deliver a verdict, so judge this one on the
    // clock instead.
    if (this.extendingFor === nonce) {
      this.giveUpIfExpired("the heartbeat could not confirm the lock");
      return;
    }
    this.extendingFor = nonce;
    try {
      const info = buildLockInfo(this.ttlMs, nonce, this.holderContext);
      const body = encodeLockInfo(info);

      const sentAt = Date.now();
      let result: { etag: string } | null;
      try {
        result = await this.oci.putObjectCas(this.lockKey, body, etag);
      } catch (error) {
        // The write may well have landed before the connection dropped, so
        // this is exactly as inconclusive as a failed read.
        // Only this hold's writes count: a tick parked from a previous hold
        // must not move the current hold's deadline.
        if (this.holdIsOver(nonce)) return;
        this.unansweredSince ??= sentAt;
        this.noteUnconfirmed("could not confirm the extend was applied", error);
        return;
      }

      if (result) {
        // The hold ended while this write was in flight, so the write does
        // not restore it — but it did refresh the object, and left alone it
        // would make every contender wait out another TTL. Delete it, fenced
        // on the etag this write just created: that version is ours by
        // construction, so the delete can never remove a successor's lock.
        if (this.holdIsOver(nonce)) {
          // a retained lock outlives this process, so its tick leaves it
          if (this.retainedNonce === nonce) return;
          try {
            await this.oci.deleteObject(this.lockKey, {
              ifMatch: result.etag,
            });
          } catch {
            // Best-effort cleanup
          }
          return;
        }
        this.etag = result.etag;
        this.confirm(sentAt);
        return;
      }

      // Etag mismatch. Read the lock to learn whether it changed hands
      // or whether we are fencing on a etag our own write replaced.
      let current: { info: LockInfo; etag: string | undefined } | null;
      try {
        current = await this.readLockWithEtag();
      } catch (error) {
        if (this.holdIsOver(nonce)) return;
        this.noteUnconfirmed("could not confirm the lock is still ours", error);
        return;
      }

      // Re-check before judging ownership: release() may have run while we
      // were reading, and a normal shutdown must not be reported as a
      // hostile takeover.
      if (this.holdIsOver(nonce)) return;

      if (!current || current.info.nonce !== nonce) {
        this.loseLock("another holder took it");
        return;
      }

      // Still ours, under a etag we did not fence on: one of the writes
      // whose response never arrived landed. Fence on what is actually there.
      // Which write it was is unknown, but none was sent before
      // `unansweredSince`, so the object is at least that fresh. Without a
      // etag there is nothing safe to fence on, so leave the tracked
      // one alone and let the deadline decide.
      if (
        current.etag !== undefined &&
        this.unansweredSince !== undefined
      ) {
        this.etag = current.etag;
        this.confirm(this.unansweredSince);
        return;
      }
      this.noteUnconfirmed("could not confirm the extend was applied");
    } finally {
      // Not if a later acquisition has taken the slot over — this tick is
      // then the stale one, and clearing would unguard the live hold.
      if (this.extendingFor === nonce) this.extendingFor = undefined;
    }
  }

  /**
   * Records a tick that could not settle ownership. Warns on the first of a
   * run so an outage is visible, then stays quiet until it clears — this
   * fires every ttlMs/3 for as long as the endpoint is unreachable.
   */
  private noteUnconfirmed(what: string, error?: unknown): void {
    this.unconfirmedExtends++;
    const because = error instanceof Error ? ` (${error.message})` : "";

    if (this.giveUpIfExpired(`${what}${because}`)) return;

    if (this.unconfirmedExtends > 1) return;
    console.warn(
      `Lock ${this.lockKey}: ${what}${because}; keeping it and retrying on ` +
        `the next heartbeat`,
    );
  }

  /**
   * Records a write that is known to have landed, sent at `sentAt`, and
   * re-arms the deadline from it.
   */
  private confirm(sentAt: number): void {
    this.unconfirmedExtends = 0;
    this.unansweredSince = undefined;
    this.lastConfirmedAt = sentAt;
    this.armDeadline();
  }

  /**
   * When the hold must end if nothing more is confirmed. Contenders may steal
   * once the object's `updated` time is ttlMs old; ours is measured from when
   * the write was sent, which is never later, less a small margin for a late
   * timer.
   */
  private holdDeadline(): number {
    const margin = Math.min(
      MAX_CONCEDE_MARGIN_MS,
      Math.floor(this.ttlMs / 10),
    );
    return this.lastConfirmedAt + this.ttlMs - margin;
  }

  /**
   * Ends the hold at its deadline on a timer of its own. The heartbeat only
   * looks every ttlMs/3, and a tick parked on a slow request may not look at
   * all, so waiting for one could leave us holding after a steal is legal.
   */
  private armDeadline(): void {
    if (this.deadlineId !== undefined) clearTimeout(this.deadlineId);
    const nonce = this.nonce;
    this.deadlineId = setTimeout(() => {
      this.deadlineId = undefined;
      if (!nonce || this.holdIsOver(nonce)) return;
      // A timer can fire a hair early, or the wall clock can step back;
      // either way the deadline still stands, so look again at it.
      if (!this.giveUpIfExpired("could not confirm the lock")) {
        this.armDeadline();
      }
    }, Math.max(0, this.holdDeadline() - Date.now()));
  }

  /**
   * Ends the hold once its deadline has passed with nothing confirmed, and
   * reports whether it did. Past it, every contender's staleness check
   * entitles it to delete the object and take over, so holding on longer
   * would be wishful thinking.
   */
  private giveUpIfExpired(what: string): boolean {
    if (Date.now() < this.holdDeadline()) return false;
    this.loseLock(
      `${what} for longer than the ${this.ttlMs}ms TTL, so it is now ` +
        `stealable by any other process`,
    );
    return true;
  }

  /**
   * True once nothing the in-flight request of the hold `nonce` comes back
   * with can change anything: release() has taken over, the hold was already
   * given up, or a later acquisition owns the lock now.
   */
  private holdIsOver(nonce: string): boolean {
    return this.releasing || !this.held || this.nonce !== nonce;
  }

  /** Ownership is provably gone: stop heartbeating and make it visible. */
  private loseLock(why: string): void {
    this.held = false;
    this.stopHeartbeat();
    console.warn(
      `Lock ${this.lockKey} was lost while the operation was still running: ` +
        `${why}. Another process may now be running the same work ` +
        `concurrently.`,
    );
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    const intervalMs = Math.floor(this.ttlMs / 3);
    this.heartbeatId = setInterval(() => {
      this.tick = this.extend().catch(() => {
        // Heartbeat failure is non-fatal — lock will expire via TTL
      });
    }, intervalMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatId !== undefined) {
      clearInterval(this.heartbeatId);
      this.heartbeatId = undefined;
    }
    if (this.deadlineId !== undefined) {
      clearTimeout(this.deadlineId);
      this.deadlineId = undefined;
    }
  }

  /**
   * Reads the lock, with its etag for fencing a subsequent write.
   *
   * Returns null only when OCI reports the object absent. Every other failure
   * throws: a caller that cannot read the lock has learned nothing, and
   * flattening that into "no lock here" is exactly the bug in #2298.
   */
  private async readLockWithEtag(): Promise<
    { info: LockInfo; etag: string | undefined } | null
  > {
    try {
      const { data, etag } = await this.oci.getObject(this.lockKey);
      return { info: decodeLockInfo(data), etag };
    } catch (error) {
      if (isAbsent(error)) return null;
      throw error;
    }
  }

  private async readLock(): Promise<LockInfo | null> {
    const result = await this.readLockWithEtag();
    return result?.info ?? null;
  }

  /**
   * `readLock()` for the two spots in `acquire()` where a read failure is
   * not worth failing over: one only decorates a timeout message, the other
   * is a staleness check that the next attempt will repeat anyway.
   */
  private async readLockOrNull(): Promise<LockInfo | null> {
    try {
      return await this.readLock();
    } catch {
      return null;
    }
  }
}
