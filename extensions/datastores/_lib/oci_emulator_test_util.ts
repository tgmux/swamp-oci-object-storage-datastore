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
// Modified by dodgy-cloud: emulates the OCI Object Storage native API
// instead of the GCS JSON API.

/**
 * Test-only: a stateful OCI Object Storage endpoint, enough of the native
 * API for the cache sync, the datastore-wide control plane and chunk
 * storage to run against end to end:
 *
 * - `GET /n/` (namespace), `HEAD /n/{ns}/b/{bucket}`;
 * - `PUT`, `GET`, `HEAD` and `DELETE` on `/n/{ns}/b/{bucket}/o/{object}`,
 *   honouring `if-match` and `if-none-match: *` as OCI does (412), checking
 *   `content-md5`, and keeping `opc-meta-*` user metadata;
 * - `GET /n/{ns}/b/{bucket}/o` with `prefix`, `start` (inclusive), `limit`
 *   and `delimiter`, paged through `nextStartWith`.
 *
 * It keeps a server-side `updated` per object, counts every request, and can
 * check request signatures. Not imported by oci.ts, so it is never bundled.
 */

import { OciClient } from "./oci_client.ts";
import { verifySignedRequest } from "./oci_auth.ts";
import { createHash, type KeyObject } from "node:crypto";

export const EMULATOR_NAMESPACE = "testns";
export const EMULATOR_BUCKET = "test-bucket";

export interface OciEmulatorOptions {
  /** Polls a copy work request answers IN_PROGRESS before COMPLETED. */
  copyPolls?: number;
  /** When set, copy work requests fail with this message. */
  copyFails?: string;
  /**
   * Answers an object request with this response, when it returns one.
   * `request` gives the headers (e.g. `if-none-match`, `opc-meta-*`).
   */
  respondTo?: (
    method: string,
    name: string,
    request: Request,
  ) => Response | undefined;
  /** Called with each request once the emulator has answered it. */
  onRecorded?: (request: OciEmulatorRequest) => void;
  /** Every request answers as for a bucket that does not exist. */
  missingBucket?: boolean;
  /** Most items a list page holds. Default: 1000. */
  maxResults?: number;
  /**
   * When set, every request must carry a valid signature by a key this
   * returns for its `keyId`; others are answered 401 `NotAuthenticated`.
   */
  publicKeyFor?: (keyId: string) => KeyObject | undefined;
}

export interface OciEmulatorRequest {
  method: string;
  kind:
    | "namespace"
    | "bucket"
    | "list"
    | "media"
    | "metadata"
    | "upload"
    | "delete"
    | "copy"
    | "workRequest";
  /** The object name, or the list prefix for a list. */
  name: string;
  status: number;
  /** The `keyId` of a verified signature, when signatures are checked. */
  keyId?: string;
}

export interface OciEmulatorObject {
  body: Uint8Array;
  etag: number;
  /** Server-side modification time; a test may change it to backdate. */
  updated: Date;
  metadata?: Record<string, string>;
}

export interface OciEmulatorState {
  objects: Map<string, OciEmulatorObject>;
  requests: OciEmulatorRequest[];
  /** Mutable, so a test can change behaviour between calls. */
  options: OciEmulatorOptions;
}

function jsonError(status: number, code: string, message = code): Response {
  return new Response(JSON.stringify({ code, message }), {
    status,
    headers: {
      "content-type": "application/json",
      "opc-request-id": crypto.randomUUID(),
    },
  });
}

/** The ETag header value for an emulated object. */
export function emulatorEtag(o: OciEmulatorObject): string {
  return `etag-${o.etag}`;
}

function md5Base64(body: Uint8Array): string {
  return createHash("md5").update(body).digest("base64");
}

function objectHeaders(o: OciEmulatorObject): Headers {
  const headers = new Headers({
    "etag": emulatorEtag(o),
    "content-length": String(o.body.length),
    "content-md5": md5Base64(o.body),
    "last-modified": o.updated.toUTCString(),
    "opc-request-id": crypto.randomUUID(),
  });
  for (const [k, v] of Object.entries(o.metadata ?? {})) {
    headers.set(`opc-meta-${k}`, v);
  }
  return headers;
}

function summary(name: string, o: OciEmulatorObject) {
  return {
    name,
    size: o.body.length,
    etag: emulatorEtag(o),
    md5: md5Base64(o.body),
    timeModified: o.updated.toISOString(),
  };
}

/** Builds the request handler; the state is live and inspectable. */
export function createOciEmulatorHandler(
  options: OciEmulatorOptions = {},
): { handler: (req: Request) => Promise<Response>; state: OciEmulatorState } {
  const state: OciEmulatorState = { objects: new Map(), requests: [], options };
  let nextEtag = 1000;
  /** Copy work requests, done once polled `copyPolls` times (default 1). */
  const workRequests = new Map<string, { polls: number }>();

  /** Does `if-match` / `if-none-match` hold for the current object? */
  const holds = (current: OciEmulatorObject | undefined, req: Request) => {
    const ifMatch = req.headers.get("if-match");
    const ifNoneMatch = req.headers.get("if-none-match");
    if (ifNoneMatch === "*" && current !== undefined) return false;
    if (ifMatch !== null) {
      return current !== undefined && emulatorEtag(current) === ifMatch;
    }
    return true;
  };

  const bucketMissing = (method: string) =>
    method === "HEAD"
      ? new Response(null, { status: 404 })
      : jsonError(404, "BucketNotFound");

  const respond = async (
    req: Request,
    url: URL,
    record: (kind: OciEmulatorRequest["kind"], name: string) => void,
  ): Promise<Response> => {
    const raw = url.pathname;
    const object = raw.match(/^\/n\/([^/]+)\/b\/([^/]+)\/o\/([^/]+)$/);
    const list = raw.match(/^\/n\/([^/]+)\/b\/([^/]+)\/o$/);
    const bucket = raw.match(/^\/n\/([^/]+)\/b\/([^/]+)\/?$/);
    const copy = raw.match(/^\/n\/([^/]+)\/b\/([^/]+)\/actions\/copyObject$/);
    const workRequest = raw.match(/^\/workRequests\/([^/]+)(\/errors)?$/);

    if (copy && req.method === "POST") {
      const spec = await req.json() as {
        sourceObjectName: string;
        destinationRegion: string;
        destinationObjectName: string;
      };
      record("copy", spec.destinationObjectName);
      if (state.options.missingBucket) return bucketMissing("POST");
      const source = state.objects.get(spec.sourceObjectName);
      if (!source) return jsonError(404, "ObjectNotFound");
      if (!spec.destinationRegion) return jsonError(400, "InvalidParameter");
      const id = crypto.randomUUID();
      workRequests.set(id, { polls: 0 });
      // OCI copies asynchronously; the emulator copies at once and reports
      // the work request done after it has been polled.
      state.objects.set(spec.destinationObjectName, {
        body: source.body.slice(),
        etag: nextEtag++,
        updated: new Date(),
        ...(source.metadata ? { metadata: { ...source.metadata } } : {}),
      });
      return new Response(null, {
        status: 202,
        headers: { "opc-work-request-id": id },
      });
    }

    if (workRequest && req.method === "GET") {
      const wr = workRequests.get(workRequest[1]);
      record("workRequest", workRequest[1]);
      if (!wr) return jsonError(404, "NotFound");
      const failed = state.options.copyFails;
      if (workRequest[2]) {
        return Response.json(
          failed ? [{ code: "CopyFailed", message: failed }] : [],
        );
      }
      wr.polls++;
      const status = failed
        ? "FAILED"
        : wr.polls > (state.options.copyPolls ?? 1)
        ? "COMPLETED"
        : "IN_PROGRESS";
      return Response.json({ id: workRequest[1], status });
    }

    if (raw === "/n/" && req.method === "GET") {
      record("namespace", "");
      return Response.json(EMULATOR_NAMESPACE);
    }

    if (object) {
      const name = decodeURIComponent(object[3]);
      const kind = req.method === "DELETE"
        ? "delete"
        : req.method === "PUT"
        ? "upload"
        : req.method === "HEAD"
        ? "metadata"
        : "media";
      record(kind, name);
      if (state.options.missingBucket) return bucketMissing(req.method);
      const override = state.options.respondTo?.(req.method, name, req);
      if (override) return override;
      const current = state.objects.get(name);

      if (req.method === "PUT") {
        // A body that ends early commits nothing, as OCI does with a
        // PutObject it never received whole.
        let body: Uint8Array;
        try {
          body = new Uint8Array(await req.arrayBuffer());
        } catch {
          return new Response(null, { status: 499 });
        }
        if (req.signal.aborted) return new Response(null, { status: 499 });
        const md5 = req.headers.get("content-md5");
        if (md5 !== null && md5 !== md5Base64(body)) {
          return jsonError(400, "InvalidContentMD5");
        }
        if (!holds(state.objects.get(name), req)) {
          return jsonError(
            412,
            req.headers.has("if-match") ? "IfMatchFailed" : "IfNoneMatchFailed",
          );
        }
        const metadata: Record<string, string> = {};
        for (const [k, v] of req.headers) {
          if (k.startsWith("opc-meta-")) {
            metadata[k.slice("opc-meta-".length)] = v;
          }
        }
        const o: OciEmulatorObject = {
          body,
          etag: nextEtag++,
          updated: new Date(),
          ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
        };
        state.objects.set(name, o);
        return new Response(null, {
          status: 200,
          headers: {
            "etag": emulatorEtag(o),
            "opc-content-md5": md5Base64(body),
            "last-modified": o.updated.toUTCString(),
            "opc-request-id": crypto.randomUUID(),
          },
        });
      }

      if (req.method === "DELETE") {
        if (!current) return jsonError(404, "ObjectNotFound");
        if (!holds(current, req)) return jsonError(412, "IfMatchFailed");
        state.objects.delete(name);
        return new Response(null, { status: 204 });
      }

      if (req.method === "HEAD") {
        if (!current) return new Response(null, { status: 404 });
        return new Response(null, {
          status: 200,
          headers: objectHeaders(current),
        });
      }

      if (req.method === "GET") {
        if (!current) return jsonError(404, "ObjectNotFound");
        return new Response(current.body.slice().buffer, {
          status: 200,
          headers: objectHeaders(current),
        });
      }
    }

    if (list && req.method === "GET") {
      const prefix = url.searchParams.get("prefix") ?? "";
      record("list", prefix);
      if (state.options.missingBucket) return bucketMissing("GET");
      // `start` is inclusive: the first name of this page.
      const start = url.searchParams.get("start") ?? "";
      const max = Math.min(
        Number(url.searchParams.get("limit") ?? "1000") || 1000,
        state.options.maxResults ?? 1000,
      );
      const delimiter = url.searchParams.get("delimiter");
      if (delimiter) {
        // Directories (`prefixes`) and the objects directly under the
        // prefix, merged in name order and paged together.
        const items = new Map<string, "dir" | "key">();
        for (const k of state.objects.keys()) {
          if (!k.startsWith(prefix)) continue;
          const at = k.indexOf(delimiter, prefix.length);
          if (at >= 0) items.set(k.slice(0, at + delimiter.length), "dir");
          else items.set(k, "key");
        }
        const ordered = [...items.entries()]
          .filter(([k]) => k >= start)
          .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
        const pageItems = ordered.slice(0, max);
        const prefixes = pageItems.filter(([, kind]) => kind === "dir").map((
          [k],
        ) => k);
        const objects = pageItems.filter(([, kind]) => kind === "key");
        return Response.json({
          objects: objects.map(([k]) => summary(k, state.objects.get(k)!)),
          prefixes,
          ...(ordered.length > pageItems.length
            ? { nextStartWith: ordered[pageItems.length][0] }
            : {}),
        });
      }
      const all = [...state.objects.entries()]
        .filter(([k]) => k.startsWith(prefix) && k >= start)
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
      const page = all.slice(0, max);
      return Response.json({
        objects: page.map(([k, o]) => summary(k, o)),
        ...(all.length > page.length
          ? { nextStartWith: all[page.length][0] }
          : {}),
      });
    }

    if (bucket && req.method === "HEAD") {
      record("bucket", "");
      if (state.options.missingBucket) return bucketMissing("HEAD");
      return new Response(null, {
        status: 200,
        headers: { etag: "bucket-etag" },
      });
    }

    return jsonError(405, "MethodNotAllowed");
  };

  const handler = async (req: Request): Promise<Response> => {
    const url = new URL(req.url);
    let keyId: string | undefined;
    if (state.options.publicKeyFor) {
      const verified = verifySignedRequest(
        req.method,
        url,
        req.headers,
        state.options.publicKeyFor,
      );
      if (verified === null) {
        await req.body?.cancel().catch(() => {});
        return jsonError(401, "NotAuthenticated");
      }
      keyId = verified;
    }
    let entry: OciEmulatorRequest | undefined;
    const response = await respond(req, url, (kind, name) => {
      entry = {
        method: req.method,
        kind,
        name,
        status: 0,
        ...(keyId ? { keyId } : {}),
      };
    });
    if (entry) {
      entry.status = response.status;
      state.requests.push(entry);
      state.options.onRecorded?.(entry);
    }
    return response;
  };

  return { handler, state };
}

/** An unsigned client for an emulator at `endpoint` (tests only). */
export function emulatorClient(
  endpoint: string,
  extra: { prefix?: string; bucket?: string } = {},
): OciClient {
  return new OciClient({
    bucket: extra.bucket ?? EMULATOR_BUCKET,
    prefix: extra.prefix,
    endpoint,
    namespace: EMULATOR_NAMESPACE,
  }, null);
}

/**
 * Runs `fn` with an `OciClient` wired to a fresh emulator. The client sends
 * unsigned requests. `fn` also gets the endpoint, for a test that needs a
 * client or provider of its own.
 */
export async function withOciEmulator(
  options: OciEmulatorOptions,
  fn: (
    oci: OciClient,
    state: OciEmulatorState,
    endpoint: string,
  ) => Promise<void>,
): Promise<void> {
  const { handler, state } = createOciEmulatorHandler(options);
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen() {} },
    handler,
  );
  const { port } = server.addr as Deno.NetAddr;
  try {
    const endpoint = `http://127.0.0.1:${port}`;
    await fn(emulatorClient(endpoint), state, endpoint);
  } finally {
    await server.shutdown();
  }
}

/**
 * Bytes a stalling relay forwards before it stops: enough for the request
 * headers, far short of a 16 MiB chunk.
 */
export const RELAY_FORWARD_BYTES = 256 * 1024;

/** A TCP relay in front of an emulator; see `startStallingRelay`. */
export interface StallingRelay {
  /** Base URL to send requests through the relay. */
  endpoint: string;
  /**
   * Resolves once the relay has forwarded its limit. Rejects if that takes
   * longer than 30 s, so a client that never sends its body fails the test
   * instead of hanging it.
   */
  stalled: Promise<void>;
  /** Closes every socket and waits for the relay to wind down. */
  close(): Promise<void>;
}

/**
 * Starts a TCP relay to `target` that forwards the first `limit` bytes a
 * client sends and drops the rest, passing every response byte back. When
 * the client disconnects, the relay closes its connection to the target, so
 * the target sees a request body that ends early. A test that aborts after
 * `stalled` thereby aborts mid-upload for certain: the target never receives
 * the body whole, however much of it the loopback had already buffered.
 */
export function startStallingRelay(
  target: string,
  limit = RELAY_FORWARD_BYTES,
): StallingRelay {
  const { hostname, port } = new URL(target);
  const listener = Deno.listen({ hostname: "127.0.0.1", port: 0 });
  const open = new Set<Deno.Conn>();
  const relays: Promise<void>[] = [];
  const shut = (conn: Deno.Conn) => {
    if (!open.delete(conn)) return;
    try {
      conn.close();
    } catch {
      // Already closed by the peer.
    }
  };
  const writeAll = async (conn: Deno.Conn, bytes: Uint8Array) => {
    for (let at = 0; at < bytes.length;) {
      at += await conn.write(bytes.subarray(at));
    }
  };

  let markStalled!: () => void;
  let timeout!: (error: Error) => void;
  const stalled = new Promise<void>((resolve, reject) => {
    markStalled = resolve;
    timeout = reject;
  });
  const deadline = setTimeout(
    () => timeout(new Error(`relay never forwarded ${limit} bytes`)),
    30_000,
  );
  stalled.then(() => clearTimeout(deadline), () => {});

  const relay = async (client: Deno.Conn) => {
    let upstream: Deno.Conn;
    try {
      upstream = await Deno.connect({ hostname, port: Number(port) });
    } catch {
      shut(client);
      return;
    }
    open.add(upstream);
    const forward = async () => {
      const buf = new Uint8Array(64 * 1024);
      let sent = 0;
      try {
        for (let n; (n = await client.read(buf)) !== null;) {
          if (sent >= limit) continue;
          const take = Math.min(n, limit - sent);
          await writeAll(upstream, buf.subarray(0, take));
          sent += take;
          if (sent >= limit) markStalled();
        }
      } catch {
        // The client reset the connection.
      }
      shut(upstream);
    };
    const back = async () => {
      const buf = new Uint8Array(64 * 1024);
      try {
        for (let n; (n = await upstream.read(buf)) !== null;) {
          await writeAll(client, buf.subarray(0, n));
        }
      } catch {
        // Either side went away.
      }
      shut(client);
    };
    await Promise.all([forward(), back()]);
  };

  const accepting = (async () => {
    try {
      for await (const client of listener) {
        open.add(client);
        relays.push(relay(client));
      }
    } catch {
      // The listener was closed.
    }
  })();

  return {
    endpoint: `http://127.0.0.1:${(listener.addr as Deno.NetAddr).port}`,
    stalled,
    close: async () => {
      clearTimeout(deadline);
      listener.close();
      for (const conn of [...open]) shut(conn);
      await accepting;
      await Promise.all(relays);
    },
  };
}

/** A TCP relay in front of an emulator; see `startThrottlingRelay`. */
export interface ThrottlingRelay {
  /** Base URL to send requests through the relay. */
  endpoint: string;
  /** Closes every socket and waits for the relay to wind down. */
  close(): Promise<void>;
}

/**
 * Starts a TCP relay to `target` that forwards what a client sends at no
 * more than `bytesPerSec`, and passes every response byte back at full speed:
 * a slow upload link. The client's writes back up behind the relay, so an
 * upload of N bytes takes about N / `bytesPerSec` seconds end to end.
 */
export function startThrottlingRelay(
  target: string,
  bytesPerSec: number,
): ThrottlingRelay {
  const { hostname, port } = new URL(target);
  const listener = Deno.listen({ hostname: "127.0.0.1", port: 0 });
  const open = new Set<Deno.Conn>();
  const relays: Promise<void>[] = [];
  const shut = (conn: Deno.Conn) => {
    if (!open.delete(conn)) return;
    try {
      conn.close();
    } catch {
      // Already closed by the peer.
    }
  };
  const writeAll = async (conn: Deno.Conn, bytes: Uint8Array) => {
    for (let at = 0; at < bytes.length;) {
      at += await conn.write(bytes.subarray(at));
    }
  };

  const relay = async (client: Deno.Conn) => {
    let upstream: Deno.Conn;
    try {
      upstream = await Deno.connect({ hostname, port: Number(port) });
    } catch {
      shut(client);
      return;
    }
    open.add(upstream);
    const forward = async () => {
      // Small reads keep the pace even: after each read the relay waits
      // until those bytes are due at `bytesPerSec`. The schedule restarts
      // after an idle spell, so a kept-alive connection earns no burst.
      const buf = new Uint8Array(16 * 1024);
      let due = performance.now();
      try {
        for (let n; (n = await client.read(buf)) !== null;) {
          await writeAll(upstream, buf.subarray(0, n));
          due = Math.max(due, performance.now()) + n * 1000 / bytesPerSec;
          const wait = due - performance.now();
          if (wait > 0) await new Promise((r) => setTimeout(r, wait));
        }
      } catch {
        // The client reset the connection.
      }
      shut(upstream);
    };
    const back = async () => {
      const buf = new Uint8Array(64 * 1024);
      try {
        for (let n; (n = await upstream.read(buf)) !== null;) {
          await writeAll(client, buf.subarray(0, n));
        }
      } catch {
        // Either side went away.
      }
      shut(client);
    };
    await Promise.all([forward(), back()]);
  };

  const accepting = (async () => {
    try {
      for await (const client of listener) {
        open.add(client);
        relays.push(relay(client));
      }
    } catch {
      // The listener was closed.
    }
  })();

  return {
    endpoint: `http://127.0.0.1:${(listener.addr as Deno.NetAddr).port}`,
    close: async () => {
      listener.close();
      for (const conn of [...open]) shut(conn);
      await accepting;
      await Promise.all(relays);
    },
  };
}

/**
 * Settles as `promise` does, or rejects with `message` after `ms`, so a test
 * waiting on an emulator event fails instead of hanging.
 */
export async function within<T>(
  promise: Promise<T>,
  ms: number,
  message: string,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
