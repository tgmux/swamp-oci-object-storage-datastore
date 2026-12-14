// Copyright (C) 2026 System Initiative, Inc.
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
// Modified by dodgy-cloud: rewritten for the OCI Object Storage native API
// (from the GCS client of @swamp/gcs-datastore).

import { SpanStatusCode } from "npm:@opentelemetry/api@1.9.0";
import { createHash } from "node:crypto";
import { Attr, getTracer } from "./tracing.ts";
import {
  credentialSourceFor,
  type OciAuthSettings,
  OciCredentialError,
  type OciCredentialSource,
  raceSignal,
  signRequest,
} from "./oci_auth.ts";

/**
 * Thin OCI Object Storage client over the native REST API with fetch().
 *
 * Requests go to `https://objectstorage.<region>.<realm domain>` (or the
 * configured `endpoint`) under `/n/<namespace>/b/<bucket>/o/<object>`, and
 * are signed by the credential source in `oci_auth.ts`. The namespace is
 * read once from `GET /n/` when the config does not name it.
 *
 * Object versions are fenced on the ETag OCI returns for every write: a
 * create-only write sends `if-none-match: *`, a compare-and-swap sends
 * `if-match: <etag>`, and OCI answers 412 when the precondition fails.
 * The rest of the datastore calls that ETag the object's `etag`.
 */

export interface OciClientConfig extends OciAuthSettings {
  bucket: string;
  prefix?: string;
  /** Object Storage namespace; read from `GET /n/` when absent. */
  namespace?: string;
  /** Region; defaults to the credential source's (profile, instance). */
  region?: string;
  /** Endpoint URL, overriding the one built from the region. */
  endpoint?: string;
  /**
   * Per-request timeout in milliseconds. Defaults to 30s. Every fetch
   * call is guarded by `AbortSignal.timeout(defaultRequestTimeoutMs)`,
   * composed with any caller-supplied signal; a `putObject` with
   * `timeoutScalesWithBody` adds its body's size on top (see
   * {@link scaledTimeoutMs}).
   */
  defaultRequestTimeoutMs?: number;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

/**
 * The slowest link a size-scaled upload is given time for: swamp's own floor
 * for serve requests. A 16 MiB chunk gets 64 s on top of the flat timeout.
 */
export const UPLOAD_FLOOR_BYTES_PER_SEC = 256 * 1024;

/**
 * A deadline for sending `bytes`: the flat request timeout plus the time the
 * body takes at {@link UPLOAD_FLOOR_BYTES_PER_SEC}.
 */
export function scaledTimeoutMs(baseMs: number, bytes: number): number {
  return baseMs + Math.ceil(bytes * 1000 / UPLOAD_FLOOR_BYTES_PER_SEC);
}

/** Options for {@link OciClient.putObject}. */
export interface PutObjectOptions {
  /**
   * Add the body's size at {@link UPLOAD_FLOOR_BYTES_PER_SEC} to the request
   * timeout, so a large body on a slow link can finish. Off by default.
   */
  timeoutScalesWithBody?: boolean;
  /** Stored as `opc-meta-*` user metadata. */
  metadata?: Record<string, string>;
}

/** How long a server-side copy may take before `copyObject` gives up. */
export const COPY_WORK_REQUEST_TIMEOUT_MS = 15 * 60_000;
const COPY_POLL_MIN_MS = 200;
const COPY_POLL_MAX_MS = 5_000;

/**
 * Overall timeout for loading credentials: config and key files, or the
 * instance metadata service and the auth service's token exchange.
 */
export const CREDENTIAL_PREFLIGHT_TIMEOUT_MS = 15_000;

/** Result of an object write: the new object's ETag. */
export interface OciWriteResult {
  etag: string;
}

/** Result of an object metadata query. */
export interface OciObjectMetadata {
  exists: boolean;
  size?: number;
  updated?: Date;
  etag?: string;
  /** `opc-meta-*` user metadata, keys lowercased without the prefix. */
  metadata?: Record<string, string>;
  /** base64 MD5 of the bytes; absent for multipart objects */
  md5Hash?: string;
}

export interface OciListEntry {
  key: string;
  size: number;
  etag?: string;
  updated?: Date;
  /** base64 MD5 of the bytes; absent for multipart objects */
  md5Hash?: string;
}

export interface OciListResult {
  entries: OciListEntry[];
  truncated: boolean;
  pageToken?: string;
}

/** Error thrown when an `if-match` / `if-none-match` precondition fails (412). */
export class PreconditionFailedError extends Error {
  override readonly name = "PreconditionFailedError";
}

/** Error thrown when an object is not found (404 `ObjectNotFound`). */
export class NotFoundError extends Error {
  override readonly name = "NotFoundError";
}

/**
 * Settles a 404 for `key`. A HEAD answers 404 without a body, so it cannot
 * say whether the object, the bucket or the permission to see it is
 * missing. A listing answers 200 only for a bucket that exists and that the
 * caller may read. Resolves when the bucket is there, so the object is
 * missing; otherwise rejects, a failure of the listing rethrown as it is so
 * a caller still sees an abort, a timeout or the HTTP status.
 */
export async function confirmOciKeyMissing(
  oci: OciClient,
  key: string,
  cause: unknown,
  signal?: AbortSignal,
): Promise<void> {
  try {
    await oci.listObjects(key, undefined, signal);
  } catch (error) {
    if (!(error instanceof NotFoundError)) throw error;
    throw new Error(
      `OCI answered 404 for ${JSON.stringify(key)}, but the bucket could not ` +
        `be confirmed, so the object is not known to be missing`,
      { cause },
    );
  }
}

/**
 * True when an error means "the ETag precondition was not met".
 *
 * OCI answers 412 when `if-match` / `if-none-match` fails. A conditional
 * write can also meet 409 (`ConcurrentObjectUpdate`: another write to the
 * same object is in flight); for a create-only or compare-and-swap write that
 * other write is the one to defer to, so it counts as refused, as the GCS
 * datastore this was ported from treats 409. Any other 409 code (a
 * retention rule, a read-only bucket) is a real error and is thrown. Only
 * `putObjectConditional` and `putObjectCas` consult this.
 */
export function isPreconditionFailure(err: unknown): boolean {
  return err instanceof PreconditionFailedError ||
    (err instanceof OciOperationError && err.httpStatusCode === 409 &&
      (err.code === undefined || err.code === "ConcurrentObjectUpdate"));
}

/** Max bytes of response body displayed in the error preview string. */
const ERROR_BODY_PREVIEW_BYTES = 256;

/**
 * Hard cap on how many bytes we read from an error response body before
 * abandoning the stream. OCI error bodies are small JSON objects; this
 * protects against a buggy endpoint returning a huge body.
 */
const MAX_ERROR_BODY_BYTES = 64 * 1024;

/**
 * Attempts a write makes when OCI answers 409 `ConcurrentObjectUpdate`:
 * another write to the same object is still in flight. The next attempt
 * meets that write's outcome (412 for a conditional write it beat).
 */
const CONCURRENT_UPDATE_ATTEMPTS = 5;
const CONCURRENT_UPDATE_BASE_DELAY_MS = 100;

/**
 * Error thrown by `OciClient` operations for the general non-2xx case.
 *
 * - `httpStatusCode` — `null` for transport-level failures (connection
 *   reset, DNS, TLS handshake). The `isRetryableError` predicate in the
 *   cache-sync layer treats null as transient.
 * - `code` — OCI's error code from the JSON body (e.g. `"BucketNotFound"`,
 *   `"NotAuthenticated"`, `"TooManyRequests"`).
 * - `bodyPreview` — first 256 bytes of the response body, UTF-8 decoded.
 * - `requestId` — the `opc-request-id` response header: quote it to
 *   Oracle support to trace the request.
 */
export class OciOperationError extends Error {
  override readonly name: string;
  readonly httpStatusCode: number | null;
  /** Mirror of `httpStatusCode` that swamp's retry check reads. */
  readonly status: number | undefined;
  readonly code: string | undefined;
  readonly bodyPreview: string | undefined;
  readonly requestId: string | undefined;

  constructor(
    message: string,
    opts: {
      name: string;
      httpStatusCode: number | null;
      code: string | undefined;
      bodyPreview: string | undefined;
      requestId: string | undefined;
      cause?: unknown;
    },
  ) {
    super(
      message,
      opts.cause !== undefined ? { cause: opts.cause } : undefined,
    );
    this.name = opts.name;
    this.httpStatusCode = opts.httpStatusCode;
    this.status = opts.httpStatusCode ?? undefined;
    this.code = opts.code;
    this.bodyPreview = opts.bodyPreview;
    this.requestId = opts.requestId;
  }
}

/**
 * Classification of credential failures OCI surfaces: a token or session
 * that expired, a signature OCI rejected, or anything else.
 */
export type OciCredentialErrorKind =
  | "session-expired"
  | "credentials-rejected"
  | "other";

/**
 * Classify an error by its `causeName` and HTTP `status`. Pure, for tests.
 * OCI answers 401 to a signature it rejects; a 404
 * `NotAuthorizedOrNotFound` is a missing policy, handled separately.
 */
export function classifyOciCredentialError(
  causeName: string | undefined,
  status: number | undefined | null,
): OciCredentialErrorKind {
  if (causeName === "CredentialsProviderError") return "session-expired";
  if (status === 401 || status === 403) return "credentials-rejected";
  return "other";
}

/** Hint shown for a 404 that may be a missing bucket or a missing policy. */
const NOT_AUTHORIZED_HINT =
  "Either the bucket or namespace does not exist, or the credentials are " +
  "not allowed to see it: OCI answers 404 NotAuthorizedOrNotFound for both. " +
  "The datastore needs a policy such as 'Allow group <group> to manage " +
  "objects in compartment <compartment> where target.bucket.name=" +
  "'<bucket>'' and 'Allow group <group> to read buckets in compartment " +
  "<compartment>'.";

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

async function readCappedBody(
  response: Response,
  max: number,
): Promise<{ bytes: Uint8Array; truncated: boolean }> {
  const reader = response.body?.getReader();
  if (!reader) return { bytes: new Uint8Array(0), truncated: false };

  const chunks: Uint8Array[] = [];
  let total = 0;
  let truncated = false;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    const remaining = max - total;
    if (value.length > remaining) {
      chunks.push(value.subarray(0, remaining));
      total = max;
      truncated = true;
      try {
        await reader.cancel();
      } catch {
        // best-effort; body stream may already be closing
      }
      break;
    }
    chunks.push(value);
    total += value.length;
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return { bytes, truncated };
}

function decodePreview(
  bytes: Uint8Array,
  max: number,
  streamTruncated: boolean,
): string {
  const overflow = bytes.length > max;
  const slice = overflow ? bytes.subarray(0, max) : bytes;
  const text = new TextDecoder("utf-8", { fatal: false }).decode(slice);
  if (overflow) return `${text}…(${bytes.length - max}+ more bytes)`;
  if (streamTruncated) return `${text}…(stream exceeded cap)`;
  return text;
}

/** OCI's error envelope is `{"code": "...", "message": "..."}`. */
function extractErrorCode(text: string): string | undefined {
  try {
    const code = JSON.parse(text)?.code;
    return typeof code === "string" && code.length > 0 ? code : undefined;
  } catch {
    return undefined;
  }
}

function composeSignal(
  userSignal: AbortSignal | undefined,
  timeoutMs: number,
): AbortSignal {
  const timeout = AbortSignal.timeout(timeoutMs);
  if (!userSignal) return timeout;
  return AbortSignal.any([userSignal, timeout]);
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal!.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Percent-encodes an object name for a path segment, `/` included. The URL
 * parser removes `.` and `..` segments even when percent-encoded, so those
 * names (and the empty name) would address the bucket or the object list
 * instead: they are refused.
 */
function encodeObjectName(name: string): string {
  if (name === "" || name === "." || name === "..") {
    throw new OciOperationError(
      `Invalid OCI object name ${JSON.stringify(name)}`,
      {
        name: "InvalidObjectName",
        httpStatusCode: null,
        code: undefined,
        bodyPreview: undefined,
        requestId: undefined,
      },
    );
  }
  return encodeURIComponent(name);
}

/**
 * Realm domains of regions outside the commercial realm (oc1). Any other
 * realm needs `endpoint` in the datastore config.
 */
const REALM_DOMAINS: Record<string, string> = {
  "us-langley-1": "oraclegovcloud.com",
  "us-luke-1": "oraclegovcloud.com",
  "us-gov-ashburn-1": "oraclegovcloud.com",
  "us-gov-chicago-1": "oraclegovcloud.com",
  "us-gov-phoenix-1": "oraclegovcloud.com",
  "uk-gov-london-1": "oraclegovcloud.uk",
  "uk-gov-cardiff-1": "oraclegovcloud.uk",
  "ap-chiyoda-1": "oraclecloud8.com",
  "ap-ibaraki-1": "oraclecloud8.com",
  "eu-frankfurt-2": "oraclecloud.eu",
  "eu-madrid-2": "oraclecloud.eu",
};

/** A region identifier, e.g. `eu-frankfurt-1` or `us-gov-ashburn-1`. */
export const OCI_REGION_RE = /^[a-z]{2}(-[a-z]+)+-[0-9]+$/;

function parseDate(value: string | null | undefined): Date | undefined {
  if (!value) return undefined;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/** A base64 MD5, or undefined for a multipart digest (`<md5>-<parts>`). */
function singlePartMd5(value: string | null | undefined): string | undefined {
  if (!value || value.includes("-")) return undefined;
  return value;
}

// ---------------------------------------------------------------------------
// Namespace discovery
// ---------------------------------------------------------------------------

/** Namespaces read from `GET /n/`, per endpoint and credential. */
const namespaceCache = new Map<string, Promise<string>>();

/** Forget discovered namespaces (tests). */
export function clearNamespaceCache(): void {
  namespaceCache.clear();
}

// ---------------------------------------------------------------------------
// OCI Client
// ---------------------------------------------------------------------------

interface RequestSpec {
  op: string;
  method: "GET" | "HEAD" | "PUT" | "POST" | "DELETE";
  /** Path below `/n/<namespace>/b/<bucket>`, or an absolute API path. */
  path: string;
  /** True when `path` is already absolute (namespace discovery). */
  absolutePath?: boolean;
  query?: Record<string, string | undefined>;
  headers?: Record<string, string>;
  body?: Uint8Array;
  key?: string;
  timeoutMs?: number;
}

/**
 * OCI Object Storage client. `credentials` is null only in tests, where an
 * emulator answers unsigned requests.
 */
export class OciClient {
  readonly bucket: string;
  private readonly prefix: string;
  private readonly config: OciClientConfig;
  private readonly credentials: OciCredentialSource | null;
  private readonly defaultRequestTimeoutMs: number;
  private resolvedBase?: Promise<string>;
  private resolvedNamespace?: Promise<string>;

  constructor(
    config: OciClientConfig,
    credentials?: OciCredentialSource | null,
  ) {
    this.config = config;
    this.bucket = config.bucket;
    this.prefix = config.prefix ?? "";
    const envTimeout = OciClient.parseEnvTimeout();
    this.defaultRequestTimeoutMs = envTimeout ??
      config.defaultRequestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    this.credentials = credentials === undefined
      ? credentialSourceFor(config)
      : credentials;
  }

  private static parseEnvTimeout(): number | undefined {
    try {
      const v = Deno.env.get("SWAMP_OCI_REQUEST_TIMEOUT_MS");
      if (!v) return undefined;
      const n = Number(v);
      if (!Number.isFinite(n) || n < 1000 || n > 600_000) return undefined;
      return n;
    } catch {
      return undefined;
    }
  }

  private fullKey(key: string): string {
    return this.prefix ? `${this.prefix}/${key}` : key;
  }

  /** The endpoint base URL, from the config or the credential's region. */
  private baseUrl(signal?: AbortSignal): Promise<string> {
    if (this.config.endpoint) {
      return Promise.resolve(this.config.endpoint.replace(/\/+$/, ""));
    }
    this.resolvedBase ??= (async () => {
      const location = this.credentials
        ? await this.credentials.location()
        : {};
      const region = this.config.region ?? location.region;
      if (!region) {
        throw new OciOperationError(
          "No OCI region: set region in the datastore config, the region " +
            "of the OCI config profile, or OCI_CLI_REGION",
          {
            name: "ConfigurationError",
            httpStatusCode: null,
            code: undefined,
            bodyPreview: undefined,
            requestId: undefined,
          },
        );
      }
      if (!OCI_REGION_RE.test(region)) {
        throw new OciOperationError(
          `"${region}" is not an OCI region identifier (e.g. ` +
            `eu-frankfurt-1); short codes such as "fra" are not accepted`,
          {
            name: "ConfigurationError",
            httpStatusCode: null,
            code: undefined,
            bodyPreview: undefined,
            requestId: undefined,
          },
        );
      }
      return `https://objectstorage.${region}.${
        location.realmDomain ?? REALM_DOMAINS[region] ?? "oraclecloud.com"
      }`;
    })();
    this.resolvedBase.catch(() => {
      this.resolvedBase = undefined;
    });
    // Shared by concurrent requests: each waits on its own signal only.
    return raceSignal(this.resolvedBase, signal);
  }

  /** The Object Storage namespace, from the config or `GET /n/`. */
  namespace(signal?: AbortSignal): Promise<string> {
    if (this.config.namespace) return Promise.resolve(this.config.namespace);
    this.resolvedNamespace ??= (async () => {
      const base = await this.baseUrl();
      const cacheKey = `${base}\0${this.credentials?.authType ?? "none"}\0${
        this.config.configFile ?? ""
      }\0${this.config.profile ?? ""}`;
      let pending = namespaceCache.get(cacheKey);
      if (!pending) {
        pending = (async () => {
          // No caller signal: other clients may wait on this lookup too.
          const resp = await this.send({
            op: "getNamespace",
            method: "GET",
            path: "/n/",
            absolutePath: true,
          }, undefined);
          const value = await resp.json();
          if (typeof value !== "string" || value === "") {
            throw new Error(
              `OCI GET /n/ returned no namespace: ${JSON.stringify(value)}`,
            );
          }
          return value;
        })();
        pending.catch(() => namespaceCache.delete(cacheKey));
        namespaceCache.set(cacheKey, pending);
      }
      return await pending;
    })();
    this.resolvedNamespace.catch(() => {
      this.resolvedNamespace = undefined;
    });
    return raceSignal(this.resolvedNamespace, signal);
  }

  private async url(spec: RequestSpec, signal?: AbortSignal): Promise<URL> {
    const base = await this.baseUrl(signal);
    let path = spec.path;
    if (!spec.absolutePath) {
      const ns = await this.namespace(signal);
      path = `/n/${encodeURIComponent(ns)}/b/${
        encodeURIComponent(this.bucket)
      }${spec.path}`;
    }
    const query = Object.entries(spec.query ?? {})
      .filter((e): e is [string, string] => e[1] !== undefined)
      .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
      .join("&");
    return new URL(`${base}${path}${query ? `?${query}` : ""}`);
  }

  /**
   * Bounded credential preflight: loads the signing identity (reading the
   * config and key files, or fetching an instance principal token) within
   * {@link CREDENTIAL_PREFLIGHT_TIMEOUT_MS}, so a broken setup fails before
   * the first real operation with the loader's own message.
   */
  async preflightCredentials(signal?: AbortSignal): Promise<void> {
    const credentials = this.credentials;
    if (!credentials) return;
    return await getTracer().startActiveSpan(
      "OCI preflightCredentials",
      async (span) => {
        span.setAttributes({
          [Attr.RPC_SYSTEM]: "oci-api",
          [Attr.RPC_SERVICE]: "ObjectStorage",
          [Attr.RPC_METHOD]: "preflightCredentials",
          [Attr.OCI_BUCKET]: this.bucket,
        });
        const controller = new AbortController();
        const onAbort = () => controller.abort(signal?.reason);
        signal?.addEventListener("abort", onAbort, { once: true });
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          if (signal?.aborted) {
            throw new OciOperationError("OCI credential preflight aborted", {
              name: "AbortError",
              httpStatusCode: null,
              code: undefined,
              bodyPreview: undefined,
              requestId: undefined,
              cause: signal.reason,
            });
          }
          const probe = credentials.identity(controller.signal);
          probe.catch(() => {});
          const timeout = new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              controller.abort();
              reject(
                new OciOperationError(
                  `OCI credential preflight timed out after ` +
                    `${CREDENTIAL_PREFLIGHT_TIMEOUT_MS}ms (auth ` +
                    `${credentials.authType})`,
                  {
                    name: "TimeoutError",
                    httpStatusCode: null,
                    code: undefined,
                    bodyPreview: undefined,
                    requestId: undefined,
                  },
                ),
              );
            }, CREDENTIAL_PREFLIGHT_TIMEOUT_MS);
          });
          const racers: Promise<unknown>[] = [probe, timeout];
          if (signal) {
            racers.push(
              new Promise<never>((_, reject) => {
                signal.addEventListener("abort", () => {
                  reject(
                    new OciOperationError("OCI credential preflight aborted", {
                      name: "AbortError",
                      httpStatusCode: null,
                      code: undefined,
                      bodyPreview: undefined,
                      requestId: undefined,
                      cause: signal.reason,
                    }),
                  );
                }, { once: true });
              }),
            );
          }
          await Promise.race(racers);
        } catch (err) {
          span.setStatus({ code: SpanStatusCode.ERROR });
          if (err instanceof Error) {
            span.recordException(err);
            span.setAttribute(Attr.ERROR_TYPE, err.name);
          }
          throw err;
        } finally {
          clearTimeout(timer);
          signal?.removeEventListener("abort", onAbort);
          span.end();
        }
      },
    );
  }

  /**
   * Signs and sends one request, then returns the response or throws a
   * typed error:
   *
   * - Abort / timeout / transport failure → `OciOperationError` with
   *   `httpStatusCode: null`; `name` distinguishes the cause.
   * - 2xx → the `Response` passes through for the caller to consume.
   * - 404 `ObjectNotFound` (or a 404 without a body, as HEAD answers) →
   *   `NotFoundError`. Other 404 codes (`BucketNotFound`,
   *   `NotAuthorizedOrNotFound`) stay `OciOperationError` with a hint.
   * - 412 → `PreconditionFailedError`.
   * - 401 → the credential source is refreshed and the request sent once
   *   more; a second 401 throws with the source's remediation hint.
   * - 409 `ConcurrentObjectUpdate` on an unconditional request → retried a
   *   few times with backoff.
   */
  private async send(
    spec: RequestSpec,
    userSignal: AbortSignal | undefined,
  ): Promise<Response> {
    let authRetried = false;
    for (let attempt = 1;; attempt++) {
      try {
        return await this.sendOnce(spec, userSignal);
      } catch (err) {
        if (
          err instanceof OciOperationError && err.httpStatusCode === 401 &&
          !authRetried && this.credentials
        ) {
          authRetried = true;
          this.credentials.invalidate();
          continue;
        }
        // A conditional write reads 409 as refused (isPreconditionFailure);
        // only unconditional writes wait out the other write.
        const conditional = spec.headers !== undefined &&
          ("if-match" in spec.headers || "if-none-match" in spec.headers);
        if (
          err instanceof OciOperationError && err.httpStatusCode === 409 &&
          err.code === "ConcurrentObjectUpdate" && !conditional &&
          attempt < CONCURRENT_UPDATE_ATTEMPTS
        ) {
          const delay = CONCURRENT_UPDATE_BASE_DELAY_MS * 2 ** (attempt - 1);
          await sleep(delay * (0.5 + Math.random()), userSignal);
          continue;
        }
        throw err;
      }
    }
  }

  private async sendOnce(
    spec: RequestSpec,
    userSignal: AbortSignal | undefined,
  ): Promise<Response> {
    const timeoutMs = spec.timeoutMs ?? this.defaultRequestTimeoutMs;
    return await getTracer().startActiveSpan(`OCI ${spec.op}`, async (span) => {
      span.setAttributes({
        [Attr.RPC_SYSTEM]: "oci-api",
        [Attr.RPC_SERVICE]: "ObjectStorage",
        [Attr.RPC_METHOD]: spec.op,
        [Attr.OCI_BUCKET]: this.bucket,
      });
      if (spec.key !== undefined) span.setAttribute(Attr.OCI_OBJECT, spec.key);
      try {
        const signal = composeSignal(userSignal, timeoutMs);
        let response: Response;
        let url: URL | undefined;
        try {
          url = await this.url(spec, signal);
          const headers = new Headers(spec.headers ?? {});
          headers.set("accept", "application/json");
          headers.set("opc-client-request-id", crypto.randomUUID());
          if (this.credentials) {
            const identity = await this.credentials.identity(signal);
            // Object uploads (PUT) are signed without their body, as OCI
            // specifies for PutObject; other bodies are signed.
            signRequest(spec.method, url, headers, identity, {
              body: spec.body,
              signBody: spec.body !== undefined && spec.method !== "PUT",
            });
          }
          response = await fetch(url, {
            method: spec.method,
            headers,
            body: spec.body as BodyInit | undefined,
            signal,
          });
        } catch (err) {
          if (err instanceof OciOperationError) throw err;
          const isErr = err instanceof Error;
          const name = isErr ? err.name : "Error";
          const message = isErr ? err.message : String(err);
          if (name === "CredentialsProviderError") {
            // A metadata or auth service blip: retryable (status null), the
            // loader's message kept. A setup problem is thrown as it is.
            if (err instanceof OciCredentialError && err.transient) {
              throw new OciOperationError(
                `OCI ${spec.op}: credentials unavailable — ${message}`,
                {
                  name: "CredentialsUnavailable",
                  httpStatusCode: null,
                  code: undefined,
                  bodyPreview: undefined,
                  requestId: undefined,
                  cause: err,
                },
              );
            }
            throw err;
          }
          if (name === "TimeoutError") {
            throw new OciOperationError(
              `OCI ${spec.op} timed out after ${timeoutMs}ms`,
              {
                name: "TimeoutError",
                httpStatusCode: null,
                code: undefined,
                bodyPreview: undefined,
                requestId: undefined,
                cause: err,
              },
            );
          }
          if (name === "AbortError") {
            throw new OciOperationError(`OCI ${spec.op} aborted`, {
              name: "AbortError",
              httpStatusCode: null,
              code: undefined,
              bodyPreview: undefined,
              requestId: undefined,
              cause: err,
            });
          }
          const hint = this.config.endpoint
            ? ""
            : ` (endpoint ${
              url?.host ?? "unresolved"
            }: for a region outside the commercial realm, set endpoint)`;
          throw new OciOperationError(
            `OCI ${spec.op} transport failure — ${message}${hint}`,
            {
              name,
              httpStatusCode: null,
              code: undefined,
              bodyPreview: undefined,
              requestId: undefined,
              cause: err,
            },
          );
        }

        const requestId = response.headers.get("opc-request-id") ?? undefined;
        if (requestId) span.setAttribute(Attr.OCI_REQUEST_ID, requestId);
        if (response.ok) {
          span.setAttribute(Attr.HTTP_RESPONSE_STATUS_CODE, response.status);
          return response;
        }

        if (response.status === 412) {
          await response.body?.cancel().catch(() => {});
          throw new PreconditionFailedError(
            `OCI ${spec.op} precondition failed (412)`,
          );
        }

        const { bytes, truncated } = await readCappedBody(
          response,
          MAX_ERROR_BODY_BYTES,
        );
        const bodyText = new TextDecoder("utf-8", { fatal: false }).decode(
          bytes,
        );
        const preview = decodePreview(
          bytes,
          ERROR_BODY_PREVIEW_BYTES,
          truncated,
        );
        const code = extractErrorCode(bodyText);

        if (
          response.status === 404 &&
          (code === undefined || code === "ObjectNotFound")
        ) {
          throw new NotFoundError(`OCI ${spec.op} not found (404)`);
        }

        const parts: string[] = [];
        if (response.status === 401) {
          parts.push(
            "Datastore credentials rejected by OCI:",
            this.credentials?.rejectedHint() ??
              "check the OCI config profile or principal, then retry.",
          );
        } else if (response.status === 403) {
          parts.push(
            "Datastore credentials rejected by OCI: the request was " +
              "authenticated but not allowed. Check the IAM policy for the " +
              "bucket, then retry.",
          );
        }
        parts.push(`OCI ${spec.op} failed`, `HTTP ${response.status}`);
        if (code) parts.push(code);
        if (response.status === 404) parts.push(`(${NOT_AUTHORIZED_HINT})`);
        if (preview) parts.push(`bodyPreview=${JSON.stringify(preview)}`);
        if (requestId) parts.push(`opc-request-id=${requestId}`);

        throw new OciOperationError(parts.join(" "), {
          name: "OciOperationError",
          httpStatusCode: response.status,
          code,
          bodyPreview: preview,
          requestId,
        });
      } catch (err) {
        span.setStatus({ code: SpanStatusCode.ERROR });
        if (err instanceof Error) {
          span.recordException(err);
          span.setAttribute(Attr.ERROR_TYPE, err.name);
        }
        if (err instanceof OciOperationError && err.httpStatusCode !== null) {
          span.setAttribute(Attr.HTTP_RESPONSE_STATUS_CODE, err.httpStatusCode);
        } else if (err instanceof NotFoundError) {
          span.setAttribute(Attr.HTTP_RESPONSE_STATUS_CODE, 404);
        } else if (err instanceof PreconditionFailedError) {
          span.setAttribute(Attr.HTTP_RESPONSE_STATUS_CODE, 412);
        }
        throw err;
      } finally {
        span.end();
      }
    });
  }

  /** Checks the bucket exists and is readable (HEAD bucket). */
  async bucketExists(signal?: AbortSignal): Promise<void> {
    try {
      const resp = await this.send(
        { op: "headBucket", method: "HEAD", path: "/" },
        signal,
      );
      await resp.body?.cancel().catch(() => {});
    } catch (err) {
      if (err instanceof NotFoundError) {
        // HEAD carries no error code: name both causes.
        throw new OciOperationError(
          `OCI bucket ${this.bucket} was not found. ${NOT_AUTHORIZED_HINT}`,
          {
            name: "OciOperationError",
            httpStatusCode: 404,
            code: "BucketNotFound",
            bodyPreview: undefined,
            requestId: undefined,
          },
        );
      }
      throw err;
    }
  }

  private objectPath(key: string): string {
    return `/o/${encodeObjectName(this.fullKey(key))}`;
  }

  private static putHeaders(
    body: Uint8Array,
    extra: Record<string, string> = {},
  ): Record<string, string> {
    return {
      "content-type": "application/octet-stream",
      "content-md5": createHash("md5").update(body).digest("base64"),
      ...extra,
    };
  }

  private static writeResult(resp: Response, op: string): OciWriteResult {
    const etag = resp.headers.get("etag");
    if (!etag) {
      throw new OciOperationError(`OCI ${op} returned no ETag`, {
        name: "OciOperationError",
        httpStatusCode: resp.status,
        code: undefined,
        bodyPreview: undefined,
        requestId: resp.headers.get("opc-request-id") ?? undefined,
      });
    }
    return { etag };
  }

  /**
   * Uploads an object, replacing any. Returns the new ETag. The request
   * gets the flat timeout unless `options.timeoutScalesWithBody` is set.
   */
  async putObject(
    key: string,
    body: Uint8Array,
    signal?: AbortSignal,
    options?: PutObjectOptions,
  ): Promise<OciWriteResult> {
    const resp = await this.send({
      op: "putObject",
      method: "PUT",
      path: this.objectPath(key),
      headers: OciClient.putHeaders(
        body,
        OciClient.metadataHeaders(options?.metadata),
      ),
      body,
      key,
      timeoutMs: options?.timeoutScalesWithBody
        ? scaledTimeoutMs(this.defaultRequestTimeoutMs, body.byteLength)
        : this.defaultRequestTimeoutMs,
    }, signal);
    await resp.body?.cancel().catch(() => {});
    return OciClient.writeResult(resp, "putObject");
  }

  /**
   * Downloads an object. Returns the bytes with the ETag of the exact
   * version read (from the same GET), so callers can fingerprint what they
   * verified without a follow-up metadata call.
   */
  async getObject(
    key: string,
    signal?: AbortSignal,
    options?: { timeoutMs?: number },
  ): Promise<{ data: Uint8Array; etag?: string }> {
    const resp = await this.send({
      op: "getObject",
      method: "GET",
      path: this.objectPath(key),
      key,
      timeoutMs: options?.timeoutMs,
    }, signal);
    const etag = resp.headers.get("etag") ?? undefined;
    return { data: new Uint8Array(await resp.arrayBuffer()), etag };
  }

  /** Downloads an object as a stream, to pipe to disk without buffering. */
  async getObjectStream(
    key: string,
    signal?: AbortSignal,
  ): Promise<
    {
      body: ReadableStream<Uint8Array>;
      etag?: string;
      contentLength?: number;
    }
  > {
    const resp = await this.send({
      op: "getObject",
      method: "GET",
      path: this.objectPath(key),
      key,
    }, signal);
    const etag = resp.headers.get("etag") ?? undefined;
    if (!resp.body) {
      throw new OciOperationError(
        `OCI getObject returned empty body for key: ${key}`,
        {
          name: "EmptyBody",
          httpStatusCode: 200,
          code: undefined,
          bodyPreview: undefined,
          requestId: resp.headers.get("opc-request-id") ?? undefined,
        },
      );
    }
    const length = resp.headers.get("content-length");
    const contentLength = length === null ? undefined : Number(length);
    return {
      body: resp.body,
      etag,
      ...(Number.isSafeInteger(contentLength) ? { contentLength } : {}),
    };
  }

  /**
   * Deletes an object, optionally only while its ETag matches. A missing
   * object is not an error; a failed `ifMatch` throws
   * `PreconditionFailedError`.
   */
  async deleteObject(
    key: string,
    options?: { ifMatch?: string },
    signal?: AbortSignal,
  ): Promise<void> {
    try {
      const resp = await this.send({
        op: "deleteObject",
        method: "DELETE",
        path: this.objectPath(key),
        headers: options?.ifMatch ? { "if-match": options.ifMatch } : {},
        key,
      }, signal);
      await resp.body?.cancel().catch(() => {});
    } catch (err) {
      if (err instanceof NotFoundError) return;
      throw err;
    }
  }

  /** Object metadata from HEAD; `exists: false` on 404. */
  async getMetadata(
    key: string,
    signal?: AbortSignal,
  ): Promise<OciObjectMetadata> {
    try {
      const resp = await this.send({
        op: "headObject",
        method: "HEAD",
        path: this.objectPath(key),
        key,
      }, signal);
      await resp.body?.cancel().catch(() => {});
      const metadata: Record<string, string> = {};
      for (const [name, value] of resp.headers) {
        if (name.startsWith("opc-meta-")) {
          metadata[name.slice("opc-meta-".length)] = value;
        }
      }
      const length = Number(resp.headers.get("content-length"));
      const md5 = singlePartMd5(resp.headers.get("content-md5"));
      return {
        exists: true,
        size: Number.isFinite(length) ? length : undefined,
        updated: parseDate(resp.headers.get("last-modified")),
        etag: resp.headers.get("etag") ?? undefined,
        ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
        ...(md5 ? { md5Hash: md5 } : {}),
      };
    } catch (err) {
      if (err instanceof NotFoundError) return { exists: false };
      throw err;
    }
  }

  private static metadataHeaders(
    metadata: Record<string, string> | undefined,
  ): Record<string, string> {
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(metadata ?? {})) {
      out[`opc-meta-${k.toLowerCase()}`] = v;
    }
    return out;
  }

  /**
   * Uploads an object only if it does not already exist (`if-none-match:
   * *`). Returns the ETag on success, or null when the object exists.
   * `options.metadata` is stored as `opc-meta-*` user metadata.
   */
  async putObjectConditional(
    key: string,
    body: Uint8Array,
    signal?: AbortSignal,
    options?: { metadata?: Record<string, string> },
  ): Promise<OciWriteResult | null> {
    try {
      const resp = await this.send({
        op: "putObjectConditional",
        method: "PUT",
        path: this.objectPath(key),
        headers: OciClient.putHeaders(body, {
          "if-none-match": "*",
          ...OciClient.metadataHeaders(options?.metadata),
        }),
        body,
        key,
      }, signal);
      await resp.body?.cancel().catch(() => {});
      return OciClient.writeResult(resp, "putObjectConditional");
    } catch (err) {
      if (isPreconditionFailure(err)) return null;
      throw err;
    }
  }

  /**
   * Uploads an object only if its current ETag matches (`if-match`): a
   * compare-and-swap. Returns the new ETag, or null on a mismatch
   * (including an object that no longer exists).
   */
  async putObjectCas(
    key: string,
    body: Uint8Array,
    expectedEtag: string,
    signal?: AbortSignal,
  ): Promise<OciWriteResult | null> {
    try {
      const resp = await this.send({
        op: "putObjectCas",
        method: "PUT",
        path: this.objectPath(key),
        headers: OciClient.putHeaders(body, { "if-match": expectedEtag }),
        body,
        key,
      }, signal);
      await resp.body?.cancel().catch(() => {});
      return OciClient.writeResult(resp, "putObjectCas");
    } catch (err) {
      if (isPreconditionFailure(err)) return null;
      // OCI answers 404 for an if-match against a missing object.
      if (err instanceof NotFoundError) return null;
      throw err;
    }
  }

  /**
   * Copies an object within the bucket, server side: OCI's CopyObject starts
   * a work request, which this polls until it completes, so the copy is
   * done when the promise resolves. User metadata is copied with the bytes.
   *
   * CopyObject names the destination region. When it cannot be known (an
   * `endpoint` with no `region`, as in tests against an emulator), the copy
   * reads the source and writes the destination instead, with its metadata
   * and with timeouts scaled to the object's size.
   */
  async copyObject(
    sourceKey: string,
    destKey: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const source = this.fullKey(sourceKey);
    const dest = this.fullKey(destKey);
    encodeObjectName(source);
    encodeObjectName(dest);
    const region = await this.copyRegion(signal);
    if (!region) {
      await this.copyThroughClient(sourceKey, destKey, signal);
      return;
    }
    const namespace = await this.namespace(signal);
    const resp = await this.send({
      op: "copyObject",
      method: "POST",
      path: "/actions/copyObject",
      headers: { "content-type": "application/json" },
      body: new TextEncoder().encode(JSON.stringify({
        sourceObjectName: source,
        destinationRegion: region,
        destinationNamespace: namespace,
        destinationBucket: this.bucket,
        destinationObjectName: dest,
      })),
      key: destKey,
    }, signal);
    await resp.body?.cancel().catch(() => {});
    const workRequestId = resp.headers.get("opc-work-request-id");
    if (!workRequestId) {
      throw new OciOperationError(
        "OCI copyObject returned no opc-work-request-id",
        {
          name: "OciOperationError",
          httpStatusCode: resp.status,
          code: undefined,
          bodyPreview: undefined,
          requestId: resp.headers.get("opc-request-id") ?? undefined,
        },
      );
    }
    await this.awaitWorkRequest(workRequestId, `copy ${source}`, signal);
  }

  /** The region CopyObject should name, or undefined when unknown. */
  private async copyRegion(signal?: AbortSignal): Promise<string | undefined> {
    if (this.config.region) return this.config.region;
    if (this.config.endpoint) {
      const host = new URL(this.config.endpoint).hostname;
      const match = /^objectstorage\.([a-z0-9-]+)\./.exec(host);
      if (match && OCI_REGION_RE.test(match[1])) return match[1];
    }
    if (!this.credentials || this.config.endpoint) return undefined;
    return (await raceSignal(this.credentials.location(), signal)).region;
  }

  /** Polls a work request until it succeeds; throws if it fails. */
  private async awaitWorkRequest(
    id: string,
    what: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const deadline = Date.now() + COPY_WORK_REQUEST_TIMEOUT_MS;
    const path = `/workRequests/${encodeURIComponent(id)}`;
    for (let delay = COPY_POLL_MIN_MS;;) {
      const resp = await this.send({
        op: "getWorkRequest",
        method: "GET",
        path,
        absolutePath: true,
      }, signal);
      const { status } = await resp.json() as { status?: string };
      if (status === "COMPLETED") return;
      if (status === "FAILED" || status === "CANCELED") {
        let detail = "";
        try {
          const errors = await (await this.send({
            op: "listWorkRequestErrors",
            method: "GET",
            path: `${path}/errors`,
            absolutePath: true,
          }, signal)).json() as { code?: string; message?: string }[];
          detail = errors.map((e) => `${e.code ?? "?"}: ${e.message ?? ""}`)
            .join("; ");
        } catch {
          // The status is the failure; its details are only a nicety.
        }
        throw new OciOperationError(
          `OCI work request ${id} (${what}) ${status}${
            detail ? ` — ${detail}` : ""
          }`,
          {
            name: "OciOperationError",
            httpStatusCode: null,
            code: status,
            bodyPreview: undefined,
            requestId: undefined,
          },
        );
      }
      if (Date.now() + delay > deadline) {
        throw new OciOperationError(
          `OCI work request ${id} (${what}) did not finish within ` +
            `${COPY_WORK_REQUEST_TIMEOUT_MS}ms (last status ${status})`,
          {
            name: "TimeoutError",
            httpStatusCode: null,
            code: undefined,
            bodyPreview: undefined,
            requestId: undefined,
          },
        );
      }
      await sleep(delay, signal);
      delay = Math.min(delay * 2, COPY_POLL_MAX_MS);
    }
  }

  /** Copy by download and upload, keeping user metadata. */
  private async copyThroughClient(
    sourceKey: string,
    destKey: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const head = await this.getMetadata(sourceKey, signal);
    if (!head.exists) {
      throw new NotFoundError(`OCI copyObject source not found: ${sourceKey}`);
    }
    const { data } = await this.getObject(sourceKey, signal, {
      timeoutMs: scaledTimeoutMs(this.defaultRequestTimeoutMs, head.size ?? 0),
    });
    await this.putObject(destKey, data, signal, {
      timeoutScalesWithBody: true,
      metadata: head.metadata,
    });
  }

  /** Lists one page of objects under the configured prefix. */
  async listObjects(
    subPrefix?: string,
    pageToken?: string,
    signal?: AbortSignal,
  ): Promise<OciListResult> {
    const prefix = subPrefix
      ? this.fullKey(subPrefix)
      : this.prefix
      ? this.prefix + "/"
      : undefined;
    const resp = await this.send({
      op: "listObjects",
      method: "GET",
      path: "/o",
      query: {
        prefix,
        start: pageToken,
        limit: "1000",
        fields: "name,size,etag,md5,timeModified",
      },
    }, signal);
    const data = await resp.json() as {
      objects?: {
        name: string;
        size?: number;
        etag?: string;
        md5?: string;
        timeModified?: string;
      }[];
      nextStartWith?: string;
    };
    const prefixLen = this.prefix ? this.prefix.length + 1 : 0;
    const entries: OciListEntry[] = (data.objects ?? []).map((obj) => {
      const md5 = singlePartMd5(obj.md5);
      return {
        key: obj.name.slice(prefixLen),
        size: Number(obj.size) || 0,
        etag: obj.etag,
        updated: parseDate(obj.timeModified),
        ...(md5 ? { md5Hash: md5 } : {}),
      };
    });
    return {
      entries,
      truncated: !!data.nextStartWith,
      pageToken: data.nextStartWith,
    };
  }

  /**
   * Lists the directories directly under `subPrefix` (which ends with "/"),
   * as logical keys with their trailing slash, handling pagination.
   */
  async listCommonPrefixes(
    subPrefix: string,
    signal?: AbortSignal,
  ): Promise<string[]> {
    const prefixLen = this.prefix ? this.prefix.length + 1 : 0;
    const out: string[] = [];
    const emitted = new Set<string>();
    const seen = new Set<string>();
    let start: string | undefined;
    do {
      const resp = await this.send({
        op: "listCommonPrefixes",
        method: "GET",
        path: "/o",
        query: {
          prefix: this.fullKey(subPrefix),
          delimiter: "/",
          start,
          limit: "1000",
          fields: "name",
        },
      }, signal);
      const data = await resp.json() as {
        prefixes?: string[];
        nextStartWith?: string;
      };
      for (const prefix of data.prefixes ?? []) {
        const dir = prefix.slice(prefixLen);
        if (!emitted.has(dir)) {
          emitted.add(dir);
          out.push(dir);
        }
      }
      start = data.nextStartWith;
      OciClient.guardPageToken(seen, start, "listCommonPrefixes");
    } while (start);
    return out;
  }

  /** Throws when a listing hands back a page token it already gave. */
  private static guardPageToken(
    seen: Set<string>,
    token: string | undefined,
    op: string,
  ): void {
    if (token === undefined) return;
    if (seen.has(token)) {
      throw new OciOperationError(
        `OCI ${op} repeated the page token ${JSON.stringify(token)}`,
        {
          name: "PaginationError",
          httpStatusCode: null,
          code: undefined,
          bodyPreview: undefined,
          requestId: undefined,
        },
      );
    }
    seen.add(token);
  }

  /** Lists all objects (handling pagination). */
  async listAllObjects(
    subPrefix?: string,
    signal?: AbortSignal,
  ): Promise<OciListEntry[]> {
    return await getTracer().startActiveSpan(
      "OCI listAllObjects",
      async (span) => {
        span.setAttributes({
          [Attr.RPC_SYSTEM]: "oci-api",
          [Attr.RPC_SERVICE]: "ObjectStorage",
          [Attr.RPC_METHOD]: "listAllObjects",
          [Attr.OCI_BUCKET]: this.bucket,
        });
        try {
          const all: OciListEntry[] = [];
          const seen = new Set<string>();
          let pageToken: string | undefined;
          do {
            const result = await this.listObjects(subPrefix, pageToken, signal);
            all.push(...result.entries);
            pageToken = result.truncated ? result.pageToken : undefined;
            OciClient.guardPageToken(seen, pageToken, "listObjects");
          } while (pageToken);
          return all;
        } catch (err) {
          span.setStatus({ code: SpanStatusCode.ERROR });
          if (err instanceof Error) {
            span.recordException(err);
            span.setAttribute(Attr.ERROR_TYPE, err.name);
          }
          throw err;
        } finally {
          span.end();
        }
      },
    );
  }
}
