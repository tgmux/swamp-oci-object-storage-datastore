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

/**
 * OCI request signing and credential sources.
 *
 * Every OCI API request is signed with the draft-cavage HTTP signature scheme
 * (`rsa-sha256`) that OCI documents under "Request Signatures". What differs
 * between the authentication types is only where the key and the `keyId`
 * come from:
 *
 * - `api_key`: a profile of the OCI config file (`~/.oci/config`): the key
 *   in `key_file`, `keyId` = `<tenancy>/<user>/<fingerprint>`.
 * - `security_token`: the same profile, with a session token from
 *   `security_token_file` (`oci session authenticate`): `keyId` = `ST$<token>`.
 * - `instance_principal`: the instance's identity certificate from the
 *   instance metadata service, exchanged at the auth service's
 *   `/v1/x509` endpoint for a security token bound to a session key pair
 *   generated here.
 * - `resource_principal`: the resource principal session token (version
 *   2.2) and key that OCI Functions and other services put in the
 *   `OCI_RESOURCE_PRINCIPAL_*` environment variables.
 *
 * Nothing here is bundled with a credential: keys and tokens are read at
 * runtime from the files or variables named above and never written out.
 */

import {
  createHash,
  createPrivateKey,
  createSign,
  generateKeyPairSync,
  type KeyObject,
  verify,
  X509Certificate,
} from "node:crypto";

/** The authentication types, named as the OCI CLI's `--auth` names them. */
export const OCI_AUTH_TYPES = [
  "api_key",
  "security_token",
  "instance_principal",
  "resource_principal",
] as const;
export type OciAuthType = typeof OCI_AUTH_TYPES[number];

/** A key and the `keyId` that names it to OCI. */
export interface OciSigningIdentity {
  keyId: string;
  privateKey: KeyObject;
}

/** Where a credential source says the client should send requests. */
export interface OciLocation {
  /** Region identifier such as `eu-frankfurt-1`, when the source knows one. */
  region?: string;
  /** Second-level domain of the region's realm, e.g. `oraclecloud.com`. */
  realmDomain?: string;
}

/**
 * A source of signing identities. Implementations cache what they load and
 * refresh it before it expires; `invalidate` drops the cache after OCI
 * rejects a signature, so a rotated key or token is picked up by the retry.
 */
export interface OciCredentialSource {
  readonly authType: OciAuthType;
  identity(signal?: AbortSignal): Promise<OciSigningIdentity>;
  location(signal?: AbortSignal): Promise<OciLocation>;
  invalidate(): void;
  /** Remediation shown when OCI answers 401 to a signed request. */
  rejectedHint(): string;
}

/** Thrown when credentials cannot be loaded at all (file, variable, IMDS). */
export class OciCredentialError extends Error {
  override readonly name = "CredentialsProviderError";
  /**
   * True when the failure may pass on its own (the metadata or auth service
   * was unreachable, timed out, or answered 429 / 5xx), so the request may
   * be retried; false for a setup problem that a retry cannot fix.
   */
  readonly transient: boolean;

  constructor(message: string, options: { transient?: boolean } = {}) {
    super(message);
    this.transient = options.transient ?? false;
  }
}

/**
 * Settles with `shared`, unless `signal` aborts first, which rejects with
 * the signal's reason. Shared work (a token load, a namespace lookup) runs
 * under its own timeouts, so one caller's abort ends only that caller's wait
 * and never fails the others waiting on the same promise.
 */
export function raceSignal<T>(
  shared: Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  if (!signal) return shared;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    shared.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (err) => {
        signal.removeEventListener("abort", onAbort);
        reject(err);
      },
    );
  });
}

/** 429 and 5xx: the service may answer differently on a retry. */
function transientStatus(status: number): boolean {
  return status === 429 || status >= 500;
}

// ---------------------------------------------------------------------------
// Request signing
// ---------------------------------------------------------------------------

/** Headers signed on every request. */
const GENERIC_HEADERS = ["date", "(request-target)", "host"] as const;
/** Headers signed in addition when the body is part of the signature. */
const BODY_HEADERS = [
  "content-length",
  "content-type",
  "x-content-sha256",
] as const;

/**
 * Signs a request in place: sets `date` (when absent), the body headers when
 * `signBody` is true, and `authorization`.
 *
 * Object Storage's PutObject is one of the operations whose body OCI leaves
 * out of the signature (the payload may be large or streamed), so object
 * uploads pass `signBody: false`; JSON requests such as the auth service's
 * token exchange pass `true`.
 */
export function signRequest(
  method: string,
  url: URL,
  headers: Headers,
  identity: OciSigningIdentity,
  options: { body?: Uint8Array; signBody?: boolean; now?: Date } = {},
): void {
  if (!headers.has("date")) {
    headers.set("date", (options.now ?? new Date()).toUTCString());
  }
  const names: string[] = [...GENERIC_HEADERS];
  if (options.signBody) {
    const body = options.body ?? new Uint8Array(0);
    headers.set("content-length", String(body.byteLength));
    if (!headers.has("content-type")) {
      headers.set("content-type", "application/json");
    }
    headers.set(
      "x-content-sha256",
      createHash("sha256").update(body).digest("base64"),
    );
    names.push(...BODY_HEADERS);
  }
  const signingString = names.map((name) => {
    if (name === "(request-target)") {
      return `(request-target): ${method.toLowerCase()} ${url.pathname}${url.search}`;
    }
    if (name === "host") return `host: ${url.host}`;
    return `${name}: ${headers.get(name)}`;
  }).join("\n");
  const signature = createSign("RSA-SHA256").update(signingString).sign(
    identity.privateKey,
    "base64",
  );
  headers.set(
    "authorization",
    `Signature version="1",keyId="${identity.keyId}",algorithm="rsa-sha256",` +
      `headers="${names.join(" ")}",signature="${signature}"`,
  );
}

/**
 * Checks a signature produced by {@link signRequest}. Used by the test
 * emulator; returns the `keyId` when the signature verifies, else null.
 *
 * Exported for tests; not part of the public extension API.
 */
export function verifySignedRequest(
  method: string,
  url: URL,
  headers: Headers,
  publicKeyFor: (keyId: string) => KeyObject | undefined,
): string | null {
  const auth = headers.get("authorization");
  if (!auth?.startsWith("Signature ")) return null;
  const fields = new Map<string, string>();
  for (
    const m of auth.slice("Signature ".length).matchAll(/(\w+)="([^"]*)"/g)
  ) {
    fields.set(m[1], m[2]);
  }
  const keyId = fields.get("keyId");
  const signed = fields.get("headers")?.split(" ");
  const signature = fields.get("signature");
  if (!keyId || !signed || !signature) return null;
  for (const required of GENERIC_HEADERS) {
    if (!signed.includes(required)) return null;
  }
  const key = publicKeyFor(keyId);
  if (!key) return null;
  const signingString = signed.map((name) => {
    if (name === "(request-target)") {
      return `(request-target): ${method.toLowerCase()} ${url.pathname}${url.search}`;
    }
    if (name === "host") return `host: ${url.host}`;
    return `${name}: ${headers.get(name)}`;
  }).join("\n");
  try {
    const ok = verify(
      "RSA-SHA256",
      new TextEncoder().encode(signingString),
      key,
      Uint8Array.from(atob(signature), (c) => c.charCodeAt(0)),
    );
    return ok ? keyId : null;
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function env(name: string): string | undefined {
  try {
    const value = Deno.env.get(name);
    return value === undefined || value === "" ? undefined : value;
  } catch {
    return undefined;
  }
}

function homeDir(): string {
  return env("HOME") ?? env("USERPROFILE") ?? ".";
}

/** Expands a leading `~` the way the OCI SDKs do. */
export function expandHome(path: string): string {
  if (path === "~") return homeDir();
  if (path.startsWith("~/") || path.startsWith("~\\")) {
    return homeDir() + path.slice(1);
  }
  return path;
}

/** Seconds since the epoch at which a JWT expires, or undefined. */
export function jwtExpiry(token: string): number | undefined {
  const parts = token.split(".");
  if (parts.length < 2) return undefined;
  try {
    const json = atob(
      parts[1].replace(/-/g, "+").replace(/_/g, "/").padEnd(
        Math.ceil(parts[1].length / 4) * 4,
        "=",
      ),
    );
    const exp = JSON.parse(json)?.exp;
    return typeof exp === "number" ? exp : undefined;
  } catch {
    return undefined;
  }
}

function loadPrivateKey(
  pem: string,
  passphrase: string | undefined,
  what: string,
): KeyObject {
  try {
    return createPrivateKey({ key: pem, format: "pem", passphrase });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new OciCredentialError(
      `Could not load the OCI private key from ${what}: ${message}` +
        (passphrase === undefined
          ? " (if the key is encrypted, set pass_phrase in the profile)"
          : ""),
    );
  }
}

async function readText(path: string, what: string): Promise<string> {
  try {
    return await Deno.readTextFile(expandHome(path));
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new OciCredentialError(
      `Could not read ${what} at ${path}: ${message}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Config file (api_key, security_token)
// ---------------------------------------------------------------------------

/** The fields of one OCI config file profile that signing uses. */
export interface OciProfile {
  user?: string;
  fingerprint?: string;
  key_file?: string;
  /** PEM key content, from `OCI_CLI_KEY_CONTENT`. */
  key_content?: string;
  tenancy?: string;
  region?: string;
  pass_phrase?: string;
  security_token_file?: string;
}

/**
 * Parses an OCI config file (INI) into its profiles. Values in `DEFAULT`
 * are inherited by every other profile, as the OCI SDKs do.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function parseOciConfig(text: string): Map<string, OciProfile> {
  const raw = new Map<string, Record<string, string>>();
  let current: Record<string, string> | undefined;
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (line === "" || line.startsWith("#") || line.startsWith(";")) continue;
    const section = /^\[(.+)\]$/.exec(line);
    if (section) {
      const name = section[1].trim();
      current = raw.get(name) ?? {};
      raw.set(name, current);
      continue;
    }
    const eq = line.indexOf("=");
    if (eq <= 0 || !current) continue;
    current[line.slice(0, eq).trim()] = line.slice(eq + 1).trim();
  }
  const defaults = raw.get("DEFAULT") ?? {};
  const out = new Map<string, OciProfile>();
  for (const [name, values] of raw) {
    out.set(name, { ...defaults, ...values } as OciProfile);
  }
  return out;
}

/** Default path of the OCI config file. */
export function defaultConfigFile(): string {
  return env("OCI_CLI_CONFIG_FILE") ?? env("OCI_CONFIG_FILE") ??
    `${homeDir()}/.oci/config`;
}

/** Default profile name. */
export function defaultProfile(): string {
  return env("OCI_CLI_PROFILE") ?? "DEFAULT";
}

/**
 * The profile `name` from `configFile`, with the OCI CLI's environment
 * overrides (`OCI_CLI_USER`, `OCI_CLI_TENANCY`, `OCI_CLI_FINGERPRINT`,
 * `OCI_CLI_KEY_FILE`, `OCI_CLI_KEY_CONTENT`, `OCI_CLI_REGION`) applied on
 * top. A missing file is not an error when the variables supply a complete
 * profile, so CI can sign without writing a config file.
 */
export async function loadProfile(
  configFile: string,
  name: string,
): Promise<OciProfile> {
  let fromFile: OciProfile | undefined;
  let fileError: string | undefined;
  try {
    const profiles = parseOciConfig(
      await Deno.readTextFile(expandHome(configFile)),
    );
    fromFile = profiles.get(name);
    if (!fromFile) {
      fileError = `profile [${name}] is not in ${configFile}` +
        (profiles.size > 0
          ? ` (it has: ${[...profiles.keys()].join(", ")})`
          : "");
    }
  } catch (err) {
    if (!(err instanceof Deno.errors.NotFound)) {
      const message = err instanceof Error ? err.message : String(err);
      throw new OciCredentialError(
        `Could not read the OCI config file ${configFile}: ${message}`,
      );
    }
    fileError = `the OCI config file ${configFile} does not exist`;
  }
  const overrides: OciProfile = {};
  const pairs: [keyof OciProfile, string][] = [
    ["user", "OCI_CLI_USER"],
    ["tenancy", "OCI_CLI_TENANCY"],
    ["fingerprint", "OCI_CLI_FINGERPRINT"],
    ["key_file", "OCI_CLI_KEY_FILE"],
    ["key_content", "OCI_CLI_KEY_CONTENT"],
    ["region", "OCI_CLI_REGION"],
  ];
  for (const [field, variable] of pairs) {
    const value = env(variable);
    if (value !== undefined) overrides[field] = value;
  }
  const profile = { ...(fromFile ?? {}), ...overrides };
  // OCI_CLI_REGION alone is no credential: keep the file's reason.
  const credentialOverride = Object.keys(overrides).some((k) => k !== "region");
  if (!fromFile && !credentialOverride) {
    throw new OciCredentialError(
      `No OCI credentials: ${fileError}. Create it with 'oci setup config', ` +
        `or set OCI_CLI_USER, OCI_CLI_TENANCY, OCI_CLI_FINGERPRINT and ` +
        `OCI_CLI_KEY_FILE (or OCI_CLI_KEY_CONTENT).`,
    );
  }
  return profile;
}

/** API key or session token from a config file profile. */
export class ConfigFileCredentialSource implements OciCredentialSource {
  readonly authType: "api_key" | "security_token";
  private readonly configFile: string;
  private readonly profileName: string;
  private cached?: { identity: OciSigningIdentity; profile: OciProfile };
  private loading?: Promise<{
    identity: OciSigningIdentity;
    profile: OciProfile;
  }>;

  constructor(
    authType: "api_key" | "security_token",
    configFile: string,
    profileName: string,
  ) {
    this.authType = authType;
    this.configFile = configFile;
    this.profileName = profileName;
  }

  private async load(): Promise<
    { identity: OciSigningIdentity; profile: OciProfile }
  > {
    const profile = await loadProfile(this.configFile, this.profileName);
    const where = `profile [${this.profileName}] of ${this.configFile}`;
    const pem = profile.key_content ??
      (profile.key_file
        ? await readText(profile.key_file, `the key_file of ${where}`)
        : undefined);
    if (!pem) {
      throw new OciCredentialError(`${where} has no key_file`);
    }
    const privateKey = loadPrivateKey(
      pem.replace(/\\n/g, "\n"),
      profile.pass_phrase,
      `the key_file of ${where}`,
    );
    let keyId: string;
    if (this.authType === "security_token") {
      if (!profile.security_token_file) {
        throw new OciCredentialError(
          `${where} has no security_token_file; create a session with ` +
            `'oci session authenticate', or use auth "api_key"`,
        );
      }
      const token = (await readText(
        profile.security_token_file,
        `the security_token_file of ${where}`,
      )).trim();
      const exp = jwtExpiry(token);
      if (exp !== undefined && exp * 1000 <= Date.now()) {
        throw new OciCredentialError(
          `The OCI session token of ${where} expired at ` +
            `${new Date(exp * 1000).toISOString()}. Run ` +
            `'oci session refresh --profile ${this.profileName}' ` +
            `(or 'oci session authenticate'), then retry.`,
        );
      }
      keyId = `ST$${token}`;
    } else {
      const missing = (["tenancy", "user", "fingerprint"] as const).filter(
        (f) => !profile[f],
      );
      if (missing.length > 0) {
        throw new OciCredentialError(
          `${where} is missing ${missing.join(", ")}`,
        );
      }
      keyId = `${profile.tenancy}/${profile.user}/${profile.fingerprint}`;
    }
    return { identity: { keyId, privateKey }, profile };
  }

  private async get(): Promise<
    { identity: OciSigningIdentity; profile: OciProfile }
  > {
    if (this.cached) return this.cached;
    this.loading ??= this.load().finally(() => {
      this.loading = undefined;
    });
    this.cached = await this.loading;
    return this.cached;
  }

  async identity(): Promise<OciSigningIdentity> {
    return (await this.get()).identity;
  }

  async location(): Promise<OciLocation> {
    const { profile } = await this.get();
    return { region: profile.region };
  }

  invalidate(): void {
    this.cached = undefined;
  }

  rejectedHint(): string {
    if (this.authType === "security_token") {
      return `OCI rejected the session token of profile [${this.profileName}] ` +
        `(${this.configFile}): it may have expired. Run 'oci session refresh ` +
        `--profile ${this.profileName}' or 'oci session authenticate', then retry.`;
    }
    return `OCI rejected the request signature for profile ` +
      `[${this.profileName}] (${this.configFile}): check that user, tenancy ` +
      `and fingerprint match an API key uploaded for that user, and that ` +
      `key_file is its private key.`;
  }
}

// ---------------------------------------------------------------------------
// Instance principals
// ---------------------------------------------------------------------------

/** Instance metadata service, version 2. */
const IMDS_BASE = "http://169.254.169.254/opc/v2";
const IMDS_TIMEOUT_MS = 2_000;
const FEDERATION_TIMEOUT_MS = 10_000;
/** Refresh a token this long before it expires. */
const REFRESH_MARGIN_MS = 5 * 60_000;

/** PEM body with its armour and line breaks removed, as the auth service wants. */
export function pemBody(pem: string): string {
  return pem.replace(/-----(BEGIN|END)[A-Z ]+-----/g, "").replace(/\s+/g, "");
}

/**
 * The tenancy OCID an instance certificate names: `OU=opc-tenant:<ocid>`,
 * or `O=opc-identity:<ocid>` in older certificates.
 *
 * Exported for unit tests; not part of the public extension API.
 */
export function tenancyFromCertificate(cert: X509Certificate): string {
  for (const line of cert.subject.split("\n")) {
    const m = /^(?:OU=opc-tenant:|O=opc-identity:)(.+)$/.exec(line.trim());
    if (m) return m[1];
  }
  throw new OciCredentialError(
    "The instance certificate names no tenancy (no OU=opc-tenant:...)",
  );
}

/**
 * Fetches a URL under its own timeout only: the loads that use it are
 * shared by concurrent callers, who each wait through `raceSignal`.
 */
async function fetchWithTimeout(
  url: string,
  init: RequestInit,
  timeoutMs: number,
): Promise<Response> {
  return await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
}

/** Overridable for tests: the IMDS base URL and the federation endpoint. */
export interface InstancePrincipalOptions {
  imdsBase?: string;
  /** Full URL of the auth service's `/v1/x509` endpoint. */
  federationEndpoint?: string;
}

/**
 * Instance principal: exchanges the instance's certificate for a security
 * token, signed with a session key generated in this process.
 */
export class InstancePrincipalCredentialSource implements OciCredentialSource {
  readonly authType = "instance_principal" as const;
  private readonly imdsBase: string;
  private readonly federationOverride?: string;
  private cached?: {
    identity: OciSigningIdentity;
    expiresAt: number;
  };
  private loading?: Promise<
    { identity: OciSigningIdentity; expiresAt: number }
  >;
  private regionInfo?: OciLocation;
  private locating?: Promise<OciLocation>;

  constructor(options: InstancePrincipalOptions = {}) {
    this.imdsBase = (options.imdsBase ?? IMDS_BASE).replace(/\/+$/, "");
    this.federationOverride = options.federationEndpoint;
  }

  private async imds(path: string): Promise<string> {
    let resp: Response;
    try {
      resp = await fetchWithTimeout(
        `${this.imdsBase}${path}`,
        { headers: { authorization: "Bearer Oracle" } },
        IMDS_TIMEOUT_MS,
      );
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      throw new OciCredentialError(
        `Could not reach the OCI instance metadata service (${path}): ` +
          `${message}. Instance principals work only on an OCI compute ` +
          `instance; elsewhere use auth "api_key" or "security_token".`,
        { transient: true },
      );
    }
    const text = await resp.text();
    if (!resp.ok) {
      throw new OciCredentialError(
        `The OCI instance metadata service answered ${resp.status} for ${path}`,
        { transient: transientStatus(resp.status) },
      );
    }
    return text;
  }

  location(signal?: AbortSignal): Promise<OciLocation> {
    if (this.regionInfo) return Promise.resolve(this.regionInfo);
    this.locating ??= this.loadLocation().finally(() => {
      this.locating = undefined;
    });
    return raceSignal(this.locating, signal);
  }

  private async loadLocation(): Promise<OciLocation> {
    const info = JSON.parse(
      await this.imds("/instance/regionInfo"),
    ) as {
      regionIdentifier?: string;
      realmDomainComponent?: string;
    };
    if (!info.regionIdentifier) {
      throw new OciCredentialError(
        "The OCI instance metadata service returned no regionIdentifier",
      );
    }
    this.regionInfo = {
      region: info.regionIdentifier,
      realmDomain: info.realmDomainComponent ?? "oraclecloud.com",
    };
    return this.regionInfo;
  }

  /** Runs under its own timeouts only: callers share it (see raceSignal). */
  private async load(): Promise<
    { identity: OciSigningIdentity; expiresAt: number }
  > {
    const [leafPem, leafKeyPem, intermediatePem] = await Promise.all([
      this.imds("/identity/cert.pem"),
      this.imds("/identity/key.pem"),
      this.imds("/identity/intermediate.pem"),
    ]);
    const leaf = new X509Certificate(leafPem);
    const tenancy = tenancyFromCertificate(leaf);
    const leafKey = loadPrivateKey(
      leafKeyPem,
      undefined,
      "the instance metadata service",
    );
    const session = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const sessionPublic = session.publicKey.export({
      type: "spki",
      format: "pem",
    }) as string;

    let endpoint = this.federationOverride;
    if (!endpoint) {
      const { region, realmDomain } = await this.location();
      endpoint = `https://auth.${region}.${realmDomain}/v1/x509`;
    }
    const body = new TextEncoder().encode(JSON.stringify({
      certificate: pemBody(leafPem),
      publicKey: pemBody(sessionPublic),
      intermediateCertificates: [pemBody(intermediatePem)],
      purpose: "DEFAULT",
      fingerprintAlgorithm: "SHA256",
    }));
    const url = new URL(endpoint);
    const headers = new Headers({ "content-type": "application/json" });
    signRequest("POST", url, headers, {
      // `fingerprint` is the certificate's SHA-1, colon-separated, as the
      // auth service expects for the fed-x509 key type.
      keyId: `${tenancy}/fed-x509/${leaf.fingerprint}`,
      privateKey: leafKey,
    }, { body, signBody: true });
    let resp: Response;
    try {
      resp = await fetchWithTimeout(
        url.href,
        { method: "POST", headers, body: body as BodyInit },
        FEDERATION_TIMEOUT_MS,
      );
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      throw new OciCredentialError(
        `Could not reach the OCI auth service at ${url.host}: ${message}`,
        { transient: true },
      );
    }
    const text = await resp.text();
    if (!resp.ok) {
      throw new OciCredentialError(
        `The OCI auth service refused the instance principal token request ` +
          `(HTTP ${resp.status}): ${text.slice(0, 256)}`,
        { transient: transientStatus(resp.status) },
      );
    }
    const token = (JSON.parse(text) as { token?: string }).token;
    if (!token) {
      throw new OciCredentialError(
        "The OCI auth service returned no token for the instance principal",
      );
    }
    const exp = jwtExpiry(token);
    return {
      identity: { keyId: `ST$${token}`, privateKey: session.privateKey },
      expiresAt: exp !== undefined ? exp * 1000 : Date.now() + 15 * 60_000,
    };
  }

  async identity(signal?: AbortSignal): Promise<OciSigningIdentity> {
    const cached = this.cached;
    if (cached && Date.now() < cached.expiresAt - REFRESH_MARGIN_MS) {
      return cached.identity;
    }
    this.loading ??= this.load().finally(() => {
      this.loading = undefined;
    });
    try {
      this.cached = await raceSignal(this.loading, signal);
      return this.cached.identity;
    } catch (err) {
      // An early refresh that failed: the token still works until it
      // expires, so keep signing with it and try again on the next request.
      if (
        err instanceof OciCredentialError && cached &&
        this.cached === cached && Date.now() < cached.expiresAt - 30_000
      ) {
        return cached.identity;
      }
      throw err;
    }
  }

  invalidate(): void {
    this.cached = undefined;
  }

  rejectedHint(): string {
    return "OCI rejected the instance principal token. Check that the " +
      "instance is in a dynamic group that a policy lets use Object " +
      "Storage, then retry.";
  }
}

// ---------------------------------------------------------------------------
// Resource principals
// ---------------------------------------------------------------------------

/**
 * A value of an `OCI_RESOURCE_PRINCIPAL_*` variable: an absolute path is
 * read from disk (the token and key are rotated in place), anything else is
 * the value itself.
 */
async function valueOrFile(value: string, what: string): Promise<string> {
  if (value.startsWith("/")) return (await readText(value, what)).trim();
  return value;
}

/** Resource principal, session token version 2.2. */
export class ResourcePrincipalCredentialSource implements OciCredentialSource {
  readonly authType = "resource_principal" as const;
  private cached?: { identity: OciSigningIdentity; expiresAt: number };
  private loading?: Promise<
    { identity: OciSigningIdentity; expiresAt: number }
  >;

  private async load(): Promise<
    { identity: OciSigningIdentity; expiresAt: number }
  > {
    const version = env("OCI_RESOURCE_PRINCIPAL_VERSION");
    if (version !== "2.2") {
      throw new OciCredentialError(
        version === undefined
          ? "OCI_RESOURCE_PRINCIPAL_VERSION is not set: resource principals " +
            "are only available inside OCI services such as Functions"
          : `Resource principal version ${version} is not supported; ` +
            `only version 2.2 is`,
      );
    }
    const rpst = env("OCI_RESOURCE_PRINCIPAL_RPST");
    const pem = env("OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM");
    if (!rpst || !pem) {
      throw new OciCredentialError(
        "OCI_RESOURCE_PRINCIPAL_RPST and OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM " +
          "must both be set for a resource principal",
      );
    }
    const passphraseVar = env("OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM_PASSPHRASE");
    const token = await valueOrFile(rpst, "OCI_RESOURCE_PRINCIPAL_RPST");
    const keyPem = await valueOrFile(pem, "OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM");
    const passphrase = passphraseVar === undefined
      ? undefined
      : await valueOrFile(
        passphraseVar,
        "OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM_PASSPHRASE",
      );
    const exp = jwtExpiry(token);
    return {
      identity: {
        keyId: `ST$${token}`,
        privateKey: loadPrivateKey(
          keyPem,
          passphrase,
          "OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM",
        ),
      },
      // Without an exp claim, re-read the (rotated in place) files every
      // minute rather than on every request.
      expiresAt: exp !== undefined
        ? exp * 1000
        : Date.now() + REFRESH_MARGIN_MS + 60_000,
    };
  }

  // deno-lint-ignore require-await
  async location(): Promise<OciLocation> {
    return { region: env("OCI_RESOURCE_PRINCIPAL_REGION") };
  }

  async identity(signal?: AbortSignal): Promise<OciSigningIdentity> {
    if (
      this.cached && Date.now() < this.cached.expiresAt - REFRESH_MARGIN_MS
    ) {
      return this.cached.identity;
    }
    this.loading ??= this.load().finally(() => {
      this.loading = undefined;
    });
    this.cached = await raceSignal(this.loading, signal);
    return this.cached.identity;
  }

  invalidate(): void {
    this.cached = undefined;
  }

  rejectedHint(): string {
    return "OCI rejected the resource principal token. Check that a policy " +
      "lets this resource's dynamic group use Object Storage, then retry.";
  }
}

// ---------------------------------------------------------------------------
// Source selection and sharing
// ---------------------------------------------------------------------------

/** How the datastore config selects credentials. */
export interface OciAuthSettings {
  auth?: OciAuthType;
  configFile?: string;
  profile?: string;
}

/** The auth type in effect: the config's, else `OCI_CLI_AUTH`, else api_key. */
export function resolveAuthType(settings: OciAuthSettings): OciAuthType {
  if (settings.auth) return settings.auth;
  const fromEnv = env("OCI_CLI_AUTH");
  if (fromEnv && (OCI_AUTH_TYPES as readonly string[]).includes(fromEnv)) {
    return fromEnv as OciAuthType;
  }
  return "api_key";
}

/**
 * One credential source per distinct setting, shared by every client in the
 * process: the datastore builds a client per lock, verifier and sync
 * service, and they should not each fetch an instance principal token.
 */
const sharedSources = new Map<string, OciCredentialSource>();

export function credentialSourceFor(
  settings: OciAuthSettings,
): OciCredentialSource {
  const authType = resolveAuthType(settings);
  const configFile = settings.configFile ?? defaultConfigFile();
  const profile = settings.profile ?? defaultProfile();
  const key = authType === "api_key" || authType === "security_token"
    ? `${authType}\0${configFile}\0${profile}`
    : authType;
  let source = sharedSources.get(key);
  if (!source) {
    switch (authType) {
      case "api_key":
      case "security_token":
        source = new ConfigFileCredentialSource(authType, configFile, profile);
        break;
      case "instance_principal":
        source = new InstancePrincipalCredentialSource();
        break;
      case "resource_principal":
        source = new ResourcePrincipalCredentialSource();
        break;
    }
    sharedSources.set(key, source);
  }
  return source;
}

/** Forget shared sources (tests). */
export function clearCredentialSources(): void {
  sharedSources.clear();
}
