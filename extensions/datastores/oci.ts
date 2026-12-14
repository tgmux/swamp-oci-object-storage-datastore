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
// Modified by dodgy-cloud: ported from @swamp/gcs-datastore to OCI Object
// Storage.

/**
 * Swamp datastore backend that stores repository state in Oracle Cloud
 * Infrastructure (OCI) Object Storage, through its native API.
 *
 * Provides distributed locking via ETag preconditions (`if-none-match: *`,
 * `if-match`) and bidirectional sync between a local cache directory and a
 * bucket. Hosts swamp's v3 datastore format by shipping the commit-log
 * replica through its own chunk storage and control plane.
 *
 * @module
 */

import { z } from "npm:zod@4.6.7";
import { join } from "jsr:@std/path@1.1.4";
import type {
  CatalogExportEntry,
  CatalogExportRow,
  DatastoreHealthResult,
  DatastoreProvider,
  DatastoreStorage,
  DatastoreSyncService,
  DatastoreVerifier,
  DistributedLock,
  LockInfo,
  LockOptions,
  SyncCapabilities,
  WritableDatastoreControlPlaneStore,
} from "./_lib/interfaces.ts";
import {
  NotFoundError,
  OCI_REGION_RE,
  OciClient,
  type OciClientConfig,
} from "./_lib/oci_client.ts";
import { OCI_AUTH_TYPES } from "./_lib/oci_auth.ts";
import { OciLock } from "./_lib/oci_lock.ts";
import { OciDatastoreVerifier } from "./_lib/oci_verifier.ts";
import { OciCacheSyncService } from "./_lib/oci_cache_sync.ts";
import { OciDatastoreControlPlaneStore } from "./_lib/oci_control_plane.ts";
import { OciChunkStorage } from "./_lib/oci_storage.ts";

export type {
  CatalogExportEntry,
  CatalogExportRow,
  DatastoreHealthResult,
  DatastoreProvider,
  DatastoreSyncService,
  DatastoreVerifier,
  DistributedLock,
  LockInfo,
  LockOptions,
  SyncCapabilities,
};

// ---------------------------------------------------------------------------
// Config schema
// ---------------------------------------------------------------------------

// OCI bucket names: 1-256 letters, numbers, hyphens, underscores and periods.
const OCI_BUCKET_NAME_RE = /^[A-Za-z0-9._-]{1,256}$/;

/**
 * True when an endpoint is acceptable: https, or http to a loopback host
 * (emulators). Requests are signed, but an object upload's body is not, so
 * plain http elsewhere would let the network alter what is stored. No
 * userinfo, query or fragment: the client appends paths to the endpoint.
 */
function endpointAcceptable(value: string): boolean {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return false;
  }
  if (url.username || url.password || url.search || url.hash) return false;
  if (url.protocol === "https:") return true;
  return url.protocol === "http:" &&
    ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
}

const ociConfigSchema = z.object({
  bucket: z.string()
    .regex(
      OCI_BUCKET_NAME_RE,
      "Bucket names must be 1-256 characters of letters, numbers, " +
        "hyphens, underscores and periods",
    )
    .refine((b) => b !== "." && b !== "..", 'Bucket name cannot be "." or ".."')
    .describe("OCI Object Storage bucket name"),
  prefix: z.string().optional()
    .refine(
      (p) =>
        p === undefined ||
        (p !== "" &&
          !p.split("/").some((s) => s === "" || s === "." || s === "..")),
      'Prefix must not be empty, have a leading, trailing or repeated "/", ' +
        'or a "." or ".." segment',
    )
    .describe("Object name prefix within the bucket"),
  // Not `namespace`: swamp reads that key of a datastore config as its own
  // datastore namespace (the path prefix shared repos sync under).
  namespaceName: z.string().regex(/^[a-z0-9]+$/).optional()
    .describe(
      "Object Storage namespace of the tenancy (read from the API when " +
        "omitted)",
    ),
  region: z.string()
    .regex(
      OCI_REGION_RE,
      "Region must be a region identifier such as eu-frankfurt-1",
    )
    .optional()
    .describe(
      "Region identifier, e.g. eu-frankfurt-1 (defaults to the profile's " +
        "region, OCI_CLI_REGION or the instance's region)",
    ),
  endpoint: z.string().url()
    .refine(endpointAcceptable, {
      message: "Endpoint must be an https URL with no credentials, query or " +
        "fragment (plain http only to localhost)",
    })
    .optional()
    .describe(
      "Object Storage endpoint URL, overriding the one built from the " +
        "region (for other realms, private endpoints or emulators)",
    ),
  auth: z.enum(OCI_AUTH_TYPES).optional()
    .describe(
      "How to authenticate: api_key, security_token, instance_principal or " +
        "resource_principal. Defaults to OCI_CLI_AUTH, else api_key. Leave " +
        "it out of a shared config so each machine can choose.",
    ),
  configFile: z.string().optional()
    .describe(
      "OCI config file for api_key and security_token (default " +
        "OCI_CLI_CONFIG_FILE, else ~/.oci/config)",
    ),
  profile: z.string().optional()
    .describe(
      "Profile of the OCI config file (default OCI_CLI_PROFILE, else " +
        "DEFAULT)",
    ),
  pullConcurrency: z.number().int().min(1).max(1000).optional()
    .describe(
      "Maximum concurrent downloads during pull. Default: 50",
    ),
  pushConcurrency: z.number().int().min(1).max(1000).optional()
    .describe(
      "Maximum concurrent uploads during push. Default: 25",
    ),
  requestTimeoutMs: z.number().int().min(1000).max(600_000).optional()
    .describe(
      "Per-request timeout in milliseconds. Default: 30000. " +
        "Override with SWAMP_OCI_REQUEST_TIMEOUT_MS env var.",
    ),
});

type OciDatastoreProviderConfig = z.infer<typeof ociConfigSchema>;

// ---------------------------------------------------------------------------
// OCI Datastore Provider
// ---------------------------------------------------------------------------

class OciDatastoreProviderImpl implements DatastoreProvider {
  private readonly config: OciDatastoreProviderConfig;

  /**
   * No namespaced pull or push moves `_control/writer/` (or the v3 lineage
   * under `_control/lineage/`): the root-to-namespace control-plane migration
   * skips them.
   */
  readonly datastoreWideLease = true;

  constructor(config: OciDatastoreProviderConfig) {
    this.config = config;
  }

  private ociClientConfig(): OciClientConfig {
    return {
      bucket: this.config.bucket,
      prefix: this.config.prefix,
      namespace: this.config.namespaceName,
      region: this.config.region,
      endpoint: this.config.endpoint,
      auth: this.config.auth,
      configFile: this.config.configFile,
      profile: this.config.profile,
      defaultRequestTimeoutMs: this.config.requestTimeoutMs,
    };
  }

  createLock(_datastorePath: string, options?: LockOptions): DistributedLock {
    const oci = new OciClient(this.ociClientConfig());
    return new OciLock(oci, options);
  }

  createVerifier(): DatastoreVerifier {
    return new OciDatastoreVerifier(this.ociClientConfig());
  }

  createSyncService(
    _repoDir: string,
    cachePath: string,
  ): DatastoreSyncService {
    const oci = new OciClient(this.ociClientConfig());
    return new OciCacheSyncService(oci, cachePath, {
      pullConcurrency: this.config.pullConcurrency,
      pushConcurrency: this.config.pushConcurrency,
    });
  }

  datastoreControlPlaneStore(): WritableDatastoreControlPlaneStore {
    return new OciDatastoreControlPlaneStore(
      new OciClient(this.ociClientConfig()),
    );
  }

  /**
   * Chunk storage for v3. This datastore declares no `replicaTarget()`:
   * Litestream cannot sign OCI native API requests, so swamp ships the v3
   * commit-log replica through this storage and the control plane instead.
   */
  storage(): DatastoreStorage {
    return new OciChunkStorage(new OciClient(this.ociClientConfig()));
  }

  resolveDatastorePath(repoDir: string): string {
    return join(repoDir, ".swamp");
  }

  resolveCachePath(_repoDir: string): string | undefined {
    // Let swamp core determine the cache path based on repoId.
    return undefined;
  }

  async registerNamespace(
    _datastorePath: string,
    namespace: string,
    repoId: string,
  ): Promise<void> {
    const oci = new OciClient(this.ociClientConfig());
    if (/[/\\]|^\.\.?$|\.\.[\\/]/.test(namespace) || namespace.includes("\0")) {
      throw new Error(
        `Invalid namespace "${namespace}": must not contain path separators, "..", or null bytes`,
      );
    }
    const key = `${namespace}/.namespace.json`;

    // Read-before-write: detect conflicts before the create-only write.
    try {
      const { data } = await oci.getObject(key);
      const text = new TextDecoder().decode(data);
      const existing = JSON.parse(text) as {
        namespace: string;
        repoId: string;
        registeredAt: string;
      };
      if (existing.repoId !== repoId) {
        throw new Error(
          `Namespace "${namespace}" is already registered by repo ${existing.repoId}`,
        );
      }
      // Same repoId — idempotent re-registration, update timestamp
      const manifest = JSON.stringify(
        { namespace, repoId, registeredAt: new Date().toISOString() },
        null,
        2,
      );
      await oci.putObject(key, new TextEncoder().encode(manifest));
      return;
    } catch (err) {
      if (!(err instanceof NotFoundError)) throw err;
    }

    // No existing manifest — create with an atomic first-writer-wins guard
    // (if-none-match: *). The read-before-write above covers the sequential
    // case; this conditional write settles concurrent registrations.
    const manifest = JSON.stringify(
      { namespace, repoId, registeredAt: new Date().toISOString() },
      null,
      2,
    );
    const body = new TextEncoder().encode(manifest);
    const created = await oci.putObjectConditional(key, body);
    if (created !== null) return;

    // Conditional write raced with another writer — re-check ownership
    const { data } = await oci.getObject(key);
    const text = new TextDecoder().decode(data);
    const existing = JSON.parse(text) as {
      namespace: string;
      repoId: string;
      registeredAt: string;
    };
    if (existing.repoId !== repoId) {
      throw new Error(
        `Namespace "${namespace}" is already registered by repo ${existing.repoId}`,
      );
    }
    await oci.putObject(key, body);
  }

  async listNamespaces(_datastorePath: string): Promise<string[]> {
    const oci = new OciClient(this.ociClientConfig());
    const entries = await oci.listAllObjects();
    const namespaces: string[] = [];
    for (const entry of entries) {
      if (entry.key.endsWith("/.namespace.json")) {
        const ns = entry.key.slice(
          0,
          entry.key.length - "/.namespace.json".length,
        );
        if (ns) namespaces.push(ns);
      }
    }
    return namespaces;
  }
}

// ---------------------------------------------------------------------------
// Extension export
// ---------------------------------------------------------------------------

/**
 * Extension entrypoint registered with swamp. Declares the datastore type,
 * its configuration schema, and the factory used to instantiate a provider.
 */
export const datastore = {
  type: "@dodgy-cloud/oci-object-storage-datastore",
  name: "OCI Object Storage",
  description:
    "Store data in an Oracle Cloud Infrastructure Object Storage bucket with " +
    "local cache synchronization. Provides distributed locking via ETag " +
    "preconditions and bidirectional sync between a local cache directory " +
    "and the bucket, and hosts swamp's v3 datastore format.",
  configSchema: ociConfigSchema,
  createProvider(config: Record<string, unknown>): DatastoreProvider {
    const parsed = ociConfigSchema.parse(config);
    return new OciDatastoreProviderImpl(parsed);
  },
};
