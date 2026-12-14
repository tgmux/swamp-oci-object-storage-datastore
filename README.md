# @dodgy-cloud/oci-object-storage-datastore

A [swamp](https://github.com/systeminit/swamp) datastore that keeps a
repository's runtime data in an **Oracle Cloud Infrastructure (OCI) Object
Storage** bucket, through the native Object Storage API.

- **v2:** sync between a local cache and the bucket, with distributed locking on
  ETag preconditions (`if-none-match: *` to create, `if-match` to
  compare-and-swap).
- **v3:** the datastore-wide control plane (`_control/`) and `storage/1` chunk
  storage (`_blobs/`). Swamp ships the v3 commit-log replica through them, so
  OCI's S3 compatibility API and Customer Secret Keys are not needed. v3 runs on
  macOS and Linux.

`swamp datastore setup` and `swamp datastore status` check that the bucket
honours the ETag preconditions that locking depends on. If it doesn't, they
report the datastore unhealthy.

## Setup

```bash
swamp extension pull @dodgy-cloud/oci-object-storage-datastore

swamp datastore setup extension @dodgy-cloud/oci-object-storage-datastore \
  --config '{"bucket": "swamp-state", "prefix": "my-repo", "region": "eu-frankfurt-1"}' \
  --json
swamp datastore status --json
```

New datastores are set up as v3 by default. Pass `--format 2` to get v2.

### Config

| Key                | Default                                         | Meaning                                                                                                |
| ------------------ | ----------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `bucket`           | (required)                                      | Bucket name                                                                                            |
| `prefix`           | none                                            | Object name prefix, without leading or trailing `/`                                                    |
| `region`           | profile `region`, `OCI_CLI_REGION`, instance's  | Region identifier, e.g. `eu-frankfurt-1`                                                               |
| `namespaceName`    | `GET /n/`                                       | The tenancy's Object Storage namespace                                                                 |
| `endpoint`         | `https://objectstorage.<region>.<realm domain>` | Override for other realms, dedicated regions or private endpoints; https only (http only to localhost) |
| `auth`             | `OCI_CLI_AUTH`, else `api_key`                  | `api_key`, `security_token`, `instance_principal` or `resource_principal`                              |
| `configFile`       | `OCI_CLI_CONFIG_FILE`, else `~/.oci/config`     | OCI config file (`api_key`, `security_token`)                                                          |
| `profile`          | `OCI_CLI_PROFILE`, else `DEFAULT`               | Profile in that file                                                                                   |
| `pullConcurrency`  | 50                                              | Concurrent downloads during a pull                                                                     |
| `pushConcurrency`  | 25                                              | Concurrent uploads during a push                                                                       |
| `requestTimeoutMs` | 30000                                           | Per-request timeout; `SWAMP_OCI_REQUEST_TIMEOUT_MS` overrides                                          |

The realm domain is `oraclecloud.com`, except for the US and UK government
regions, `ap-chiyoda-1`, `ap-ibaraki-1`, `eu-frankfurt-2` and `eu-madrid-2`,
which get their realm's own; an instance principal reads it from the instance.
For any other realm, set `endpoint`.

Leave `auth`, `configFile` and `profile` out of a shared `.swamp.yaml`. Each
machine can then pick its own credentials through the environment: say, an API
key on a laptop and an instance principal in CI on OCI.

## Authentication

Every request is signed with OCI's HTTP signature scheme (RSA-SHA256). No
credential goes in the datastore config.

- **`api_key`**: a profile in the OCI config file, as written by
  `oci setup config`. It reads `user`, `tenancy`, `fingerprint`, `key_file` and,
  for an encrypted key, `pass_phrase`. In CI you can skip the file: set
  `OCI_CLI_USER`, `OCI_CLI_TENANCY`, `OCI_CLI_FINGERPRINT` and
  `OCI_CLI_KEY_FILE` (or `OCI_CLI_KEY_CONTENT`), plus `OCI_CLI_REGION`.
- **`security_token`**: a session made with
  `oci session authenticate --profile-name <p>`. When the session expires, the
  datastore says so; renew it with `oci session refresh --profile <p>`.
- **`instance_principal`**: on an OCI compute instance, the instance's
  certificate from the metadata service is exchanged for a token, which is
  refreshed before it expires.
- **`resource_principal`**: in OCI Functions and other services that set
  `OCI_RESOURCE_PRINCIPAL_VERSION=2.2`.

When OCI rejects a signature (401), the datastore reloads the credential once,
picking up a rotated key or refreshed token, then fails with what to check.

## Required policy

```
Allow group <group> to manage objects in compartment <compartment>
  where target.bucket.name = '<bucket>'
Allow group <group> to read buckets in compartment <compartment>
```

For instance or resource principals, write the policy for a dynamic group. When
the bucket is missing, or a policy doesn't allow access, OCI answers
`404 NotAuthorizedOrNotFound` in both cases. The datastore's errors name both
possibilities.

## Differences from the GCS datastore it was ported from

- **No Litestream replica target.** Litestream can't sign OCI native requests,
  so v3 runs "bridged": the replica goes through `storage()` and the control
  plane.
- **No `touch` in chunk storage.** OCI has no way to refresh an object's
  modification time without rewriting it, so swamp re-puts any chunk it keeps.
- **`has` lists a shard from two hashes up.** OCI prices all requests the same,
  so listing is cheaper than one HEAD per hash.
- **Copies wait on a work request.** Namespace migration copies objects with
  OCI's CopyObject, which runs asynchronously; the datastore polls the work
  request until it completes (up to 15 minutes per object).

## Development

```bash
deno task check
deno task test        # ~700 tests, against an in-process OCI emulator
deno task lint
deno task fmt
```

The emulator checks request signatures, so the provider tests exercise the real
signing path. To run the v3 hosting suite against a real bucket, set
`SWAMP_TEST_OCI_BUCKET` to a scratch bucket; `SWAMP_TEST_OCI_REGION` and
`SWAMP_TEST_OCI_NAMESPACE` are optional. The suite uses the credentials the OCI
CLI would.

## Licence

AGPL-3.0-or-later. Derived from `@swamp/gcs-datastore` (Copyright System
Initiative, Inc. and Elder Swamp Club, Inc.). Modified files carry a notice
saying so. See `LICENSE.txt`, `COPYING` and `COPYING-EXCEPTION`.
