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
// Modified by dodgy-cloud: OCI attribute names.

import { trace } from "npm:@opentelemetry/api@1.9.0";

const TRACER_NAME = "@dodgy-cloud/oci-object-storage-datastore";

export function getTracer() {
  return trace.getTracer(TRACER_NAME);
}

export const Attr = {
  RPC_SYSTEM: "rpc.system",
  RPC_SERVICE: "rpc.service",
  RPC_METHOD: "rpc.method",
  OCI_BUCKET: "oci.objectstorage.bucket",
  OCI_OBJECT: "oci.objectstorage.object",
  OCI_REQUEST_ID: "oci.opc_request_id",
  HTTP_RESPONSE_STATUS_CODE: "http.response.status_code",
  HTTP_RESPONSE_BODY_SIZE: "http.response.body.size",
  ERROR_TYPE: "error.type",
  LOCK_KEY: "lock.key",
  LOCK_TIMEOUT_MS: "lock.timeout_ms",
  LOCK_TTL_MS: "lock.ttl_ms",
  LOCK_WAIT_DURATION_MS: "lock.wait_duration_ms",
  LOCK_CONTENDED: "lock.contended",
  LOCK_HOLDER: "lock.holder",
  DATASTORE_NAMESPACE: "datastore.namespace",
  DATASTORE_FILES_PULLED: "datastore.files_pulled",
  DATASTORE_FILES_PUSHED: "datastore.files_pushed",
  DATASTORE_FILES_DELETED: "datastore.files_deleted",
  DATASTORE_FAST_PATH_HIT: "datastore.fast_path_hit",
  DATASTORE_FILE: "datastore.file",
  DATASTORE_ENTRIES: "datastore.entries",
  DATASTORE_SHARDS: "datastore.shards",
  DATASTORE_SHARDS_WRITTEN: "datastore.shards_written",
  DATASTORE_SHARDS_REUSED: "datastore.shards_reused",
  DATASTORE_SHARDS_FETCHED: "datastore.shards_fetched",
  DATASTORE_CAS_RETRIES: "datastore.cas_retries",
  DATASTORE_ROWS: "datastore.rows",
  DATASTORE_NAMESPACES: "datastore.namespaces",
  DATASTORE_DRY_RUN: "datastore.dry_run",
  DATASTORE_FOREIGN_OBJECTS: "datastore.foreign_objects",
} as const;
