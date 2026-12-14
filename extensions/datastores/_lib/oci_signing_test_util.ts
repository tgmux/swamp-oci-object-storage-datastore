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
 * Test-only: a throwaway API signing key and an OCI config file naming it,
 * so tests can sign real requests and an emulator can check them. Not
 * imported by oci.ts, so it is never bundled.
 */

import { join } from "jsr:@std/path@1";
import { createHash, generateKeyPairSync, type KeyObject } from "node:crypto";
import { clearCredentialSources } from "./oci_auth.ts";
import { clearNamespaceCache } from "./oci_client.ts";

export const TEST_USER = "ocid1.user.oc1..aaaatestuser";
export const TEST_API_TENANCY = "ocid1.tenancy.oc1..aaaatestapitenancy";

export interface TestApiKey {
  /** Directory holding the key and config; removed by `cleanup`. */
  dir: string;
  configFile: string;
  keyFile: string;
  fingerprint: string;
  keyId: string;
  publicKey: KeyObject;
  privateKey: KeyObject;
  /** For `OciEmulatorOptions.publicKeyFor`: accepts only this key. */
  publicKeyFor: (keyId: string) => KeyObject | undefined;
  cleanup(): Promise<void>;
}

/** The colon-separated MD5 fingerprint OCI shows for an API key. */
export function apiKeyFingerprint(publicKey: KeyObject): string {
  const der = publicKey.export({ type: "spki", format: "der" });
  return createHash("md5").update(der).digest("hex").match(/../g)!.join(":");
}

/**
 * Writes a fresh key pair and a config file with a `[DEFAULT]` profile
 * (region `eu-frankfurt-1`) plus whatever `extraProfiles` adds. Clears the
 * shared credential and namespace caches, so tests do not see each other's.
 */
export async function createTestApiKey(
  extraProfiles = "",
): Promise<TestApiKey> {
  clearCredentialSources();
  clearNamespaceCache();
  const dir = await Deno.makeTempDir({ prefix: "oci-test-key-" });
  const { publicKey, privateKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
  });
  const keyFile = join(dir, "oci_api_key.pem");
  await Deno.writeTextFile(
    keyFile,
    privateKey.export({ type: "pkcs8", format: "pem" }) as string,
  );
  const fingerprint = apiKeyFingerprint(publicKey);
  const configFile = join(dir, "config");
  await Deno.writeTextFile(
    configFile,
    [
      "[DEFAULT]",
      `user=${TEST_USER}`,
      `fingerprint=${fingerprint}`,
      `key_file=${keyFile}`,
      `tenancy=${TEST_API_TENANCY}`,
      "region=eu-frankfurt-1",
      "",
      extraProfiles,
    ].join("\n"),
  );
  const keyId = `${TEST_API_TENANCY}/${TEST_USER}/${fingerprint}`;
  return {
    dir,
    configFile,
    keyFile,
    fingerprint,
    keyId,
    publicKey,
    privateKey,
    publicKeyFor: (id) => id === keyId ? publicKey : undefined,
    cleanup: async () => {
      clearCredentialSources();
      clearNamespaceCache();
      await Deno.remove(dir, { recursive: true }).catch(() => {});
    },
  };
}
