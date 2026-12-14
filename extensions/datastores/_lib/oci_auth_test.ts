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

import {
  assert,
  assertEquals,
  assertMatch,
  assertRejects,
  assertStringIncludes,
} from "jsr:@std/assert@1.0.19";
import { join } from "jsr:@std/path@1";
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  verify,
  X509Certificate,
} from "node:crypto";
import {
  ConfigFileCredentialSource,
  credentialSourceFor,
  expandHome,
  InstancePrincipalCredentialSource,
  jwtExpiry,
  loadProfile,
  OciCredentialError,
  parseOciConfig,
  pemBody,
  resolveAuthType,
  ResourcePrincipalCredentialSource,
  signRequest,
  tenancyFromCertificate,
  verifySignedRequest,
} from "./oci_auth.ts";
import { createTestApiKey, TEST_USER } from "./oci_signing_test_util.ts";
import {
  INSTANCE_INTERMEDIATE_CERT,
  INSTANCE_LEAF_CERT,
  INSTANCE_LEAF_KEY,
  TEST_TENANCY,
} from "./oci_test_fixtures.ts";

/** Runs `fn` with environment variables set, restoring them after. */
async function withEnv(
  vars: Record<string, string | undefined>,
  fn: () => Promise<void> | void,
): Promise<void> {
  const prior: Record<string, string | undefined> = {};
  for (const [k, v] of Object.entries(vars)) {
    prior[k] = Deno.env.get(k);
    if (v === undefined) Deno.env.delete(k);
    else Deno.env.set(k, v);
  }
  try {
    await fn();
  } finally {
    for (const [k, v] of Object.entries(prior)) {
      if (v === undefined) Deno.env.delete(k);
      else Deno.env.set(k, v);
    }
  }
}

/** Every OCI_CLI_* variable unset, so the host's own setup cannot leak in. */
const CLEAN_ENV = {
  OCI_CLI_AUTH: undefined,
  OCI_CLI_PROFILE: undefined,
  OCI_CLI_CONFIG_FILE: undefined,
  OCI_CONFIG_FILE: undefined,
  OCI_CLI_USER: undefined,
  OCI_CLI_TENANCY: undefined,
  OCI_CLI_FINGERPRINT: undefined,
  OCI_CLI_KEY_FILE: undefined,
  OCI_CLI_KEY_CONTENT: undefined,
  OCI_CLI_REGION: undefined,
};

function fakeJwt(payload: Record<string, unknown>): string {
  const b64 = (o: unknown) =>
    btoa(JSON.stringify(o)).replace(/\+/g, "-").replace(/\//g, "_").replace(
      /=+$/,
      "",
    );
  return `${b64({ alg: "RS256" })}.${b64(payload)}.sig`;
}

// ---------------------------------------------------------------------------
// Signing
// ---------------------------------------------------------------------------

Deno.test("signRequest: GET signs date, (request-target) and host", () => {
  const { publicKey, privateKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
  });
  const url = new URL(
    "https://objectstorage.eu-frankfurt-1.oraclecloud.com/n/ns/b/bkt/o/a%2Fb?x=1",
  );
  const headers = new Headers();
  signRequest("GET", url, headers, { keyId: "t/u/f", privateKey }, {
    now: new Date("2014-01-05T21:31:40Z"),
  });
  assertEquals(headers.get("date"), "Sun, 05 Jan 2014 21:31:40 GMT");
  const auth = headers.get("authorization")!;
  assertStringIncludes(auth, 'version="1"');
  assertStringIncludes(auth, 'keyId="t/u/f"');
  assertStringIncludes(auth, 'algorithm="rsa-sha256"');
  assertStringIncludes(auth, 'headers="date (request-target) host"');
  assertEquals(
    verifySignedRequest(
      "GET",
      url,
      headers,
      (id) => id === "t/u/f" ? publicKey : undefined,
    ),
    "t/u/f",
  );
  // The path is signed: another object does not verify.
  assertEquals(
    verifySignedRequest(
      "GET",
      new URL(url.href.replace("a%2Fb", "a%2Fc")),
      headers,
      () => publicKey,
    ),
    null,
  );
});

Deno.test("signRequest: POST signs the body headers, PUT does not", () => {
  const { publicKey, privateKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
  });
  const url = new URL("https://auth.eu-frankfurt-1.oraclecloud.com/v1/x509");
  const body = new TextEncoder().encode('{"a":1}');
  const post = new Headers({ "content-type": "application/json" });
  signRequest("POST", url, post, { keyId: "k", privateKey }, {
    body,
    signBody: true,
  });
  assertStringIncludes(
    post.get("authorization")!,
    'headers="date (request-target) host content-length content-type x-content-sha256"',
  );
  assertEquals(post.get("content-length"), String(body.length));
  assertEquals(
    post.get("x-content-sha256"),
    createHash("sha256").update(body).digest("base64"),
  );
  assertEquals(verifySignedRequest("POST", url, post, () => publicKey), "k");

  const put = new Headers();
  signRequest("PUT", url, put, { keyId: "k", privateKey }, {
    body,
    signBody: false,
  });
  assertStringIncludes(
    put.get("authorization")!,
    'headers="date (request-target) host"',
  );
  assertEquals(put.has("x-content-sha256"), false);
});

// ---------------------------------------------------------------------------
// Config file
// ---------------------------------------------------------------------------

Deno.test("parseOciConfig: profiles inherit DEFAULT; comments ignored", () => {
  const profiles = parseOciConfig([
    "# comment",
    "[DEFAULT]",
    "user = ocid1.user.oc1..default",
    "region=us-ashburn-1",
    "; another comment",
    "[OTHER]",
    "region=eu-frankfurt-1",
    "key_file=~/.oci/other.pem",
  ].join("\n"));
  assertEquals(profiles.get("DEFAULT")?.region, "us-ashburn-1");
  assertEquals(profiles.get("OTHER")?.region, "eu-frankfurt-1");
  assertEquals(profiles.get("OTHER")?.user, "ocid1.user.oc1..default");
  assertEquals(profiles.get("OTHER")?.key_file, "~/.oci/other.pem");
});

Deno.test("expandHome expands a leading ~ only", () => {
  const home = Deno.env.get("HOME")!;
  assertEquals(expandHome("~/.oci/key.pem"), `${home}/.oci/key.pem`);
  assertEquals(expandHome("/abs/~/x"), "/abs/~/x");
});

Deno.test("loadProfile: environment overrides apply on top of the file", async () => {
  const key = await createTestApiKey();
  try {
    await withEnv(
      { ...CLEAN_ENV, OCI_CLI_REGION: "ap-tokyo-1" },
      async () => {
        const profile = await loadProfile(key.configFile, "DEFAULT");
        assertEquals(profile.region, "ap-tokyo-1");
        assertEquals(profile.user, TEST_USER);
      },
    );
  } finally {
    await key.cleanup();
  }
});

Deno.test("loadProfile: a complete environment needs no config file", async () => {
  await withEnv({
    ...CLEAN_ENV,
    OCI_CLI_USER: "u",
    OCI_CLI_TENANCY: "t",
    OCI_CLI_FINGERPRINT: "f",
    OCI_CLI_KEY_FILE: "/k.pem",
  }, async () => {
    const profile = await loadProfile("/nonexistent/oci/config", "DEFAULT");
    assertEquals(profile.user, "u");
    assertEquals(profile.key_file, "/k.pem");
  });
});

Deno.test("loadProfile: missing file or profile says what to do", async () => {
  await withEnv(CLEAN_ENV, async () => {
    await assertRejects(
      () => loadProfile("/nonexistent/oci/config", "DEFAULT"),
      Error,
      "oci setup config",
    );
  });
  const key = await createTestApiKey();
  try {
    await withEnv(CLEAN_ENV, async () => {
      await assertRejects(
        () => loadProfile(key.configFile, "NOPE"),
        Error,
        "it has: DEFAULT",
      );
    });
  } finally {
    await key.cleanup();
  }
});

Deno.test("api_key source: keyId is tenancy/user/fingerprint; region from profile", async () => {
  const key = await createTestApiKey();
  try {
    await withEnv(CLEAN_ENV, async () => {
      const source = new ConfigFileCredentialSource(
        "api_key",
        key.configFile,
        "DEFAULT",
      );
      const identity = await source.identity();
      assertEquals(identity.keyId, key.keyId);
      assertEquals((await source.location()).region, "eu-frankfurt-1");
      // The key it loaded is the one in key_file.
      assertEquals(
        createPublicKey(identity.privateKey).export({
          type: "spki",
          format: "pem",
        }),
        key.publicKey.export({ type: "spki", format: "pem" }),
      );
    });
  } finally {
    await key.cleanup();
  }
});

Deno.test("api_key source: an encrypted key loads with pass_phrase", async () => {
  const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const dir = await Deno.makeTempDir();
  try {
    const keyFile = join(dir, "key.pem");
    await Deno.writeTextFile(
      keyFile,
      privateKey.export({
        type: "pkcs8",
        format: "pem",
        cipher: "aes-256-cbc",
        passphrase: "hunter2",
      }) as string,
    );
    const configFile = join(dir, "config");
    const lines = (pass?: string) =>
      [
        "[DEFAULT]",
        "user=u",
        "tenancy=t",
        "fingerprint=f",
        `key_file=${keyFile}`,
        ...(pass ? [`pass_phrase=${pass}`] : []),
      ].join("\n");
    await withEnv(CLEAN_ENV, async () => {
      await Deno.writeTextFile(configFile, lines("hunter2"));
      const ok = new ConfigFileCredentialSource(
        "api_key",
        configFile,
        "DEFAULT",
      );
      assertEquals((await ok.identity()).keyId, "t/u/f");

      await Deno.writeTextFile(configFile, lines());
      const missing = new ConfigFileCredentialSource(
        "api_key",
        configFile,
        "DEFAULT",
      );
      await assertRejects(() => missing.identity(), Error, "pass_phrase");
    });
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("security_token source: keyId is ST$<token>; an expired token says how to refresh", async () => {
  const key = await createTestApiKey();
  try {
    const tokenFile = join(key.dir, "token");
    await Deno.writeTextFile(
      key.configFile,
      `\n[SESSION]\nsecurity_token_file=${tokenFile}\n`,
      { append: true },
    );
    await withEnv(CLEAN_ENV, async () => {
      const live = fakeJwt({ exp: Math.floor(Date.now() / 1000) + 3600 });
      await Deno.writeTextFile(tokenFile, `${live}\n`);
      const source = new ConfigFileCredentialSource(
        "security_token",
        key.configFile,
        "SESSION",
      );
      assertEquals((await source.identity()).keyId, `ST$${live}`);

      await Deno.writeTextFile(
        tokenFile,
        fakeJwt({ exp: Math.floor(Date.now() / 1000) - 60 }),
      );
      source.invalidate();
      await assertRejects(
        () => source.identity(),
        Error,
        "oci session refresh --profile SESSION",
      );

      const noToken = new ConfigFileCredentialSource(
        "security_token",
        key.configFile,
        "DEFAULT",
      );
      await assertRejects(
        () => noToken.identity(),
        Error,
        "no security_token_file",
      );
    });
  } finally {
    await key.cleanup();
  }
});

Deno.test("resolveAuthType: config, then OCI_CLI_AUTH, then api_key", async () => {
  await withEnv({ ...CLEAN_ENV }, () => {
    assertEquals(resolveAuthType({}), "api_key");
  });
  await withEnv({ ...CLEAN_ENV, OCI_CLI_AUTH: "instance_principal" }, () => {
    assertEquals(resolveAuthType({}), "instance_principal");
    assertEquals(
      resolveAuthType({ auth: "security_token" }),
      "security_token",
    );
  });
  await withEnv({ ...CLEAN_ENV, OCI_CLI_AUTH: "bogus" }, () => {
    assertEquals(resolveAuthType({}), "api_key");
  });
});

Deno.test("credentialSourceFor shares one source per setting", async () => {
  await withEnv(CLEAN_ENV, () => {
    const a = credentialSourceFor({ configFile: "/x", profile: "A" });
    assert(a === credentialSourceFor({ configFile: "/x", profile: "A" }));
    assert(a !== credentialSourceFor({ configFile: "/x", profile: "B" }));
    assertEquals(
      credentialSourceFor({ auth: "instance_principal" }).authType,
      "instance_principal",
    );
  });
});

Deno.test("jwtExpiry reads exp, or undefined", () => {
  assertEquals(jwtExpiry(fakeJwt({ exp: 1234 })), 1234);
  assertEquals(jwtExpiry("not-a-jwt"), undefined);
  assertEquals(jwtExpiry(fakeJwt({ sub: "x" })), undefined);
});

// ---------------------------------------------------------------------------
// Instance principals
// ---------------------------------------------------------------------------

Deno.test("tenancyFromCertificate reads OU=opc-tenant", () => {
  assertEquals(
    tenancyFromCertificate(new X509Certificate(INSTANCE_LEAF_CERT)),
    TEST_TENANCY,
  );
});

Deno.test({
  name:
    "instance principal: exchanges the IMDS certificate for a token signed with a session key",
  sanitizeResources: false,
  fn: async () => {
    const leaf = new X509Certificate(INSTANCE_LEAF_CERT);
    const leafPublic = leaf.publicKey;
    const token = fakeJwt({ exp: Math.floor(Date.now() / 1000) + 1200 });
    let federationCalls = 0;
    let sessionPublicPem: string | undefined;
    const imdsSeen: string[] = [];
    const server = Deno.serve(
      { port: 0, hostname: "127.0.0.1", onListen() {} },
      async (req) => {
        const url = new URL(req.url);
        if (url.pathname.startsWith("/opc/v2/")) {
          imdsSeen.push(url.pathname);
          if (req.headers.get("authorization") !== "Bearer Oracle") {
            return new Response("missing IMDS header", { status: 401 });
          }
          switch (url.pathname) {
            case "/opc/v2/identity/cert.pem":
              return new Response(INSTANCE_LEAF_CERT);
            case "/opc/v2/identity/key.pem":
              return new Response(INSTANCE_LEAF_KEY);
            case "/opc/v2/identity/intermediate.pem":
              return new Response(INSTANCE_INTERMEDIATE_CERT);
            case "/opc/v2/instance/regionInfo":
              return Response.json({
                realmKey: "oc1",
                realmDomainComponent: "oraclecloud.com",
                regionKey: "FRA",
                regionIdentifier: "eu-frankfurt-1",
              });
          }
          return new Response(null, { status: 404 });
        }
        if (url.pathname === "/v1/x509" && req.method === "POST") {
          federationCalls++;
          const expectedKeyId = `${TEST_TENANCY}/fed-x509/${leaf.fingerprint}`;
          const keyId = verifySignedRequest(
            "POST",
            url,
            req.headers,
            (id) => id === expectedKeyId ? leafPublic : undefined,
          );
          if (keyId === null) {
            return new Response("bad signature", { status: 401 });
          }
          const body = await req.json();
          assertEquals(body.certificate, pemBody(INSTANCE_LEAF_CERT));
          assertEquals(body.intermediateCertificates, [
            pemBody(INSTANCE_INTERMEDIATE_CERT),
          ]);
          assertEquals(body.purpose, "DEFAULT");
          sessionPublicPem = body.publicKey;
          return Response.json({ token });
        }
        return new Response(null, { status: 404 });
      },
    );
    try {
      const base = `http://127.0.0.1:${(server.addr as Deno.NetAddr).port}`;
      const source = new InstancePrincipalCredentialSource({
        imdsBase: `${base}/opc/v2`,
        federationEndpoint: `${base}/v1/x509`,
      });
      assertEquals(await source.location(), {
        region: "eu-frankfurt-1",
        realmDomain: "oraclecloud.com",
      });
      const identity = await source.identity();
      assertEquals(identity.keyId, `ST$${token}`);
      // The request key is the session key whose public half was sent.
      assertEquals(
        pemBody(
          createPublicKey(identity.privateKey).export({
            type: "spki",
            format: "pem",
          }) as string,
        ),
        sessionPublicPem,
      );
      // Cached until near expiry.
      await source.identity();
      assertEquals(federationCalls, 1);
      // A rejection drops it; the next call fetches a new token.
      source.invalidate();
      await source.identity();
      assertEquals(federationCalls, 2);
      assert(imdsSeen.includes("/opc/v2/identity/cert.pem"));
    } finally {
      await server.shutdown();
    }
  },
});

Deno.test({
  name: "instance principal: no IMDS reachable says where it works",
  sanitizeResources: false,
  fn: async () => {
    // A port nothing listens on.
    const listener = Deno.listen({ hostname: "127.0.0.1", port: 0 });
    const port = (listener.addr as Deno.NetAddr).port;
    listener.close();
    const source = new InstancePrincipalCredentialSource({
      imdsBase: `http://127.0.0.1:${port}/opc/v2`,
    });
    await assertRejects(
      () => source.identity(),
      Error,
      "only on an OCI compute instance",
    );
  },
});

// ---------------------------------------------------------------------------
// Resource principals
// ---------------------------------------------------------------------------

Deno.test("resource principal 2.2: token and key from values or files", async () => {
  const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const pem = privateKey.export({ type: "pkcs8", format: "pem" }) as string;
  const rpst = fakeJwt({ exp: Math.floor(Date.now() / 1000) + 3600 });
  const dir = await Deno.makeTempDir();
  try {
    await Deno.writeTextFile(join(dir, "rpst"), rpst);
    await Deno.writeTextFile(join(dir, "key.pem"), pem);
    for (
      const [tokenVar, keyVar] of [
        [rpst, pem],
        [join(dir, "rpst"), join(dir, "key.pem")],
      ]
    ) {
      await withEnv({
        OCI_RESOURCE_PRINCIPAL_VERSION: "2.2",
        OCI_RESOURCE_PRINCIPAL_RPST: tokenVar,
        OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM: keyVar,
        OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM_PASSPHRASE: undefined,
        OCI_RESOURCE_PRINCIPAL_REGION: "us-phoenix-1",
      }, async () => {
        const source = new ResourcePrincipalCredentialSource();
        assertEquals((await source.identity()).keyId, `ST$${rpst}`);
        assertEquals((await source.location()).region, "us-phoenix-1");
      });
    }
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("resource principal: unsupported or missing version is explained", async () => {
  await withEnv({ OCI_RESOURCE_PRINCIPAL_VERSION: undefined }, async () => {
    await assertRejects(
      () => new ResourcePrincipalCredentialSource().identity(),
      Error,
      "only available inside OCI services",
    );
  });
  await withEnv({ OCI_RESOURCE_PRINCIPAL_VERSION: "1.1" }, async () => {
    const err = await assertRejects(() =>
      new ResourcePrincipalCredentialSource().identity()
    );
    assertMatch((err as Error).message, /version 1\.1 is not supported/);
  });
});

// ---------------------------------------------------------------------------
// Known answers: Oracle's published signing test values
// ---------------------------------------------------------------------------

// The test key and signing strings from "Request Signatures", Test Values,
// https://docs.oracle.com/en-us/iaas/Content/API/Concepts/signingrequests.htm
// Oracle publishes them for testing signing code. The page gives no
// signature bytes, so a signature made here is checked with plain RSA
// verification against Oracle's signing string, not with this module's own
// verifier: a canonicalisation mistake shared by signer and verifier fails.
const ORACLE_TEST_KEY = `-----BEGIN RSA PRIVATE KEY-----
MIICXgIBAAKBgQDCFENGw33yGihy92pDjZQhl0C36rPJj+CvfSC8+q28hxA161QF
NUd13wuCTUcq0Qd2qsBe/2hFyc2DCJJg0h1L78+6Z4UMR7EOcpfdUE9Hf3m/hs+F
UR45uBJeDK1HSFHD8bHKD6kv8FPGfJTotc+2xjJwoYi+1hqp1fIekaxsyQIDAQAB
AoGBAJR8ZkCUvx5kzv+utdl7T5MnordT1TvoXXJGXK7ZZ+UuvMNUCdN2QPc4sBiA
QWvLw1cSKt5DsKZ8UETpYPy8pPYnnDEz2dDYiaew9+xEpubyeW2oH4Zx71wqBtOK
kqwrXa/pzdpiucRRjk6vE6YY7EBBs/g7uanVpGibOVAEsqH1AkEA7DkjVH28WDUg
f1nqvfn2Kj6CT7nIcE3jGJsZZ7zlZmBmHFDONMLUrXR/Zm3pR5m0tCmBqa5RK95u
412jt1dPIwJBANJT3v8pnkth48bQo/fKel6uEYyboRtA5/uHuHkZ6FQF7OUkGogc
mSJluOdc5t6hI1VsLn0QZEjQZMEOWr+wKSMCQQCC4kXJEsHAve77oP6HtG/IiEn7
kpyUXRNvFsDE0czpJJBvL/aRFUJxuRK91jhjC68sA7NsKMGg5OXb5I5Jj36xAkEA
gIT7aFOYBFwGgQAQkWNKLvySgKbAZRTeLBacpHMuQdl1DfdntvAyqpAZ0lY0RKmW
G6aFKaqQfOXKCyWoUiVknQJAXrlgySFci/2ueKlIE1QqIiLSZ8V8OlpFLRnb1pzI
7U1yQXnTAEFYM560yJlzUpOb1V4cScGd365tiSMvxLOvTA==
-----END RSA PRIVATE KEY-----`;
const ORACLE_TEST_DATE = "Thu, 05 Jan 2014 21:31:40 GMT";

function oracleSignature(headers: Headers): { names: string; sig: string } {
  const auth = headers.get("authorization")!;
  return {
    names: /headers="([^"]+)"/.exec(auth)![1],
    sig: /signature="([^"]+)"/.exec(auth)![1],
  };
}

Deno.test("signRequest: matches Oracle's published GET signing string", () => {
  const privateKey = createPrivateKey(ORACLE_TEST_KEY);
  const url = new URL(
    "https://iaas.us-phoenix-1.oraclecloud.com/20160918/instances" +
      "?availabilityDomain=Pjwf%3A%20PHX-AD-1" +
      "&compartmentId=ocid1.compartment.oc1..aaaaaaaam3we6vgnherjq5q2i" +
      "dnccdflvjsnog7mlr6rtdb25gilchfeyjxa&displayName=TeamXInstances&" +
      "volumeId=ocid1.volume.oc1.phx.abyhqljrgvttnlx73nmrwfaux7kcvzfs3s66izvxf2h" +
      "4lgvyndsdsnoiwr5q",
  );
  const headers = new Headers({ date: ORACLE_TEST_DATE });
  signRequest("GET", url, headers, { keyId: "t/u/f", privateKey });
  // Oracle's signing string, its display line breaks removed.
  const expected = [
    `date: ${ORACLE_TEST_DATE}`,
    "(request-target): get /20160918/instances?availabilityDomain=Pjwf%3A%20PH" +
    "X-AD-1&compartmentId=ocid1.compartment.oc1..aaaaaaaam3we6vgnherjq5q2i" +
    "dnccdflvjsnog7mlr6rtdb25gilchfeyjxa&displayName=TeamXInstances&" +
    "volumeId=ocid1.volume.oc1.phx.abyhqljrgvttnlx73nmrwfaux7kcvzfs3s66izvxf2h" +
    "4lgvyndsdsnoiwr5q",
    "host: iaas.us-phoenix-1.oraclecloud.com",
  ].join("\n");
  const { names, sig } = oracleSignature(headers);
  assertEquals(names, "date (request-target) host");
  assert(
    verify(
      "sha256",
      new TextEncoder().encode(expected),
      createPublicKey(privateKey),
      Uint8Array.from(atob(sig), (c) => c.charCodeAt(0)),
    ),
    "signature does not verify against Oracle's signing string",
  );
});

Deno.test("signRequest: matches Oracle's published POST signing string layout", () => {
  const privateKey = createPrivateKey(ORACLE_TEST_KEY);
  const url = new URL(
    "https://iaas.us-phoenix-1.oraclecloud.com/20160918/volumeAttachments",
  );
  const body = new TextEncoder().encode(JSON.stringify({
    compartmentId: "ocid1.compartment.oc1..example",
    instanceId: "ocid1.instance.oc1.phx.example",
    volumeId: "ocid1.volume.oc1.phx.example",
  }));
  const headers = new Headers({
    date: ORACLE_TEST_DATE,
    "content-type": "application/json",
  });
  signRequest("POST", url, headers, { keyId: "t/u/f", privateKey }, {
    body,
    signBody: true,
  });
  // Oracle's POST signing string, with this body's length and digest (the
  // page's body has placeholder OCIDs, so its digest cannot be matched).
  const expected = [
    `date: ${ORACLE_TEST_DATE}`,
    "(request-target): post /20160918/volumeAttachments",
    "host: iaas.us-phoenix-1.oraclecloud.com",
    `content-length: ${body.byteLength}`,
    "content-type: application/json",
    `x-content-sha256: ${createHash("sha256").update(body).digest("base64")}`,
  ].join("\n");
  const { names, sig } = oracleSignature(headers);
  assertEquals(
    names,
    "date (request-target) host content-length content-type x-content-sha256",
  );
  assert(
    verify(
      "sha256",
      new TextEncoder().encode(expected),
      createPublicKey(privateKey),
      Uint8Array.from(atob(sig), (c) => c.charCodeAt(0)),
    ),
    "signature does not verify against Oracle's signing string",
  );
});

// ---------------------------------------------------------------------------
// Shared loads, transient failures and refresh
// ---------------------------------------------------------------------------

/** A fake IMDS and auth service whose federation answers are scripted. */
function fakeInstanceServices(
  federate: () => Response | Promise<Response>,
): { base: string; calls: () => number; close: () => Promise<void> } {
  let calls = 0;
  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen() {} },
    async (req) => {
      const path = new URL(req.url).pathname;
      switch (path) {
        case "/opc/v2/identity/cert.pem":
          return new Response(INSTANCE_LEAF_CERT);
        case "/opc/v2/identity/key.pem":
          return new Response(INSTANCE_LEAF_KEY);
        case "/opc/v2/identity/intermediate.pem":
          return new Response(INSTANCE_INTERMEDIATE_CERT);
        case "/v1/x509":
          calls++;
          await req.arrayBuffer();
          return await federate();
      }
      return new Response(null, { status: 404 });
    },
  );
  return {
    base: `http://127.0.0.1:${(server.addr as Deno.NetAddr).port}`,
    calls: () => calls,
    close: () => server.shutdown(),
  };
}

Deno.test({
  name:
    "instance principal: one caller's abort does not fail another waiting on the same load",
  sanitizeResources: false,
  fn: async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => release = r);
    const token = fakeJwt({ exp: Math.floor(Date.now() / 1000) + 3600 });
    const svc = fakeInstanceServices(async () => {
      await gate;
      return Response.json({ token });
    });
    try {
      const source = new InstancePrincipalCredentialSource({
        imdsBase: `${svc.base}/opc/v2`,
        federationEndpoint: `${svc.base}/v1/x509`,
      });
      const controller = new AbortController();
      const a = source.identity(controller.signal);
      const b = source.identity();
      controller.abort(new DOMException("cancelled", "AbortError"));
      await assertRejects(() => a);
      release();
      assertEquals((await b).keyId, `ST$${token}`);
      assertEquals(svc.calls(), 1);
    } finally {
      release();
      await svc.close();
    }
  },
});

Deno.test({
  name:
    "instance principal: a 503 from the auth service is transient; a failed early refresh keeps the valid token",
  sanitizeResources: false,
  fn: async () => {
    // Expires in 4 minutes: inside the 5-minute refresh margin, still valid.
    const token = fakeJwt({ exp: Math.floor(Date.now() / 1000) + 240 });
    let fail = false;
    const svc = fakeInstanceServices(() =>
      fail ? new Response("busy", { status: 503 }) : Response.json({ token })
    );
    try {
      const source = new InstancePrincipalCredentialSource({
        imdsBase: `${svc.base}/opc/v2`,
        federationEndpoint: `${svc.base}/v1/x509`,
      });
      assertEquals((await source.identity()).keyId, `ST$${token}`);
      fail = true;
      // The refresh fails, but the token it would replace still works.
      assertEquals((await source.identity()).keyId, `ST$${token}`);
      assertEquals(svc.calls(), 2);
      // With nothing to fall back on, the failure surfaces, marked transient.
      source.invalidate();
      const err = await assertRejects(() => source.identity());
      assert(err instanceof OciCredentialError);
      assertEquals(err.transient, true);
    } finally {
      await svc.close();
    }
  },
});

Deno.test("resource principal: a token without exp is cached, not reloaded per request", async () => {
  const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const pem = privateKey.export({ type: "pkcs8", format: "pem" }) as string;
  const dir = await Deno.makeTempDir();
  try {
    const tokenFile = join(dir, "rpst");
    await Deno.writeTextFile(tokenFile, fakeJwt({ sub: "first" }));
    await withEnv({
      OCI_RESOURCE_PRINCIPAL_VERSION: "2.2",
      OCI_RESOURCE_PRINCIPAL_RPST: tokenFile,
      OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM: pem,
      OCI_RESOURCE_PRINCIPAL_PRIVATE_PEM_PASSPHRASE: undefined,
    }, async () => {
      const source = new ResourcePrincipalCredentialSource();
      const first = (await source.identity()).keyId;
      await Deno.writeTextFile(tokenFile, fakeJwt({ sub: "second" }));
      assertEquals((await source.identity()).keyId, first);
      source.invalidate();
      assert((await source.identity()).keyId !== first);
    });
  } finally {
    await Deno.remove(dir, { recursive: true });
  }
});

Deno.test("loadProfile: OCI_CLI_REGION alone keeps the missing-profile reason", async () => {
  await withEnv(
    { ...CLEAN_ENV, OCI_CLI_REGION: "eu-frankfurt-1" },
    async () => {
      await assertRejects(
        () => loadProfile("/nonexistent/oci/config", "DEFAULT"),
        Error,
        "does not exist",
      );
    },
  );
});
