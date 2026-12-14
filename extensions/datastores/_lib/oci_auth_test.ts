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
  createPublicKey,
  generateKeyPairSync,
  X509Certificate,
} from "node:crypto";
import {
  ConfigFileCredentialSource,
  credentialSourceFor,
  expandHome,
  InstancePrincipalCredentialSource,
  jwtExpiry,
  loadProfile,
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
