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

import { assert, assertEquals, assertRejects } from "jsr:@std/assert@1.0.19";
import { join } from "jsr:@std/path@1";
import { isForeignModelMark, OciCacheSyncService } from "./oci_cache_sync.ts";
import type { OciClient } from "./oci_client.ts";
import {
  type OciEmulatorState,
  withOciEmulator,
} from "./oci_emulator_test_util.ts";

// Concurrent step pushes on one service (swamp-club#5586): serve runs every
// step of a fanned-out workflow on one sync service and one cache, and each
// step's preparePush runs outside the global lock while its peers' marks are
// still live. These cases drive the real client against a local emulator. The
// S3 tests run the same cases.
//
// No conformance helper covers push scoping or concurrent prepares, so these
// cases assert on the requests the emulator saw directly.
const opts = {};

type Svc = OciCacheSyncService;

interface Conn {
  svc: Svc;
  dir: string;
}

interface World {
  /** A new service over its own cache, connected through the hookable client. */
  connect(): Promise<Conn>;
  /** Object names written, in order, since the last `reset`. */
  puts(): string[];
  reset(): void;
  /** Runs every read of `key` through `hook`, which calls `read` to do it. */
  holdGet(
    key: string,
    hook: (read: () => Promise<void>) => Promise<void>,
  ): void;
  /** Runs every write of `key` through `hook`, which calls `write` to do it. */
  holdPut(
    key: string,
    hook: (write: () => Promise<void>) => Promise<void>,
  ): void;
  /** Answers writes of `key` with an error once. */
  failPutOnce(key: string): void;
}

function worldOf(
  client: OciClient,
  state: OciEmulatorState,
  caches: string[],
): World {
  const holds = new Map<
    string,
    (call: () => Promise<void>) => Promise<void>
  >();
  // Shard reads go through getObject, so a hold there lands between a
  // prepare's index read and its walk; every write method starts with put.
  const hooked = new Proxy(client, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (typeof value !== "function" || typeof prop !== "string") {
        return value;
      }
      const kind = prop === "getObject"
        ? "get"
        : prop.startsWith("put")
        ? "put"
        : null;
      if (kind === null) return value;
      return async (...args: unknown[]) => {
        const hold = holds.get(`${kind}:${args[0]}`);
        if (!hold) return await value.apply(target, args);
        let result: unknown;
        await hold(async () => {
          result = await value.apply(target, args);
        });
        return result;
      };
    },
  });
  return {
    connect: async () => {
      const dir = await Deno.makeTempDir({ prefix: "ociscoped-" });
      caches.push(dir);
      return { svc: new OciCacheSyncService(hooked, dir), dir };
    },
    puts: () =>
      state.requests
        .filter((r) => r.kind === "upload")
        .map((r) => r.name),
    reset: () => {
      state.requests.length = 0;
    },
    holdGet: (key, hook) => {
      holds.set(`get:${key}`, hook);
    },
    holdPut: (key, hook) => {
      holds.set(`put:${key}`, hook);
    },
    failPutOnce: (key) => {
      let failed = false;
      state.options.respondTo = (method, name) => {
        if (method !== "PUT" || name !== key || failed) return undefined;
        failed = true;
        return Response.json({ error: { code: 403, message: "Denied" } }, {
          status: 403,
        });
      };
    },
  };
}

function world(fn: (w: World) => Promise<void>): Promise<void> {
  return withOciEmulator({}, async (client, state) => {
    const caches: string[] = [];
    try {
      await fn(worldOf(client, state, caches));
    } finally {
      for (const cache of new Set(caches)) {
        await Deno.remove(cache, { recursive: true });
      }
    }
  });
}

// ---------------------------------------------------------------------------
// The same cases run against S3 in s3_scoped_push_test.ts.

const NS = "ns";
const TYPE = "@t/fan";
const model = (i: number | string) => ({ modelType: TYPE, modelId: `m${i}` });
const dataDir = (i: number | string) => `data/${TYPE}/m${i}/result`;
const SHARD = (i: number | string) => `${NS}/_index/data--@t--fan--m${i}.json`;

interface InternalManifest {
  newEntries: Record<string, unknown>;
  deletedKeys: string[];
  pushed: number;
  deleted: number;
  indexUnread?: boolean;
}

async function write(dir: string, rel: string, text: string): Promise<void> {
  const path = join(dir, NS, rel);
  await Deno.mkdir(join(path, ".."), { recursive: true });
  await Deno.writeTextFile(path, text);
}

const mark = (c: Conn, rel: string) =>
  c.svc.markDirty({ relPath: `${NS}/${rel}` });

/** A cache that has synced an empty remote and is clean. */
async function synced(w: World): Promise<Conn> {
  const c = await w.connect();
  await c.svc.pullChanged({ namespace: NS });
  await c.svc.pullChanged({ namespace: NS });
  return c;
}

/** One serialised commit after another, as under the global datastore lock. */
function commitQueue(c: Conn) {
  let tail: Promise<unknown> = Promise.resolve();
  return (m: unknown) => {
    const run = tail.then(() =>
      c.svc.commitPush(m as never, { namespace: NS })
    );
    tail = run.catch(() => {});
    return run;
  };
}

/**
 * One workflow step's writes, shaped as core makes them: the data-name
 * directory signalled before and after the save, the version directory and
 * `latest` on finalize, one output, one evaluated definition, the shared run
 * record, then the catalog export core writes right before preparePush.
 */
async function stepWrites(c: Conn, i: number): Promise<void> {
  await mark(c, dataDir(i));
  await write(c.dir, `${dataDir(i)}/1/raw`, `raw ${i}\n`);
  await write(c.dir, `${dataDir(i)}/1/metadata.yaml`, `v: ${i}\n`);
  await mark(c, dataDir(i));
  await mark(c, `${dataDir(i)}/1`);
  await write(c.dir, `${dataDir(i)}/latest`, "1\n");
  await mark(c, `${dataDir(i)}/latest`);
  await write(c.dir, `outputs/${TYPE}/run/m${i}-s.yaml`, `out ${i}\n`);
  await mark(c, `outputs/${TYPE}/run/m${i}-s.yaml`);
  await write(c.dir, `definitions-evaluated/${TYPE}/m${i}.yaml`, `def ${i}\n`);
  await mark(c, `definitions-evaluated/${TYPE}/m${i}.yaml`);
  await write(c.dir, "workflow-runs/wf/workflow-run-r.yaml", `step ${i}\n`);
  await mark(c, "workflow-runs/wf/workflow-run-r.yaml");
  await write(c.dir, ".catalog-export.json", `{"step":${i}}`);
  await c.svc.markDirty({ relPath: `${NS}/.catalog-export.json` });
}

function countsByKey(keys: string[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const k of keys) counts.set(k, (counts.get(k) ?? 0) + 1);
  return counts;
}

async function sidecar(c: Conn): Promise<Record<string, unknown>> {
  return JSON.parse(
    await Deno.readTextFile(join(c.dir, ".datastore-sync-state.json")),
  );
}

const N = 6;

/**
 * N steps write, mark and prepare concurrently. Each commits as soon as its
 * prepare ends, or, as when every commit waits on a busy global lock, only
 * once every prepare has ended.
 */
function fanOut(commitsWait: boolean): Promise<void> {
  return world(async (w) => {
    const c = await synced(w);
    const commit = commitQueue(c);
    w.reset();
    const manifests = await Promise.all(
      Array.from({ length: N }, async (_, i) => {
        await stepWrites(c, i);
        const m = await c.svc.preparePush({
          namespace: NS,
          context: { models: [model(i)] },
        });
        if (!commitsWait) await commit(m);
        return m as unknown as InternalManifest;
      }),
    );
    if (commitsWait) { for (const m of manifests) await commit(m); }

    const puts = countsByKey(w.puts());
    for (let i = 0; i < N; i++) {
      for (const f of ["1/raw", "1/metadata.yaml", "latest"]) {
        assertEquals(
          puts.get(`${NS}/${dataDir(i)}/${f}`),
          1,
          `${dataDir(i)}/${f} uploaded exactly once`,
        );
      }
      for (
        const f of [
          `outputs/${TYPE}/run/m${i}-s.yaml`,
          `definitions-evaluated/${TYPE}/m${i}.yaml`,
        ]
      ) {
        assertEquals(puts.get(`${NS}/${f}`), 1, `${f} uploaded exactly once`);
      }
    }
    // Rewritten by every step: at most once per push.
    for (
      const f of [
        "workflow-runs/wf/workflow-run-r.yaml",
        ".catalog-export.json",
      ]
    ) {
      assert((puts.get(`${NS}/${f}`) ?? 0) <= N, `${f} at most once a push`);
    }
    manifests.forEach((m, i) => {
      for (const rel of Object.keys(m.newEntries)) {
        if (!rel.startsWith("data/")) continue;
        assert(
          rel.startsWith(`${dataDir(i)}/`),
          `step ${i} pushed another model's data: ${rel}`,
        );
      }
    });

    // Everything the steps wrote reached the index, and no mark is left.
    const fresh = await w.connect();
    await fresh.svc.pullChanged({ namespace: NS });
    for (let i = 0; i < N; i++) {
      const raw = await Deno.readTextFile(
        join(fresh.dir, NS, dataDir(i), "1/raw"),
      );
      assertEquals(raw, `raw ${i}\n`);
      await Deno.stat(join(fresh.dir, NS, `outputs/${TYPE}/run/m${i}-s.yaml`));
    }
    assertEquals((await sidecar(c)).localDirty, false, "no mark remains");
  });
}

Deno.test({
  name:
    "fan-out: concurrent model-scoped step pushes send each file once (swamp-club#5586)",
  ...opts,
  fn: () => fanOut(false),
});

Deno.test({
  name:
    "fan-out: each file goes once even when every commit waits for all prepares (swamp-club#5586)",
  ...opts,
  fn: () => fanOut(true),
});

Deno.test({
  name:
    "fan-out: a peer's scoped prepare mid-walk does not change this step's decisions (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      // Model a holds many files, so its walk spans many turns; model b one.
      for (let f = 0; f < 200; f++) {
        await write(c.dir, `${dataDir("a")}/${f}/raw`, `a ${f}\n`);
      }
      await write(c.dir, `${dataDir("b")}/1/raw`, "b 1\n");
      await mark(c, dataDir("a"));
      await mark(c, dataDir("b"));
      await c.svc.commitPush(await c.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });

      await Deno.remove(join(c.dir, NS, `${dataDir("a")}/0/raw`));
      await mark(c, dataDir("a"));
      await write(c.dir, `${dataDir("b")}/1/raw`, "b 2\n");
      await mark(c, dataDir("b"));

      // b's index read lands right after a's, while a is still walking.
      let aRead!: () => void;
      const aReadDone = new Promise<void>((r) => (aRead = r));
      w.holdGet(SHARD("a"), async (read) => {
        await read();
        aRead();
      });
      w.holdGet(SHARD("b"), async (read) => {
        await aReadDone;
        await read();
      });
      w.reset();
      const [a, b] = await Promise.all([
        c.svc.preparePush({ namespace: NS, context: { models: [model("a")] } }),
        c.svc.preparePush({ namespace: NS, context: { models: [model("b")] } }),
      ]) as unknown as InternalManifest[];

      assertEquals(a.deletedKeys, [`${dataDir("a")}/0/raw`], "a's delete kept");
      assertEquals(a.pushed, 0, "a re-uploaded nothing unchanged");
      assertEquals(Object.keys(b.newEntries), [`${dataDir("b")}/1/raw`]);
    }),
});

Deno.test({
  name:
    "scoped push: no mark in scope walks nothing, leaves commitSeq and foreign marks (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      await write(c.dir, `${dataDir(1)}/1/raw`, "one\n");
      await mark(c, dataDir(1));
      const before = (await sidecar(c)).commitSeq;
      w.reset();

      const m = await c.svc.preparePush({
        namespace: NS,
        context: { models: [model(0)] },
      }) as unknown as InternalManifest;
      assertEquals(m.pushed, 0);
      assertEquals(m.indexUnread, true, "an empty scope reads no index");
      await c.svc.commitPush(m as never, { namespace: NS });
      assertEquals(w.puts().filter((k) => k.includes("/data/")), []);
      const after = await sidecar(c);
      assertEquals(after.commitSeq, before, "commitSeq not armed");
      assertEquals(after.localDirty, true, "model 1's mark is still live");

      // Model 1's own push sends it and clears the mark.
      const own = await c.svc.preparePush({
        namespace: NS,
        context: { models: [model(1)] },
      });
      await c.svc.commitPush(own, { namespace: NS });
      assertEquals(
        w.puts().filter((k) => k.includes("/data/")),
        [`${NS}/${dataDir(1)}/1/raw`],
      );
      assertEquals((await sidecar(c)).localDirty, false);
    }),
});

Deno.test({
  name:
    "scoped push: an ancestor mark stays in scope, and a bulk mark ignores the scope (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      await write(c.dir, `${dataDir(0)}/1/raw`, "zero\n");
      await write(c.dir, `${dataDir(1)}/1/raw`, "one\n");
      await mark(c, `data/${TYPE}`);
      w.reset();
      let m = await c.svc.preparePush({
        namespace: NS,
        context: { models: [model(0)] },
      });
      await c.svc.commitPush(m, { namespace: NS });
      assertEquals(
        w.puts().filter((k) => k.includes("/data/")).sort(),
        [`${NS}/${dataDir(0)}/1/raw`, `${NS}/${dataDir(1)}/1/raw`],
        "the ancestor directory is walked whole, as before",
      );

      await write(c.dir, `${dataDir(1)}/1/raw`, "one again\n");
      await c.svc.markDirty();
      w.reset();
      m = await c.svc.preparePush({
        namespace: NS,
        context: { models: [model(0)] },
      });
      await c.svc.commitPush(m, { namespace: NS });
      assertEquals(
        w.puts().filter((k) => k.includes("/data/")),
        [`${NS}/${dataDir(1)}/1/raw`],
        "a bulk walk still sends another model's change",
      );
    }),
});

Deno.test({
  name:
    "concurrent unscoped prepares upload a file once and survive a failed first commit (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      for (let i = 0; i < 4; i++) {
        await write(c.dir, `outputs/${TYPE}/run/m${i}-s.yaml`, `out ${i}\n`);
        await mark(c, `outputs/${TYPE}/run/m${i}-s.yaml`);
      }
      w.reset();
      const [first, second] = await Promise.all([
        c.svc.preparePush({ namespace: NS }),
        c.svc.preparePush({ namespace: NS }),
      ]);
      const puts = countsByKey(w.puts());
      for (let i = 0; i < 4; i++) {
        assertEquals(puts.get(`${NS}/outputs/${TYPE}/run/m${i}-s.yaml`), 1);
      }
      assertEquals(
        Object.keys((second as unknown as InternalManifest).newEntries).length,
        4,
        "the second prepare still carries every entry",
      );
      // The first push never commits; the second alone must index it all.
      void first;
      await c.svc.commitPush(second, { namespace: NS });
      const fresh = await w.connect();
      await fresh.svc.pullChanged({ namespace: NS });
      for (let i = 0; i < 4; i++) {
        await Deno.stat(
          join(fresh.dir, NS, `outputs/${TYPE}/run/m${i}-s.yaml`),
        );
      }
    }),
});

Deno.test({
  name:
    "a file rewritten after a peer's upload, or whose upload failed, is uploaded again (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "first\n");
      await mark(c, rel);
      const first = await c.svc.preparePush({ namespace: NS });
      // Rewritten (new size) before the next prepare: the earlier upload is
      // not this file any more.
      await write(c.dir, rel, "second, longer\n");
      await mark(c, rel);
      w.reset();
      const second = await c.svc.preparePush({ namespace: NS });
      assertEquals(w.puts(), [`${NS}/${rel}`]);
      await c.svc.commitPush(first, { namespace: NS });
      await c.svc.commitPush(second, { namespace: NS });

      // An upload that fails is not reused: the next prepare sends it.
      const rel2 = `outputs/${TYPE}/run/m1-s.yaml`;
      await write(c.dir, rel2, "x\n");
      await mark(c, rel2);
      w.failPutOnce(`${NS}/${rel2}`);
      await assertRejects(() => c.svc.preparePush({ namespace: NS }));
      w.reset();
      const retry = await c.svc.preparePush({ namespace: NS });
      assertEquals(w.puts(), [`${NS}/${rel2}`]);
      await c.svc.commitPush(retry, { namespace: NS });
    }),
});

Deno.test({
  name:
    "a prepare aborted while queued behind another gives way, and the next one runs (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      await write(c.dir, `${dataDir(0)}/1/raw`, "zero\n");
      await mark(c, dataDir(0));
      await c.svc.commitPush(await c.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });
      await write(c.dir, `${dataDir(0)}/1/raw`, "zero again\n");
      await mark(c, dataDir(0));

      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let entered!: () => void;
      const holding = new Promise<void>((r) => (entered = r));
      w.holdGet(SHARD(0), async (read) => {
        entered();
        await released;
        await read();
      });
      const scope = { namespace: NS, context: { models: [model(0)] } };
      const holder = c.svc.preparePush(scope);
      await holding;
      const ac = new AbortController();
      const queued = c.svc.preparePush({ ...scope, signal: ac.signal });
      ac.abort(new Error("step push deadline"));
      await assertRejects(() => queued);
      release();
      await c.svc.commitPush(await holder, { namespace: NS });
      // The lock is free again: another prepare runs to completion.
      const next = await c.svc.preparePush(scope);
      await c.svc.commitPush(next, { namespace: NS });
    }),
});

Deno.test({
  name:
    "upload records are dropped once a commit or pushChanged indexes them (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const records = () =>
        (c.svc as unknown as { walkUploads: Map<string, unknown> }).walkUploads;
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "one\n");
      await mark(c, rel);
      const m = await c.svc.preparePush({ namespace: NS });
      assertEquals(records().size, 1, "the upload is recorded");
      await c.svc.commitPush(m, { namespace: NS });
      await new Promise((r) => setTimeout(r, 0));
      assertEquals(records().size, 0, "a commit drops what it indexed");

      await write(c.dir, rel, "two, longer\n");
      await mark(c, rel);
      await c.svc.pushChanged({ namespace: NS });
      await new Promise((r) => setTimeout(r, 0));
      assertEquals(records().size, 0, "pushChanged drops what it indexed");
    }),
});

Deno.test({
  name:
    "an upload is not reused once another writer has committed the key (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "ours\n");
      await mark(c, rel);
      // Uploaded, but its commit never runs.
      await c.svc.preparePush({ namespace: NS });

      // Another machine writes the same key and commits it.
      const peer = await synced(w);
      await write(peer.dir, rel, "theirs, longer\n");
      await mark(peer, rel);
      await peer.svc.commitPush(await peer.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });

      // Our file is unchanged since our upload, but the object now holds the
      // peer's bytes: the next push must send ours again.
      w.reset();
      const m = await c.svc.preparePush({ namespace: NS });
      assertEquals(w.puts(), [`${NS}/${rel}`], "re-sent, not reused");
      await c.svc.commitPush(m, { namespace: NS });
      const fresh = await w.connect();
      await fresh.svc.pullChanged({ namespace: NS });
      assertEquals(
        await Deno.readTextFile(join(fresh.dir, NS, rel)),
        "ours\n",
        "the indexed bytes are the ones the object holds",
      );
    }),
});

Deno.test({
  name:
    "a prepare waiting on a peer's upload stops when its own signal aborts (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "one\n");
      await mark(c, rel);
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let sending!: () => void;
      const inFlight = new Promise<void>((r) => (sending = r));
      w.holdPut(`${NS}/${rel}`, async (put) => {
        sending();
        await released;
        await put();
      });
      const first = c.svc.preparePush({ namespace: NS });
      await inFlight;
      // Learn when the second prepare starts waiting on the shared upload.
      const records = (c.svc as unknown as {
        walkUploads: Map<string, { entry: Promise<unknown> }>;
      }).walkUploads;
      const record = records.get(rel)!;
      const shared = record.entry;
      let waiting!: () => void;
      const waited = new Promise<void>((r) => (waiting = r));
      record.entry = Object.assign(shared.then((e) => e), {
        catch: (f: (e: unknown) => unknown) => {
          waiting();
          return shared.catch(f);
        },
      });
      const ac = new AbortController();
      const second = c.svc.preparePush({ namespace: NS, signal: ac.signal });
      await waited;
      ac.abort(new Error("step push deadline"));
      let stillHeld = true;
      // Without an abortable wait the second prepare would block until the
      // upload ends; release it after a while so the test fails, not hangs.
      const fallback = setTimeout(() => {
        stillHeld = false;
        release();
      }, 1000);
      const outcome = await second.then(
        () => "resolved",
        () => stillHeld ? "aborted" : "aborted only after the upload ended",
      );
      clearTimeout(fallback);
      assertEquals(outcome, "aborted", "the abort did not wait for the upload");
      stillHeld = false;
      release();
      await c.svc.commitPush(await first, { namespace: NS });
    }),
});

Deno.test({
  name:
    "a commit whose remote write landed finishes locally even if its signal then aborts (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "one\n");
      await mark(c, rel);
      const m = await c.svc.preparePush({ namespace: NS });

      // Another prepare holds the index lock in its shard read.
      await write(c.dir, `${dataDir(0)}/1/raw`, "zero\n");
      await mark(c, dataDir(0));
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let entered!: () => void;
      const holding = new Promise<void>((r) => (entered = r));
      w.holdGet(`${NS}/_index/_meta.json`, async (read) => {
        entered();
        await released;
        await read();
      });
      const holder = c.svc.preparePush({
        namespace: NS,
        context: { models: [model(0)] },
      });
      await holding;
      w.holdGet(`${NS}/_index/_meta.json`, (read) => read());

      // The commit's deadline fires just after its remote write lands.
      const ac = new AbortController();
      w.holdPut(`${NS}/_index/_meta.json`, async (put) => {
        await put();
        ac.abort(new Error("step push deadline"));
      });
      const committing = c.svc.commitPush(m, {
        namespace: NS,
        signal: ac.signal,
      });
      setTimeout(release, 0);
      await committing;
      const index = JSON.parse(
        await Deno.readTextFile(join(c.dir, ".datastore-index.json")),
      );
      assert(index.entries[rel], "the landed commit was merged locally");
      await c.svc.commitPush(await holder, { namespace: NS });
    }),
});

Deno.test({
  name:
    "a file rewritten with the same size and mtime is sent again, not reused (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `workflow-runs/wf/workflow-run-r.yaml`;
      const path = join(c.dir, NS, rel);
      await write(c.dir, rel, "aaaa");
      await mark(c, rel);
      const first = await c.svc.preparePush({ namespace: NS });
      // Same size, and the mtime put back: only the bytes differ.
      const { mtime, atime } = await Deno.stat(path);
      await Deno.writeTextFile(path, "bbbb");
      await Deno.utime(path, atime!, mtime!);
      await mark(c, rel);
      w.reset();
      const second = await c.svc.preparePush({ namespace: NS });
      assertEquals(w.puts(), [`${NS}/${rel}`], "the new bytes are sent");
      await c.svc.commitPush(first, { namespace: NS });
      await c.svc.commitPush(second, { namespace: NS });
      const fresh = await w.connect();
      await fresh.svc.pullChanged({ namespace: NS });
      assertEquals(await Deno.readTextFile(join(fresh.dir, NS, rel)), "bbbb");
    }),
});

Deno.test({
  name:
    "a commit does not wait for another prepare's remote index reads (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "one\n");
      await mark(c, rel);
      const m = await c.svc.preparePush({ namespace: NS });

      // Another prepare is stuck in its shard read.
      await write(c.dir, `${dataDir(0)}/1/raw`, "zero\n");
      await mark(c, dataDir(0));
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let entered!: () => void;
      const reading = new Promise<void>((r) => (entered = r));
      w.holdGet(`${NS}/_index/_meta.json`, async (read) => {
        entered();
        await released;
        await read();
      });
      const holder = c.svc.preparePush({
        namespace: NS,
        context: { models: [model(0)] },
      });
      await reading;
      w.holdGet(`${NS}/_index/_meta.json`, (read) => read());

      let stillReading = true;
      const fallback = setTimeout(() => {
        stillReading = false;
        release();
      }, 1000);
      await c.svc.commitPush(m, { namespace: NS });
      const finishedFirst = stillReading;
      clearTimeout(fallback);
      release();
      assert(finishedFirst, "the commit waited on the prepare's remote read");
      await c.svc.commitPush(await holder, { namespace: NS });
    }),
});

/**
 * Starts a prepare that stays running, stuck in its shard read for model
 * `h`, so upload records a commit indexes are kept rather than purged.
 * Returns a function that lets it finish and commits it.
 */
async function keepPrepareRunning(
  w: World,
  c: Conn,
): Promise<() => Promise<void>> {
  await write(c.dir, `${dataDir("h")}/1/raw`, "h\n");
  await mark(c, dataDir("h"));
  await c.svc.commitPush(
    await c.svc.preparePush({
      namespace: NS,
      context: { models: [model("h")] },
    }),
    { namespace: NS },
  );
  await write(c.dir, `${dataDir("h")}/1/raw`, "h again\n");
  await mark(c, dataDir("h"));
  let release!: () => void;
  const released = new Promise<void>((r) => (release = r));
  let entered!: () => void;
  const reading = new Promise<void>((r) => (entered = r));
  w.holdGet(SHARD("h"), async (read) => {
    entered();
    await released;
    await read();
  });
  const held = c.svc.preparePush({
    namespace: NS,
    context: { models: [model("h")] },
  });
  await reading;
  // Only that one read waits: everyone else's reads of the shard go through.
  w.holdGet(SHARD("h"), (read) => read());
  return async () => {
    release();
    await c.svc.commitPush(await held, { namespace: NS });
  };
}

const scope0 = { namespace: NS, context: { models: [model(0)] } };

Deno.test({
  name:
    "a file deleted and recreated with the same bytes and mtime is uploaded again (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const finish = await keepPrepareRunning(w, c);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      const path = join(c.dir, NS, rel);
      await write(c.dir, rel, "same\n");
      const { mtime, atime } = await Deno.stat(path);
      await mark(c, rel);
      await c.svc.commitPush(await c.svc.preparePush(scope0), {
        namespace: NS,
      });
      // Deleted, and the delete pushed.
      await Deno.remove(path);
      await mark(c, rel);
      await c.svc.commitPush(await c.svc.preparePush(scope0), {
        namespace: NS,
      });
      // Recreated byte for byte, with the old mtime.
      await write(c.dir, rel, "same\n");
      await Deno.utime(path, atime!, mtime!);
      await mark(c, rel);
      w.reset();
      await c.svc.commitPush(await c.svc.preparePush(scope0), {
        namespace: NS,
      });
      assertEquals(
        w.puts().filter((k) => k.endsWith(rel)),
        [`${NS}/${rel}`],
        "the object is written again, not vouched for by the old upload",
      );
      await finish();
    }),
});

Deno.test({
  name:
    "an upload indexed before another machine deleted the key is not reused (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const finish = await keepPrepareRunning(w, c);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      const path = join(c.dir, NS, rel);
      await write(c.dir, rel, "same\n");
      const { mtime, atime } = await Deno.stat(path);
      await mark(c, rel);
      await c.svc.commitPush(await c.svc.preparePush(scope0), {
        namespace: NS,
      });
      // Another machine deletes the key and commits the delete.
      const peer = await synced(w);
      await Deno.remove(join(peer.dir, NS, rel));
      await mark(peer, rel);
      await peer.svc.commitPush(await peer.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });
      // Recreated here byte for byte, with the old mtime.
      await write(c.dir, rel, "same\n");
      await Deno.utime(path, atime!, mtime!);
      await mark(c, rel);
      w.reset();
      await c.svc.commitPush(await c.svc.preparePush(scope0), {
        namespace: NS,
      });
      assertEquals(
        w.puts().filter((k) => k.endsWith(rel)),
        [`${NS}/${rel}`],
        "the object is written again",
      );
      await finish();
    }),
});

Deno.test({
  name:
    "an upload whose commit never ran is not reused once it expires (swamp-club#5586)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      const rel = `outputs/${TYPE}/run/m0-s.yaml`;
      await write(c.dir, rel, "one\n");
      await mark(c, rel);
      // Uploaded, but never committed.
      await c.svc.preparePush({ namespace: NS });
      const records = (c.svc as unknown as {
        walkUploads: Map<string, { createdAt: number }>;
      }).walkUploads;
      records.get(rel)!.createdAt -= 5 * 60_000 + 1;
      w.reset();
      const m = await c.svc.preparePush({ namespace: NS });
      assertEquals(w.puts(), [`${NS}/${rel}`], "sent again after expiry");
      await c.svc.commitPush(m, { namespace: NS });
    }),
});

Deno.test("isForeignModelMark: only another model's data marks are foreign", () => {
  const models = [{ modelType: "@t/fan", modelId: "m1" }];
  // Inside, at, or above the named model's data root: in scope.
  assertEquals(
    isForeignModelMark("data/@t/fan/m1/result", models, null),
    false,
  );
  assertEquals(isForeignModelMark("data/@t/fan/m1", models, null), false);
  assertEquals(isForeignModelMark("data/@t/fan", models, null), false);
  assertEquals(isForeignModelMark("data", models, null), false);
  // Another model's data: foreign, matched on whole segments.
  assertEquals(isForeignModelMark("data/@t/fan/m2/result", models, null), true);
  assertEquals(isForeignModelMark("data/@t/fan/m10", models, null), true);
  assertEquals(isForeignModelMark("data/@t/other/m1", models, null), true);
  // Not attributable to a model by path: in scope.
  assertEquals(
    isForeignModelMark("outputs/@t/fan/run/m2-s.yaml", models, null),
    false,
  );
  assertEquals(
    isForeignModelMark("workflow-runs/wf/workflow-run-r.yaml", models, null),
    false,
  );
  assertEquals(isForeignModelMark(".catalog-export.json", models, null), false);
  // The bound namespace prefix is stripped first.
  assertEquals(isForeignModelMark("ns/data/@t/fan/m1/x", models, "ns"), false);
  assertEquals(isForeignModelMark("ns/data/@t/fan/m2/x", models, "ns"), true);
  assertEquals(isForeignModelMark("ns/outputs/x", models, "ns"), false);
});

Deno.test({
  name:
    "pushChanged mid-walk is not changed by a peer's scoped prepare (swamp-club#5606)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      // Model b holds many files, so pushChanged's walk of it spans many
      // turns; model a one.
      for (let f = 0; f < 200; f++) {
        await write(c.dir, `${dataDir("b")}/${f}/raw`, `b ${f}\n`);
      }
      await write(c.dir, `${dataDir("a")}/1/raw`, "a 1\n");
      await mark(c, dataDir("b"));
      await mark(c, dataDir("a"));
      await c.svc.commitPush(await c.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });

      // b's mark goes first, so pushChanged walks b before a.
      await Deno.remove(join(c.dir, NS, `${dataDir("b")}/0/raw`));
      await mark(c, dataDir("b"));
      await write(c.dir, `${dataDir("a")}/1/raw`, "a 2\n");
      await mark(c, dataDir("a"));

      // a's prepare starts once pushChanged has read b's shard, so it
      // replaces the index while pushChanged is still walking b.
      let bRead!: () => void;
      const bReadDone = new Promise<void>((r) => (bRead = r));
      w.holdGet(SHARD("b"), async (read) => {
        await read();
        bRead();
      });
      w.reset();
      const [, a] = await Promise.all([
        c.svc.pushChanged({ namespace: NS }),
        bReadDone.then(() =>
          c.svc.preparePush({
            namespace: NS,
            context: { models: [model("a")] },
          })
        ),
      ]);
      await c.svc.commitPush(a, { namespace: NS });

      const bPuts = w.puts().filter((k) =>
        k.startsWith(`${NS}/${dataDir("b")}/`)
      );
      const fresh = await w.connect();
      await fresh.svc.pullChanged({ namespace: NS });
      await assertRejects(
        () => Deno.stat(join(fresh.dir, NS, `${dataDir("b")}/0/raw`)),
        Deno.errors.NotFound,
        undefined,
        "b's delete reached the remote",
      );
      assertEquals(bPuts, [], "pushChanged re-uploaded nothing unchanged in b");
    }),
});

Deno.test({
  name:
    "a scoped prepare mid-walk is not changed by an overlapping pushChanged (swamp-club#5606)",
  ...opts,
  fn: () =>
    world(async (w) => {
      const c = await synced(w);
      // Model a holds many files, so its prepare's walk spans many turns.
      for (let f = 0; f < 200; f++) {
        await write(c.dir, `${dataDir("a")}/${f}/raw`, `a ${f}\n`);
      }
      await write(c.dir, `${dataDir("b")}/1/raw`, "b 1\n");
      await mark(c, dataDir("a"));
      await mark(c, dataDir("b"));
      await c.svc.commitPush(await c.svc.preparePush({ namespace: NS }), {
        namespace: NS,
      });

      await Deno.remove(join(c.dir, NS, `${dataDir("a")}/0/raw`));
      await mark(c, dataDir("a"));
      await write(c.dir, `${dataDir("b")}/1/raw`, "b 2\n");
      await mark(c, dataDir("b"));

      // pushChanged starts once a's prepare has read its shard, so its index
      // read lands while a is still walking. A guard, not a reproduction:
      // marks are shared, so pushChanged's index holds a's entries too and
      // did not change a's walk even before the lock; the case above is the
      // one that failed.
      let aRead!: () => void;
      const aReadDone = new Promise<void>((r) => (aRead = r));
      let aReads = 0;
      w.holdGet(SHARD("a"), async (read) => {
        await read();
        if (++aReads === 1) aRead();
      });
      w.reset();
      const [a] = await Promise.all([
        c.svc.preparePush({ namespace: NS, context: { models: [model("a")] } }),
        aReadDone.then(() => c.svc.pushChanged({ namespace: NS })),
      ]) as unknown as [InternalManifest, unknown];

      assertEquals(a.deletedKeys, [`${dataDir("a")}/0/raw`], "a's delete kept");
      assertEquals(a.pushed, 0, "a re-uploaded nothing unchanged");
      await c.svc.commitPush(a as never, { namespace: NS });

      const aPuts = w.puts().filter((k) =>
        k.startsWith(`${NS}/${dataDir("a")}/`)
      );
      assertEquals(aPuts, [], "nothing unchanged in a was uploaded");
      const fresh = await w.connect();
      await fresh.svc.pullChanged({ namespace: NS });
      await assertRejects(
        () => Deno.stat(join(fresh.dir, NS, `${dataDir("a")}/0/raw`)),
        Deno.errors.NotFound,
        undefined,
        "a's delete reached the remote",
      );
      assertEquals(
        await Deno.readTextFile(join(fresh.dir, NS, `${dataDir("b")}/1/raw`)),
        "b 2\n",
      );
      assertEquals((await sidecar(c)).localDirty, false, "no mark remains");
    }),
});
