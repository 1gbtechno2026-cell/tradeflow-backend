/**
 * The pincode price check on REAL Mongo, without Flipkart, Telegram, the
 * dashboard, a worker or a queue:
 *
 *   · the account sample (real platformids / tradeflowjobs rows of an invented
 *     workspace): logged in with a saved session only; a queued checkout job,
 *     an order attempt in the last 6 h, a lock → left out; per domain
 *   · runs: phones only (plan.skippedNotPhone), one open run per workspace (409
 *     with its id), no phone / no pincode → 400
 *   · the executor with fake Flipkart-facing steps (ExecutorDeps): a run start
 *     to finish (results rows with no e-mail or phone, counts, closed, openKey
 *     gone); the account recorded BEFORE each probe; paused while an order
 *     batch runs and resumed after (the account lock let go meanwhile); a stop
 *     and the stop time (the rest "not checked"); queued behind a batch until
 *     the stop time; a dead session (reported, rest not checked), an address
 *     refused (the rest recorded refused, no further probe), an account busy
 *   · whether an order batch runs on a machine (live jobs only)
 *   · the pincode_check schedule on throwaway lease collections: its clock
 *     from the settings, taken once → a queued run under the lease; skipped
 *     while a run is open; nightly → hourly moves the next time; switched off
 *   · the three routes on a listener of this process
 *
 * Everything it writes carries the invented workspace id (or @verify.invalid
 * e-mails, or throwaway collection names) and is deleted at the end; it prints
 * what was left (must be nothing). It creates the pincode_check_runs /
 * pincode_check_results indexes (what the worker does at start).
 *
 *   npm run test:pincode-check
 */
import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import mongoose, { Types, type Model } from "mongoose";

const oid = () => new Types.ObjectId();
const invented = oid();
process.env.TRADE_FLOW_USER_ID = String(invented);

let passed = 0;
let failed = 0;
async function check(name: string, fn: () => Promise<void>) {
  try {
    await fn();
    passed += 1;
    console.log(`  ok    ${name}`);
  } catch (err) {
    failed += 1;
    console.log(`  FAIL  ${name}\n        ${err instanceof Error ? (err.stack || err.message).split("\n").slice(0, 4).join("\n        ") : err}`);
  }
}

async function main() {
  const { config } = await import("../config.js");
  assert.equal(config.userId, String(invented));
  const M = await import("../models/PincodeCheck.js");
  const { PlatformId } = await import("../models/PlatformId.js");
  const { ScheduleLease } = await import("../models/ScheduleLease.js");
  const { ScheduleHost } = await import("../models/ScheduleHost.js");
  const { OrderSyncSettings } = await import("../models/OrderSyncSettings.js");
  const { OrderUpdateRequest } = await import("../models/OrderUpdateRequest.js");
  const { OrderJobRun } = await import("../models/OrderJobRun.js");
  const planner = await import("../services/pincodeCheckPlanner.js");
  const runs = await import("../services/pincodeCheckRuns.js");
  const exec = await import("../services/pincodeCheckExecutor.js");
  const sched = await import("../services/pincodeCheckSchedule.js");
  const clockLib = await import("../services/scheduleClock.js");
  const { pincodeCheckRouter } = await import("../routes/pincodeCheck.js");
  const express = (await import("express")).default;

  await mongoose.connect(config.mongoUri, { autoIndex: false, autoCreate: false, serverSelectionTimeoutMS: 15_000 });
  const db = mongoose.connection.db!;
  const tag = Date.now().toString(36);
  const SYS = `verify-pc-${tag}`;
  const ws = invented;
  const wsStr = String(ws);
  const mail = (d: string, n: number) => `pc-${tag}-${n}@${d}.verify.invalid`;
  const dropList: string[] = [];
  let server: http.Server | null = null;
  console.log(`invented workspace ${wsStr} · machine ${SYS}\n`);

  try {
    await runs.ensurePincodeCheckIndexes();

    // ── invented data ─────────────────────────────────────────────────────────
    const accounts: Array<{ _id: Types.ObjectId; email: string; domain: string }> = [];
    let n = 0;
    for (const [domain, count] of [["d1", 5], ["d2", 5], ["d3", 1]] as const) {
      for (let i = 0; i < count; i++) accounts.push({ _id: oid(), email: mail(domain, n++), domain: `${domain}.verify.invalid` });
    }
    await PlatformId.collection.insertMany([
      ...accounts.map((a) => ({ _id: a._id, userId: ws, platform: "flipkart", email: a.email, domain: a.domain, status: "logged_in", sessionSavedAt: new Date(Date.now() - 3 * 86400_000), sessionCookies: [], sessionState: { cookies: [{ name: "x", value: "invented", domain: ".flipkart.com" }], origins: [] } })),
      { userId: ws, platform: "flipkart", email: mail("d1", 90), domain: "d1.verify.invalid", status: "logged_in", sessionSavedAt: null },
      { userId: ws, platform: "flipkart", email: mail("d1", 91), domain: "d1.verify.invalid", status: "pending", sessionSavedAt: new Date() },
    ]);
    const byEmail = (e: string) => accounts.find((a) => a.email === e)!;
    const [busyQueued, busyRecent, oldOrder, locked] = [accounts[0], accounts[5], accounts[6], accounts[1]];
    await db.collection("tradeflowjobs").insertMany([
      { userId: wsStr, email: busyQueued.email, status: "queued", systemId: `${SYS}-other`, batchId: `verify-${tag}`, createdAt: new Date(Date.now() - 8 * 3600_000), updatedAt: new Date(Date.now() - 8 * 3600_000) },
      { userId: wsStr, email: busyRecent.email, status: "paid", systemId: `${SYS}-other`, batchId: `verify-${tag}`, startedAt: new Date(Date.now() - 3600_000), createdAt: new Date(Date.now() - 3600_000), updatedAt: new Date() },
      { userId: wsStr, email: oldOrder.email, status: "paid", systemId: `${SYS}-other`, batchId: `verify-${tag}`, startedAt: new Date(Date.now() - 7 * 3600_000), createdAt: new Date(Date.now() - 7 * 3600_000), updatedAt: new Date(Date.now() - 7 * 3600_000) },
    ]);
    const phoneA = oid();
    const phoneB = oid();
    const laptop = oid();
    await db.collection("scrape_products").insertMany([
      { _id: phoneA, userId: ws, name: "Invented Phone A", category: "phone", sourceUrl: "https://www.flipkart.com/invented-a/p/itm1?pid=MOBVERIFYPHONE0A1&lid=LSTMOBVERIFYPHONE0A1XXXXXX" },
      { _id: phoneB, userId: ws, name: "Invented Phone B", category: "phone", lastUrl: "https://www.flipkart.com/invented-b/p/itm2?pid=MOBVERIFYPHONE0B2&lid=LSTMOBVERIFYPHONE0B2XXXXXX" },
      { _id: laptop, userId: ws, name: "Invented Laptop", category: "laptop", sourceUrl: "https://www.flipkart.com/invented-l/p/itm3?pid=COMVERIFYLAPTOP01" },
    ]);
    await db.collection("addresses").insertMany([
      { userId: ws, id: 900001, label: "Verify North", pincode: "110001", city: "Delhi", contactName: "Invented", addressLine1: "1 Invented Road", state: "Delhi" },
      { userId: ws, id: 900002, label: "Verify South", pincode: "600001", city: "Chennai", contactName: "Invented", addressLine1: "2 Invented Road", state: "Tamil Nadu" },
    ]);
    await db.collection("pincode_check_settings").insertOne({ userId: ws, enabled: true, mode: "nightly", nightlyAt: "01:00", stopAt: "04:00", productIds: [phoneA, phoneB, laptop], extraLinks: ["https://www.flipkart.com/x/p/itm9?pid=ACCVERIFYCASE001"], addressIds: [900001, 900002], accountsPerDomain: 2, minAccountsPerPincode: 1, parallel: 3, maxProductsPerAccount: 50 });

    console.log("THE SAMPLE");
    await check("logged in with a saved session only; a queued job, an order attempt in the last 6 h and a lock leave an account out; an order 7 h ago does not", async () => {
      const busy = await planner.busyEmails(ws);
      assert.ok(busy.has(busyQueued.email) && busy.has(busyRecent.email) && !busy.has(oldOrder.email));
      const sample = await planner.sampleAccounts(ws, 10, { busy, locked: async (emails) => new Set(emails.filter((e) => e === locked.email)) });
      const got = Object.values(sample).flat().map((a) => a.email).sort();
      const want = accounts.filter((a) => ![busyQueued, busyRecent, locked].includes(a)).map((a) => a.email).sort();
      assert.deepEqual(got, want);
      assert.deepEqual(Object.keys(sample).sort(), ["d1.verify.invalid", "d2.verify.invalid", "d3.verify.invalid"]);
      for (const [d, list] of Object.entries(sample)) for (const a of list) assert.equal(a.domain, d);
    });

    console.log("\nRUNS");
    const now0 = new Date();
    let firstRunId = "";
    await check("phones only: the laptop and the non-MOB link are skipped and counted; the run is queued with its deadline", async () => {
      const r = await runs.createRun({ userId: ws, trigger: "manual", by: "verify", systemId: SYS, now: now0 });
      assert.ok(r.ok);
      firstRunId = String(r.run._id);
      assert.deepEqual(r.run.plan.products.map((p) => p.key), [String(phoneA), String(phoneB)]);
      assert.equal(r.run.plan.skippedNotPhone, 2);
      assert.deepEqual(r.run.plan.pincodes.map((p) => p.pincode), ["110001", "600001"]);
      assert.equal(r.run.status, "queued");
      assert.equal(r.run.deadlineAt?.getTime(), now0.getTime() + runs.MANUAL_RUN_MINUTES * 60_000);
    });
    await check("one open run per workspace: a second answers 409 with the open run's id", async () => {
      const r = await runs.createRun({ userId: ws, trigger: "manual", by: "verify", systemId: SYS });
      assert.ok(!r.ok && r.status === 409 && r.runId === firstRunId);
      const both = await Promise.all([runs.createRun({ userId: ws, trigger: "manual", by: "a", systemId: SYS }), runs.createRun({ userId: ws, trigger: "manual", by: "b", systemId: SYS })]);
      assert.ok(both.every((x) => !x.ok && x.status === 409));
      assert.equal(await M.PincodeCheckRun.countDocuments({ userId: ws }), 1);
    });
    await check("a stop of a queued run closes it at once; then nothing is open", async () => {
      const run = await runs.requestStop(ws, firstRunId, "verify");
      assert.equal(run?.status, "stopped");
      assert.match(run!.stopReason, /before it started/);
      assert.equal(run!.openKey, undefined);
      assert.equal(await runs.openRunOf(ws), null);
    });
    await check("no phone / no pincode → 400 (nothing written)", async () => {
      const a = await runs.createRun({ userId: ws, trigger: "manual", by: "verify", productIds: [laptop], extraLinks: [], systemId: SYS });
      assert.ok(!a.ok && a.status === 400 && /No phone.*1 ticked product\(s\) are not phones/.test(a.message));
      const b = await runs.createRun({ userId: ws, trigger: "manual", by: "verify", addressIds: [], systemId: SYS });
      assert.ok(!b.ok && b.status === 400 && /No pincode/.test(b.message));
    });

    // ── the executor with fakes ───────────────────────────────────────────────
    let clock = Date.now();
    const okResult = (over: Record<string, unknown> = {}) => ({ outcome: "ok" as const, reason: "", payable: 12_345, sellingPrice: 19_999, fees: [{ label: "Invented Fee", amount: 49 }], discount: 7_703, codAvailable: true, codFee: 49, codReason: "", checkoutTotal: 12_345, deliveryDays: 3, deliveryText: "Delivery by Thu", seller: "Invented Retail", title: "Invented Phone", addressWorked: true, cartCleaned: true, exitIp: "203.0.113.9", ms: 1200, timings: {}, ...over });
    const world = { batch: false, sleeps: 0, locks: 0, releases: 0, lockRefuse: new Set<string>(), dead: [] as string[], enqueued: [] as Array<[string, number]>, concurrency: 0, logs: [] as string[], probes: [] as Array<{ pincode: string; mobile: string; url: string }> };
    let probeImpl: (input: { pincode: string; productUrl: string; address: { mobile: string } }, nth: number) => Promise<ReturnType<typeof okResult>> = async () => okResult();
    let onSleep: () => Promise<void> = async () => undefined;
    const deps: import("../services/pincodeCheckExecutor.js").ExecutorDeps = {
      now: () => new Date(clock),
      sleep: async () => {
        world.sleeps += 1;
        await onSleep();
      },
      probe: async (input) => {
        world.probes.push({ pincode: input.pincode, mobile: input.address.mobile, url: input.productUrl });
        return (await probeImpl(input, world.probes.length)) as never;
      },
      lock: async (email) => {
        if (world.lockRefuse.has(email)) return null;
        world.locks += 1;
        return async () => {
          world.releases += 1;
        };
      },
      session: async (accountId) => ({ ok: true, email: "x@verify.invalid", platformId: accountId, cookies: [{ name: "x", value: "invented" }], sessionSavedAt: new Date(0) }),
      egress: async () => ({ proxy: null, release: async () => undefined, required: false }),
      phone: async () => "9000000099",
      address: async (addressId) => ({ name: "Invented", mobile: "", pincode: addressId === 900001 ? "110001" : "600001", locality: "", addressLine1: "1 Invented Road", city: "X", state: "Y", addressType: "Home", gstNumber: "", companyName: "" }),
      batchRunning: async () => world.batch,
      checkoutActive: async () => false,
      reportDeadSession: async (a) => {
        world.dead.push(a.accountId);
      },
      sample: async (userId, want) => planner.sampleAccounts(userId, want, { busy: await planner.busyEmails(userId), locked: async () => new Set() }),
      enqueue: async (runId, idxs) => {
        for (const i of idxs) if (!world.enqueued.some(([r, x]) => r === runId && x === i)) world.enqueued.push([runId, i]);
      },
      setConcurrency: (c) => {
        world.concurrency = c;
      },
      resolveIds: async (url) => ({ pid: new URL(url).searchParams.get("pid") || "", lid: new URL(url).searchParams.get("lid") || "" }),
      log: (l) => world.logs.push(l),
    };
    const reset = () => {
      Object.assign(world, { batch: false, sleeps: 0, locks: 0, releases: 0, lockRefuse: new Set<string>(), dead: [], enqueued: [], logs: [], probes: [] });
      probeImpl = async () => okResult();
      onSleep = async () => undefined;
    };
    const tick = () => exec.coordinatorTick(ws, deps, SYS);
    const newRun = async (over: Partial<Parameters<typeof runs.createRun>[0]> = {}) => {
      const r = await runs.createRun({ userId: ws, trigger: "manual", by: "verify", systemId: SYS, now: new Date(clock), ...over });
      assert.ok(r.ok, !r.ok ? r.message : "");
      return String(r.run._id);
    };
    const runOf = async (id: string) => (await M.PincodeCheckRun.findById(id).lean())!;
    const drain = async (id: string) => {
      for (const [r, i] of [...world.enqueued]) if (r === id) await exec.runAccountJob(r, i, deps);
    };

    console.log("\nTHE EXECUTOR (fake Flipkart-facing steps, real Mongo)");
    await check("start to finish: accounts sampled per domain, one pincode each, every product; results written with no e-mail or phone; counts; closed and openKey gone", async () => {
      reset();
      const id = await newRun();
      await tick();
      let run = await runOf(id);
      assert.equal(run.status, "running");
      assert.equal(world.concurrency, 3);
      // accountsPerDomain 2 × 3 domains (d3 has one, d1/d2 lose their busy ones) — every free account at most once.
      assert.ok(run.assignments.length >= 2 && run.assignments.length <= 6, String(run.assignments.length));
      assert.equal(new Set(run.assignments.map((a) => a.accountId)).size, run.assignments.length);
      for (const a of run.assignments) assert.deepEqual(a.productKeys, [String(phoneA), String(phoneB)]);
      assert.ok(new Set(run.assignments.map((a) => a.pincode)).size === 2, "both pincodes have accounts");
      assert.ok(!run.assignments.some((a) => [busyQueued, busyRecent].map((x) => String(x._id)).includes(a.accountId)), "busy accounts left out");
      assert.equal(run.counts.planned, run.assignments.length * 2);
      assert.equal(world.enqueued.length, run.assignments.length);
      // The account is on record before the probe is called.
      probeImpl = async (input) => {
        const r = await runOf(id);
        const a = r.assignments.find((x) => x.state === "running");
        assert.ok(a?.current?.productKey, "the probe in flight is written before Flipkart is called");
        assert.equal(a.current.productKey, r.plan.products.find((p) => p.url === input.productUrl)?.key);
        return okResult();
      };
      await drain(id);
      run = await runOf(id);
      assert.equal(run.status, "finished");
      assert.equal(run.openKey, undefined);
      assert.equal(run.counts.done, run.counts.planned);
      assert.equal(run.counts.ok, run.counts.planned);
      assert.equal(run.counts.notChecked, 0);
      assert.ok(world.probes.every((p) => p.mobile === "9000000099"), "the delivery phone is the Ordering pool's");
      const rows = await M.PincodeCheckResult.find({ runId: run._id }).lean();
      assert.equal(rows.length, run.counts.planned);
      const contract = ["runId", "userId", "productKey", "productUrl", "pid", "title", "pincode", "addressId", "addressLabel", "accountId", "domain", "outcome", "reason", "payable", "sellingPrice", "fees", "discount", "codAvailable", "codFee", "deliveryDays", "deliveryText", "seller", "ms", "at"];
      for (const row of rows) {
        for (const k of contract) assert.ok(k in row, `result has ${k}`);
        const text = JSON.stringify(row);
        assert.doesNotMatch(text, /@|9000000099/, "no e-mail, no phone in a result");
        assert.equal(row.payable, 12_345);
        assert.ok(["Verify North", "Verify South"].includes(row.addressLabel));
      }
      assert.ok(world.releases === world.locks && world.locks === run.assignments.length, "each account locked once and released");
    });

    await check("paused while an order batch runs on this machine: the account lock is let go, the job waits, and goes on once the batch has ended", async () => {
      reset();
      const id = await newRun({ addressIds: [900001] });
      await tick();
      let seenPaused = false;
      probeImpl = async (_i, nth) => {
        if (nth === 1) {
          world.batch = true;
          await tick();
          seenPaused = (await runOf(id)).status === "paused";
        }
        return okResult();
      };
      onSleep = async () => {
        world.batch = false;
        await tick();
      };
      const first = world.enqueued[0];
      await exec.runAccountJob(first[0], first[1], deps);
      assert.ok(seenPaused, "the run read paused");
      assert.ok(world.sleeps >= 1, "the job waited");
      assert.equal(world.locks, 2, "the lock was taken again after the pause");
      assert.equal(world.releases, 2);
      assert.ok(world.logs.some((l) => /paused — an order batch/.test(l)) && world.logs.some((l) => /resumed/.test(l)));
      const run = await runOf(id);
      assert.equal(run.status, "running");
      assert.equal(run.assignments[first[1]].state, "done");
      assert.equal(run.assignments[first[1]].next, 2);
      await drain(id);
      assert.equal((await runOf(id)).status, "finished");
    });

    await check("a stop: the probe in flight finishes, nothing new starts, the rest is not checked, the run reads stopped", async () => {
      reset();
      const id = await newRun();
      await tick();
      probeImpl = async (_i, nth) => {
        if (nth === 1) await runs.requestStop(ws, id, "verify-stop");
        return okResult();
      };
      await drain(id);
      const run = await runOf(id);
      assert.equal(run.status, "stopped");
      assert.match(run.stopReason, /stopped by verify-stop/);
      assert.equal(world.probes.length, 1);
      assert.equal(run.counts.done, 1);
      assert.equal(run.counts.notChecked, run.counts.planned - 1);
      assert.equal(run.openKey, undefined);
    });

    await check("the stop time: probes after the deadline are not checked; the run reads stopped (stop time reached)", async () => {
      reset();
      const id = await newRun();
      await tick();
      const deadline = (await runOf(id)).deadlineAt!.getTime();
      probeImpl = async (_i, nth) => {
        if (nth === 2) clock = deadline + 1000;
        return okResult();
      };
      await drain(id);
      const run = await runOf(id);
      assert.equal(run.status, "stopped");
      assert.match(run.stopReason, /stop time was reached/);
      assert.equal(run.counts.done, 2);
      assert.equal(run.counts.notChecked, run.counts.planned - 2);
      clock = Date.now();
    });

    await check("queued behind an order batch: waits (says why), then stops at the stop time without checking anything", async () => {
      reset();
      world.batch = true;
      const id = await newRun();
      await tick();
      let run = await runOf(id);
      assert.equal(run.status, "queued");
      assert.match(run.waitingFor, /order batch/);
      assert.equal(world.enqueued.length, 0);
      clock = run.deadlineAt!.getTime() + 1;
      await tick();
      run = await runOf(id);
      assert.equal(run.status, "stopped");
      assert.match(run.stopReason, /order batch ran until the stop time/);
      clock = Date.now();
    });

    await check("a dead session (reported, rest not checked), an address refused (rest recorded refused, no further probe), an account busy (all not checked)", async () => {
      reset();
      const id = await newRun({ accountsPerPincode: 2 });
      await tick();
      const run0 = await runOf(id);
      assert.equal(run0.assignments.length, 4, "manual: 2 accounts per pincode");
      const [dead, refused, busy] = run0.assignments;
      const busyMail = String((await PlatformId.findById(busy.accountId).select("email").lean())!.email);
      world.lockRefuse.add(busyMail);
      probeImpl = async () => okResult();
      await exec.runAccountJob(id, 0, { ...deps, probe: async () => okResult({ outcome: "session_dead", reason: "Flipkart session not usable: rome answered 401", addressWorked: false, cartCleaned: null }) as never });
      const probesBefore = world.probes.length;
      let refusedCalls = 0;
      await exec.runAccountJob(id, 1, { ...deps, probe: async () => (refusedCalls++, okResult({ outcome: "address_refused", reason: "Flipkart refused the address for X (pincode/city): PINCODE_MAPPING_ERROR", addressWorked: false })) as never });
      await exec.runAccountJob(id, 2, deps);
      await exec.runAccountJob(id, 3, deps);
      const run = await runOf(id);
      assert.deepEqual(world.dead, [dead.accountId]);
      assert.equal(refusedCalls, 1, "the refused address is not tried again for the other product");
      assert.equal(world.probes.length - probesBefore, 2, "only the fourth account probed (2 products)");
      assert.equal(run.counts.sessionDead, 1);
      assert.equal(run.counts.addressRefused, 2);
      assert.equal(run.counts.ok, 2);
      assert.equal(run.counts.notChecked, 1 + 2, "dead: 1 left · busy: 2");
      assert.equal(run.assignments[2].note, "account busy — another flow holds its lock");
      assert.equal(run.status, "finished");
      const refusedRows = await M.PincodeCheckResult.find({ runId: run._id, accountId: new Types.ObjectId(refused.accountId) }).lean();
      assert.deepEqual(refusedRows.map((r) => r.outcome), ["address_refused", "address_refused"]);
    });

    await check("a job whose account is done, or whose run is closed, does nothing", async () => {
      reset();
      const id = await newRun({ addressIds: [900002] });
      await tick();
      await drain(id);
      const n = world.probes.length;
      await drain(id);
      assert.equal(world.probes.length, n);
    });

    await check("an order batch on a machine = a live checkout job of that machine; an old 'running' one is not", async () => {
      const ids = await db.collection("tradeflowjobs").insertMany([
        { userId: wsStr, email: mail("x", 1), status: "running", systemId: `${SYS}-a`, batchId: `verify-${tag}`, updatedAt: new Date(Date.now() - 2 * 3600_000) },
        { userId: wsStr, email: mail("x", 2), status: "running", systemId: `${SYS}-b`, batchId: `verify-${tag}`, updatedAt: new Date() },
      ]);
      assert.equal(await runs.orderBatchRunningHere(`${SYS}-a`), false);
      assert.equal(await runs.orderBatchRunningHere(`${SYS}-b`), true);
      assert.equal(await runs.orderBatchRunningHere(`${SYS}-none`), false);
      void ids;
    });

    // ── the schedule on throwaway lease collections ────────────────────────────
    console.log("\nTHE SCHEDULE (throwaway lease collections)");
    const throwaway = <T>(real: Model<T>, name: string): Model<T> => {
      const coll = `verify_pc_${tag}_${name}`;
      dropList.push(coll);
      return mongoose.model<T>(`VerifyPc${name}${tag}`, real.schema, coll) as Model<T>;
    };
    const ist = (s: string) => new Date(`${s.replace(" ", "T")}:00+05:30`);
    let sclock = ist("2026-12-01 00:50").getTime();
    const sdeps: import("../services/scheduleClock.js").ScheduleDeps = { Leases: throwaway(ScheduleLease, "leases"), Hosts: throwaway(ScheduleHost, "hosts"), Settings: throwaway(OrderSyncSettings, "settings"), Updates: throwaway(OrderUpdateRequest, "updates"), Runs: throwaway(OrderJobRun, "runs"), now: () => new Date(sclock) };
    const logs: string[] = [];
    const clk = clockLib.createScheduleClock({
      role: "worker",
      userId: wsStr,
      names: ["pincode_check"],
      serves: ["pincode_check"],
      runners: { pincode_check: sched.pincodeCheckRunner(wsStr, { now: () => new Date(sclock) }) },
      external: { pincode_check: sched.pincodeExternal(wsStr) },
      me: { systemId: SYS, host: `host-${tag}`, pid: 1, machine: `m-${tag}` },
      deps: sdeps,
      log: (l) => logs.push(l),
      startWaitMs: 10_000,
    });
    const lease = async () => (await sdeps.Leases.findOne({ userId: ws, name: "pincode_check" }).lean())!;
    await check("its clock is created from the settings (nightly 01:00, this machine preferred), once", async () => {
      assert.equal(await sched.seedPincodeCheckClock(wsStr, sdeps), true);
      assert.equal(await sched.seedPincodeCheckClock(wsStr, sdeps), false);
      const l = await lease();
      assert.deepEqual([l.clock.kind, l.clock.at, l.clock.preferSystemId, l.nextAt.toISOString()], ["daily", "01:00", config.systemId, ist("2026-12-01 01:00").toISOString()]);
      await clk.pollOnce();
      assert.ok((await lease()).armedAt, "armed by the first look");
    });
    let schedRunId = "";
    await check("01:00 is taken by one machine: a queued run under the lease (deadline 04:00), the tick names it", async () => {
      sclock = ist("2026-12-01 01:00").getTime() + 20_000;
      await clk.pollOnce();
      await clk.idle();
      const l = await lease();
      assert.equal(l.holder?.systemId, SYS);
      assert.equal(l.runRef?.kind, "pincode_check");
      schedRunId = String(l.runRef?.id);
      const run = await runOf(schedRunId);
      assert.deepEqual([run.trigger, run.status, run.schedule?.name], ["schedule", "queued", "pincode_check"]);
      assert.equal(run.deadlineAt?.toISOString(), ist("2026-12-01 04:00").toISOString());
      assert.equal(l.lastTick?.outcome, "ran");
      assert.match(l.lastTick?.reason || "", /2 phone\(s\) × 2 pincode\(s\) · 2 not a phone, skipped/);
      assert.equal(l.nextAt.toISOString(), ist("2026-12-02 01:00").toISOString());
      const state = await clockLib.runRefState({ kind: "pincode_check", id: schedRunId }, sdeps, new Date(sclock));
      assert.equal(state.open, true);
    });
    await check("the lease is released when its run closes (finished / stopped)", async () => {
      await runs.requestStop(ws, schedRunId, "verify");
      sclock += 60_000;
      await clk.pollOnce();
      const l = await lease();
      assert.equal(l.holder, null);
      assert.equal(l.lastTick?.outcome, "finished");
      assert.match(l.lastTick?.reason || "", /stopped/);
    });
    await check("a time while a run is open is skipped; nightly → hourly moves the next time; switched off is recorded", async () => {
      const blocker = await newRun({ now: new Date(sclock) });
      await db.collection("pincode_check_settings").updateOne({ userId: ws }, { $set: { mode: "hourly" } });
      await clk.pollOnce();
      let l = await lease();
      assert.deepEqual([l.clock.kind, l.clock.everyMin], ["every", 60]);
      assert.equal(l.nextAt.toISOString(), ist("2026-12-01 02:00").toISOString());
      sclock = ist("2026-12-01 02:00").getTime() + 10_000;
      await clk.pollOnce();
      await clk.idle();
      l = await lease();
      assert.equal(l.lastTick?.outcome, "skipped");
      assert.match(l.lastTick?.reason || "", /still queued/);
      await runs.requestStop(ws, blocker, "verify");
      await db.collection("pincode_check_settings").updateOne({ userId: ws }, { $set: { enabled: false } });
      sclock = ist("2026-12-01 03:00").getTime() + 10_000;
      await clk.pollOnce();
      l = await lease();
      assert.deepEqual([l.lastTick?.outcome, l.lastTick?.reason], ["skipped", "switched off"]);
      assert.equal(await M.PincodeCheckRun.countDocuments({ userId: ws, trigger: "schedule" }), 1, "only the 01:00 time made a run");
      await db.collection("pincode_check_settings").updateOne({ userId: ws }, { $set: { enabled: true, mode: "nightly" } });
    });
    clk.stop();

    // ── the routes ────────────────────────────────────────────────────────────
    console.log("\nTHE ROUTES");
    const app = express();
    app.use(express.json());
    app.use("/api/pincode-check", pincodeCheckRouter({ workspace: wsStr }));
    server = await new Promise<http.Server>((resolve) => {
      const s = app.listen(0, "127.0.0.1", () => resolve(s));
    });
    const port = (server.address() as AddressInfo).port;
    const call = async (method: string, path: string, body?: unknown) => {
      const res = await fetch(`http://127.0.0.1:${port}/api/pincode-check${path}`, { method, headers: { "content-type": "application/json" }, body: body ? JSON.stringify(body) : undefined });
      return { status: res.status, body: (await res.json()) as Record<string, unknown> };
    };
    await check("POST /run → 201 { runId }; again → 409 with that id; GET /runs/:id → the run with counts, no assignments or token; stop → stopped", async () => {
      const a = await call("POST", "/run", { userId: wsStr, by: "verify", productIds: [String(phoneA)], addressIds: [900001], accountsPerPincode: 1 });
      assert.equal(a.status, 201, JSON.stringify(a.body));
      const runId = String(a.body.runId);
      const b = await call("POST", "/run", { userId: wsStr, by: "verify" });
      assert.deepEqual([b.status, b.body.runId], [409, runId]);
      const g = await call("GET", `/runs/${runId}?userId=${wsStr}`);
      assert.equal(g.status, 200);
      assert.deepEqual(Object.keys(g.body.counts as object).sort(), ["addressRefused", "done", "error", "notChecked", "notDeliverable", "ok", "outOfStock", "planned", "sessionDead"]);
      assert.equal((g.body.plan as { products: unknown[] }).products.length, 1);
      assert.ok(!("assignments" in g.body) && !("openKey" in g.body) && !JSON.stringify(g.body).includes("token"));
      const s = await call("POST", `/runs/${runId}/stop`, { userId: wsStr, by: "verify" });
      assert.deepEqual([s.status, s.body.status], [200, "stopped"]);
    });
    await check("the routes refuse: another workspace, no userId, a bad list, accountsPerPincode 0, an unknown run", async () => {
      assert.equal((await call("POST", "/run", { userId: String(oid()), by: "x" })).status, 400);
      assert.equal((await call("POST", "/run", { by: "x" })).status, 400);
      assert.equal((await call("POST", "/run", { userId: wsStr, productIds: "nope" })).status, 400);
      assert.equal((await call("POST", "/run", { userId: wsStr, accountsPerPincode: 0 })).status, 400);
      assert.equal((await call("GET", `/runs/${String(oid())}?userId=${wsStr}`)).status, 404);
      assert.equal((await call("POST", `/runs/${String(oid())}/stop`, { userId: wsStr })).status, 404);
      assert.equal(await runs.openRunOf(ws), null);
    });

    await check("the results collection has the contract's indexes and the 30-day TTL", async () => {
      const idx = await db.collection("pincode_check_results").indexes();
      const keys = idx.map((i) => JSON.stringify(i.key));
      for (const k of ['{"runId":1}', '{"userId":1,"at":-1}', '{"runId":1,"productKey":1,"pincode":1}']) assert.ok(keys.includes(k), k);
      assert.ok(idx.some((i) => JSON.stringify(i.key) === '{"at":1}' && i.expireAfterSeconds === M.RESULT_TTL_SEC));
    });
  } finally {
    // ── clean-up ──────────────────────────────────────────────────────────────
    await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
    const del = {
      pincode_check_results: (await M.PincodeCheckResult.deleteMany({ userId: invented })).deletedCount,
      pincode_check_runs: (await M.PincodeCheckRun.deleteMany({ userId: invented })).deletedCount,
      pincode_check_settings: (await db.collection("pincode_check_settings").deleteMany({ userId: invented })).deletedCount,
      platformids: (await db.collection("platformids").deleteMany({ userId: invented })).deletedCount,
      tradeflowjobs: (await db.collection("tradeflowjobs").deleteMany({ userId: String(invented) })).deletedCount,
      scrape_products: (await db.collection("scrape_products").deleteMany({ userId: invented })).deletedCount,
      addresses: (await db.collection("addresses").deleteMany({ userId: invented })).deletedCount,
    };
    for (const c of dropList) await db.dropCollection(c).catch(() => undefined);
    const left = {
      pincode_check_results: await M.PincodeCheckResult.countDocuments({ userId: invented }),
      pincode_check_runs: await M.PincodeCheckRun.countDocuments({ userId: invented }),
      pincode_check_settings: await db.collection("pincode_check_settings").countDocuments({ userId: invented }),
      platformids: await db.collection("platformids").countDocuments({ $or: [{ userId: invented }, { email: new RegExp(`^pc-${tag}-`) }] }),
      tradeflowjobs: await db.collection("tradeflowjobs").countDocuments({ userId: String(invented) }),
      scrape_products: await db.collection("scrape_products").countDocuments({ userId: invented }),
      addresses: await db.collection("addresses").countDocuments({ userId: invented }),
      throwaway: (await db.listCollections({ name: new RegExp(`^verify_pc_${tag}_`) }, { nameOnly: true }).toArray()).length,
    };
    console.log(`\ncleaned up: ${Object.entries(del).map(([k, v]) => `${k} ${v}`).join(" · ")} · ${dropList.length} throwaway collection(s) dropped`);
    const total = Object.values(left).reduce((a, b) => a + b, 0);
    console.log(`left behind: ${Object.entries(left).map(([k, v]) => `${k} ${v}`).join(" · ")} — ${total ? "NOT CLEAN" : "nothing"}`);
    if (total) failed += 1;
    await mongoose.disconnect();
  }
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
