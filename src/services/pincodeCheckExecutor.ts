import mongoose, { Types } from "mongoose";
import { config } from "../config.js";
import { usableOrderingPhones } from "../lib/phone.js";
import {
  OPEN_RUN_STATUSES,
  OUTCOME_COUNTER,
  PincodeCheckResult,
  PincodeCheckRun,
  type IPincodeCheckRun,
  type PlanProduct,
  type RunAssignment,
} from "../models/PincodeCheck.js";
import { PlatformId } from "../models/PlatformId.js";
import type { AddressDetails } from "../types.js";
import { lockAccount } from "./accountLock.js";
import { parseProductIds, resolveProductIds, type HttpProxy } from "./httpCheckoutSteps.js";
import { runHttpProbe, type ProbeInput, type ProbeResult } from "./httpProbe.js";
import { nextOrderingPhone } from "./orderingPhonePool.js";
import { buildPlan, busyEmails, sampleAccounts, type AccountRef } from "./pincodeCheckPlanner.js";
import { closeRun, orderBatchRunningHere } from "./pincodeCheckRuns.js";
import { claimEgress } from "./proxyPool.js";
import { currentProxyMode } from "./proxyMode.js";
import { markSessionEligibleForRelogin } from "./sessionEligibility.js";
import { resolveAddress, resolveLoggedInSession, type SessionLookup } from "./sessionStore.js";

/**
 * The pincode check's executor, in the worker (role `pincode`):
 *
 *   coordinator  every COORDINATOR_TICK_MS it drives this machine's open runs:
 *                a queued run waits while an order batch runs on this machine,
 *                then samples its accounts (pincodeCheckPlanner.ts), writes
 *                its assignments and puts one `price_probe` job per account on
 *                the queue; a running run is `paused` while an order batch
 *                runs here and `running` again after; jobs a queue lost are put
 *                back (same job id: a no-op while they exist); a run whose
 *                accounts are all done is closed.
 *   account job  one account, one pincode, its products in order: before each
 *                probe the run is read — stopped or past its deadline: the
 *                rest is "not checked"; paused: the account lock is let go
 *                and the job waits. The account is locked (account:lock, skip
 *                when another flow holds it), its session read, a proxy
 *                leased, the pincode's address taken with a delivery phone
 *                from the Ordering Phone pool (rotated per run). The probe in
 *                flight is written on the run (account id + product) BEFORE
 *                Flipkart is called. A dead session is reported through the
 *                one hand-off (HTTP only: unconfirmed — the status is left as
 *                it is) and ends the account; an address Flipkart refuses ends
 *                it too, its remaining products recorded as refused without
 *                another call.
 *
 * Every Flipkart-facing step is behind ExecutorDeps so the tests and the check
 * script run it with fakes. Nothing here pays: the probe cannot (httpProbe.ts).
 */

export const COORDINATOR_TICK_MS = 10_000;
const REAP_EVERY_MS = 60_000;
const PAUSE_POLL_MS = 5_000;
/** An account's lock: long enough for its products, short enough to lapse soon after a dead worker. */
const PROBE_LOCK_MS = 30 * 60_000;

export interface ExecutorDeps {
  now(): Date;
  sleep(ms: number): Promise<void>;
  probe(input: ProbeInput): Promise<ProbeResult>;
  lock(email: string, holder: string, ttlMs: number): Promise<(() => Promise<void>) | null>;
  session(accountId: string): Promise<SessionLookup>;
  /** A proxy for one account's probes; `required` = the pool is empty and the proxy mode says required. */
  egress(holder: string): Promise<{ proxy: HttpProxy | null; release: () => Promise<void>; required: boolean }>;
  phone(userId: Types.ObjectId, runId: string): Promise<string>;
  address(addressId: number): Promise<AddressDetails>;
  batchRunning(): Promise<boolean>;
  /** Does this e-mail have a checkout job queued or running (any machine)? */
  checkoutActive(email: string): Promise<boolean>;
  reportDeadSession(args: { userId: Types.ObjectId; accountId: string; email: string; reason: string; sessionSavedAt: Date | null; runId: string }): Promise<void>;
  sample(userId: Types.ObjectId, want: number): Promise<Record<string, AccountRef[]>>;
  enqueue(runId: string, idxs: number[]): Promise<void>;
  setConcurrency(n: number): void;
  resolveIds(url: string, proxy: HttpProxy | null): Promise<{ pid: string; lid: string } | null>;
  log(line: string): void;
}

// ── the real deps ──────────────────────────────────────────────────────────

const phonePools = new Map<string, { at: number; pool: string[] }>();
const idCache = new Map<string, { pid: string; lid: string } | null>();

export function realDeps(over: Partial<ExecutorDeps> & Pick<ExecutorDeps, "enqueue" | "setConcurrency">): ExecutorDeps {
  return {
    now: () => new Date(),
    sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
    probe: runHttpProbe,
    lock: lockAccount,
    session: resolveLoggedInSession,
    egress: async (holder) => {
      const lease = await claimEgress(holder).catch(() => ({ egress: null, release: async () => undefined }));
      const required = !lease.egress && (await currentProxyMode().catch(() => "off")) === "required";
      return { proxy: lease.egress?.proxy ?? null, release: lease.release, required };
    },
    phone: async (userId, runId) => {
      let entry = phonePools.get(String(userId));
      if (!entry || Date.now() - entry.at > 5 * 60_000) {
        const rows = await mongoose.connection.db!.collection("orderingphones").find({ userId, isActive: true }, { projection: { phoneNumber: 1 } }).toArray();
        entry = { at: Date.now(), pool: usableOrderingPhones(rows.map((r) => String(r.phoneNumber || ""))) };
        phonePools.set(String(userId), entry);
      }
      return nextOrderingPhone(entry.pool, `pincode-check-${runId}`);
    },
    address: (addressId) => resolveAddress({ addressId }),
    batchRunning: () => orderBatchRunningHere(),
    checkoutActive: async (email) => Boolean(await mongoose.connection.db!.collection("tradeflowjobs").findOne({ email, status: { $in: ["queued", "running"] } }, { projection: { _id: 1 } })),
    reportDeadSession: async (a) => {
      await markSessionEligibleForRelogin({ userId: a.userId, platformId: a.accountId, email: a.email, reason: `Pincode check: ${a.reason}`, flow: "pincode_check", confirmed: false, sessionSavedAt: a.sessionSavedAt, via: "api", requestId: a.runId });
    },
    sample: async (userId, want) => sampleAccounts(userId, want, { busy: await busyEmails(userId) }),
    resolveIds: async (url, proxy) => {
      const direct = parseProductIds(url);
      if (direct) return direct;
      if (!idCache.has(url)) idCache.set(url, await resolveProductIds(url, proxy).catch(() => null));
      return idCache.get(url) ?? null;
    },
    log: (line) => console.log(`[pincode-check] ${line}`),
    ...over,
  };
}

// ── run control ────────────────────────────────────────────────────────────

type Control = { kind: "go" } | { kind: "paused" } | { kind: "stop"; note: string };

async function control(runId: string, deps: ExecutorDeps): Promise<Control> {
  const run = await PincodeCheckRun.findById(runId).select("status stopRequestedAt stopRequestedBy deadlineAt").lean();
  if (!run || !OPEN_RUN_STATUSES.includes(run.status)) return { kind: "stop", note: "the run is closed" };
  if (run.stopRequestedAt) return { kind: "stop", note: `stopped by ${run.stopRequestedBy || "someone"}` };
  if (run.deadlineAt && deps.now().getTime() >= new Date(run.deadlineAt).getTime()) return { kind: "stop", note: "the stop time was reached" };
  return run.status === "paused" ? { kind: "paused" } : { kind: "go" };
}

/** Close the run once every account is done: finished, or stopped when it was stopped / ran out of time. */
export async function closeIfDone(runId: string, deps: Pick<ExecutorDeps, "now">): Promise<boolean> {
  const run = await PincodeCheckRun.findOne({ _id: runId, status: { $in: OPEN_RUN_STATUSES }, startedAt: { $ne: null }, assignments: { $not: { $elemMatch: { state: { $ne: "done" } } } } })
    .select("stopRequestedAt stopRequestedBy deadlineAt counts")
    .lean();
  if (!run) return false;
  const now = deps.now();
  const left = Math.max(0, (run.counts?.planned || 0) - (run.counts?.done || 0));
  if (run.stopRequestedAt) return closeRun(runId, "stopped", `stopped by ${run.stopRequestedBy || "someone"}`, now);
  if (left > 0 && run.deadlineAt && now.getTime() >= new Date(run.deadlineAt).getTime()) return closeRun(runId, "stopped", `the stop time was reached — ${left} probe(s) not checked`, now);
  return closeRun(runId, "finished", left ? `${left} probe(s) not checked` : "", now);
}

// ── one account ────────────────────────────────────────────────────────────

const A = (idx: number, field: string) => `assignments.${idx}.${field}`;

async function writeResult(run: IPincodeCheckRun, a: RunAssignment, product: PlanProduct, r: Pick<ProbeResult, "outcome" | "reason"> & Partial<ProbeResult>, at: Date): Promise<void> {
  const pin = run.plan.pincodes.find((p) => p.pincode === a.pincode);
  const row = {
    runId: run._id,
    userId: run.userId,
    productKey: product.key,
    productUrl: product.url,
    pid: product.pid,
    title: (r.title || product.title || "").slice(0, 300),
    pincode: a.pincode,
    addressId: a.addressId,
    addressLabel: pin?.label || "",
    accountId: new Types.ObjectId(a.accountId),
    domain: a.domain,
    outcome: r.outcome,
    reason: r.reason || "",
    payable: r.payable ?? null,
    sellingPrice: r.sellingPrice ?? null,
    fees: r.fees || [],
    discount: r.discount ?? null,
    codAvailable: r.codAvailable ?? null,
    codFee: r.codFee ?? null,
    deliveryDays: r.deliveryDays ?? null,
    deliveryText: r.deliveryText || "",
    seller: r.seller || "",
    ms: r.ms ?? 0,
    at,
    codReason: r.codReason || "",
    checkoutTotal: r.checkoutTotal ?? null,
    cartCleaned: r.cartCleaned ?? null,
  };
  // One row per (run, account, product): a probe redone after a worker restart replaces its row.
  await PincodeCheckResult.updateOne({ runId: run._id, accountId: row.accountId, productKey: product.key }, { $set: row }, { upsert: true });
}

async function advance(runId: string, idx: number, next: number, outcome: keyof typeof OUTCOME_COUNTER, now: Date): Promise<void> {
  await PincodeCheckRun.updateOne({ _id: runId }, { $set: { [A(idx, "next")]: next, [A(idx, "current")]: null, heartbeatAt: now }, $inc: { "counts.done": 1, [`counts.${OUTCOME_COUNTER[outcome]}`]: 1 } });
}

/**
 * One account of a run: its products at its pincode, from where it got to.
 * Never throws for a Flipkart answer; a database error ends the job (the
 * coordinator puts it back, and it carries on from `next`).
 */
export async function runAccountJob(runId: string, idx: number, deps: ExecutorDeps): Promise<void> {
  const run = await PincodeCheckRun.findById(runId).lean();
  if (!run || !OPEN_RUN_STATUSES.includes(run.status) || !run.startedAt) return;
  const a = run.assignments?.[idx];
  if (!a || a.state === "done") return;
  const products = new Map(run.plan.products.map((p) => [p.key, p]));
  const holder = `pincode-check:${runId}:${idx}`;
  let release: (() => Promise<void>) | null = null;
  let egress: Awaited<ReturnType<ExecutorDeps["egress"]>> | null = null;
  let session: Extract<SessionLookup, { ok: true }> | null = null;
  let address: AddressDetails | null = null;
  let note = "";
  let next = a.next || 0;
  let lastGoodPin = "";
  const row = await PlatformId.findById(a.accountId).select("email").lean();
  const email = String(row?.email || "").toLowerCase();
  await PincodeCheckRun.updateOne({ _id: runId }, { $set: { [A(idx, "state")]: "running", ...(a.startedAt ? {} : { [A(idx, "startedAt")]: deps.now() }) } });
  try {
    if (!email) {
      note = "the account is no longer in Platform IDs";
      return;
    }
    while (next < a.productKeys.length) {
      // The run, before every probe: stopped, out of time, paused.
      let ctl = await control(runId, deps);
      if (ctl.kind === "paused") {
        if (release) {
          await release();
          release = null;
        }
        while (ctl.kind === "paused") {
          await deps.sleep(PAUSE_POLL_MS);
          ctl = await control(runId, deps);
        }
      }
      if (ctl.kind === "stop") {
        note = ctl.note;
        break;
      }
      if (!release) {
        release = await deps.lock(email, holder, PROBE_LOCK_MS);
        if (!release) {
          note = "account busy — another flow holds its lock";
          break;
        }
        if (await deps.checkoutActive(email)) {
          note = "account busy — it has a checkout job";
          break;
        }
      }
      if (!session) {
        const s = await deps.session(a.accountId);
        if (!s.ok) {
          note = `session not usable: ${s.reason}`;
          break;
        }
        session = s;
      }
      if (!egress) {
        egress = await deps.egress(holder);
        if (!egress.proxy && egress.required) {
          note = "no free proxy (the proxy mode is required)";
          break;
        }
      }
      if (!address) {
        const phone = await deps.phone(run.userId, runId);
        if (!phone) {
          note = "the Ordering Phone pool has no usable number";
          break;
        }
        address = { ...(await deps.address(a.addressId)), mobile: phone };
      }
      const key = a.productKeys[next];
      const product = products.get(key);
      if (!product) {
        await writeResult(run, a, { key, url: "", pid: "", title: "" }, { outcome: "error", reason: "the product is not in the run's plan" }, deps.now());
        await advance(runId, idx, ++next, "error", deps.now());
        continue;
      }
      // The account is on record BEFORE Flipkart is called.
      await PincodeCheckRun.updateOne({ _id: runId }, { $set: { [A(idx, "current")]: { productKey: key, at: deps.now() }, heartbeatAt: deps.now() } });
      const ids = await deps.resolveIds(product.url, egress.proxy);
      const r = await deps.probe({ cookies: session.cookies, proxy: egress.proxy, productUrl: product.url, ids, pincode: a.pincode, address, cleanupPincode: lastGoodPin || undefined, log: () => undefined });
      if (r.addressWorked) lastGoodPin = a.pincode;
      await writeResult(run, a, product, r, deps.now());
      await advance(runId, idx, ++next, r.outcome, deps.now());
      if (r.cartCleaned === false) deps.log(`run ${runId}: account ${a.accountId} — ${product.pid || key} may still be in its cart`);
      if (r.outcome === "session_dead") {
        note = "session dead";
        await deps.reportDeadSession({ userId: run.userId, accountId: a.accountId, email, reason: r.reason, sessionSavedAt: session.sessionSavedAt, runId }).catch(() => undefined);
        break;
      }
      if (r.outcome === "address_refused") {
        // The address is the pincode's: every other product here would be refused too. Recorded, not tried again.
        while (next < a.productKeys.length) {
          const k = a.productKeys[next];
          const p = products.get(k) || { key: k, url: "", pid: "", title: "" };
          await writeResult(run, a, p, { outcome: "address_refused", reason: `${r.reason} (not tried again on this account)`, ms: 0 }, deps.now());
          await advance(runId, idx, ++next, "address_refused", deps.now());
        }
        note = "address refused";
        break;
      }
    }
  } finally {
    const left = Math.max(0, a.productKeys.length - next);
    await PincodeCheckRun.updateOne(
      { _id: runId },
      { $set: { [A(idx, "state")]: "done", [A(idx, "finishedAt")]: deps.now(), [A(idx, "current")]: null, [A(idx, "note")]: note }, ...(left ? { $inc: { "counts.notChecked": left } } : {}) }
    ).catch(() => undefined);
    if (release) await release().catch(() => undefined);
    if (egress) await egress.release().catch(() => undefined);
    if (left && note) deps.log(`run ${runId}: account ${a.accountId} ended with ${left} probe(s) not checked — ${note}`);
    await closeIfDone(runId, deps).catch(() => undefined);
  }
}

// ── the coordinator ────────────────────────────────────────────────────────

/** Sample the accounts, write the assignments, queue the account jobs. */
export async function startRun(run: IPincodeCheckRun, deps: ExecutorDeps): Promise<void> {
  const o = run.options;
  const P = run.plan.pincodes.length;
  const want = Math.max(o.accountsPerDomain, o.accountsPerPincode ? P * o.accountsPerPincode : P * o.minAccountsPerPincode);
  const plan = buildPlan({
    pincodes: run.plan.pincodes,
    productKeys: run.plan.products.map((p) => p.key),
    accountsByDomain: await deps.sample(run.userId, want),
    accountsPerDomain: o.accountsPerDomain,
    minAccountsPerPincode: o.minAccountsPerPincode,
    accountsPerPincode: o.accountsPerPincode,
    maxProductsPerAccount: o.maxProductsPerAccount,
  });
  const now = deps.now();
  if (!plan.assignments.length) {
    await PincodeCheckRun.updateOne({ _id: run._id, status: "queued" }, { $set: { startedAt: now, "plan.notes": [...(run.plan.notes || []), ...plan.notes] } });
    await closeRun(run._id, "failed", "no free logged-in account to check with", now, { error: "no free logged-in account with a saved session (every sampled one was busy, locked or used in the last 6 h)" });
    return;
  }
  const assignments: RunAssignment[] = plan.assignments.map((x) => ({ ...x, next: 0, state: "pending", current: null, note: "", startedAt: null, finishedAt: null }));
  const res = await PincodeCheckRun.updateOne(
    { _id: run._id, status: "queued" },
    { $set: { status: "running", startedAt: now, waitingFor: "", assignments, "plan.accounts": assignments.length, "plan.probes": plan.probes, "plan.notes": [...(run.plan.notes || []), ...plan.notes].slice(0, 60), "counts.planned": plan.probes, heartbeatAt: now } }
  );
  if (!res.modifiedCount) return;
  deps.setConcurrency(o.parallel);
  await deps.enqueue(String(run._id), assignments.map((_, i) => i));
  deps.log(`run ${run._id} started — ${assignments.length} account(s), ${P} pincode(s), ${run.plan.products.length} product(s), ${plan.probes} probe(s), ${o.parallel} at once`);
}

const lastReap = new Map<string, number>();

/** One look at this machine's open runs (see the file comment). */
export async function coordinatorTick(userId: Types.ObjectId, deps: ExecutorDeps, systemId: string = config.systemId): Promise<void> {
  const runs = await PincodeCheckRun.find({ userId, systemId, status: { $in: OPEN_RUN_STATUSES } }).lean();
  if (!runs.length) return;
  const batch = await deps.batchRunning();
  const now = deps.now();
  for (const run of runs) {
    const id = String(run._id);
    const pastDeadline = Boolean(run.deadlineAt && now.getTime() >= new Date(run.deadlineAt).getTime());
    if (run.status === "queued") {
      if (run.stopRequestedAt) await closeRun(id, "stopped", `stopped by ${run.stopRequestedBy || "someone"} before it started`, now);
      else if (pastDeadline) await closeRun(id, "stopped", batch ? "an order batch ran until the stop time — nothing was checked" : "the stop time came before it started", now);
      else if (batch) await PincodeCheckRun.updateOne({ _id: id, status: "queued" }, { $set: { waitingFor: "an order batch is running on this machine", heartbeatAt: now } });
      else await startRun(run, deps);
      continue;
    }
    if (run.status === "running" && batch && !run.stopRequestedAt && !pastDeadline) {
      await PincodeCheckRun.updateOne({ _id: id, status: "running" }, { $set: { status: "paused", waitingFor: "an order batch is running on this machine", heartbeatAt: now } });
      deps.log(`run ${id} paused — an order batch is running on this machine`);
    } else if (run.status === "paused" && (!batch || run.stopRequestedAt || pastDeadline)) {
      // Resumed — or, to stop, let the waiting jobs see the stop and end.
      await PincodeCheckRun.updateOne({ _id: id, status: "paused" }, { $set: { status: "running", waitingFor: "", heartbeatAt: now } });
      if (!batch) deps.log(`run ${id} resumed — no order batch on this machine`);
    } else {
      await PincodeCheckRun.updateOne({ _id: id }, { $set: { heartbeatAt: now } });
    }
    // Jobs the queue lost (a Redis restart): put back. The same job id is a no-op while the job exists.
    if (now.getTime() - (lastReap.get(id) || 0) >= REAP_EVERY_MS) {
      lastReap.set(id, now.getTime());
      const open = (run.assignments || []).map((x, i) => (x.state === "done" ? -1 : i)).filter((i) => i >= 0);
      if (open.length) await deps.enqueue(id, open);
    }
    if (await closeIfDone(id, deps)) lastReap.delete(id);
  }
}

export interface Coordinator {
  tick(): Promise<void>;
  stop(): void;
}

export function startCoordinator(userId: string, deps: ExecutorDeps, everyMs = COORDINATOR_TICK_MS): Coordinator {
  const uid = new Types.ObjectId(userId);
  let busy = false;
  let timer: NodeJS.Timeout | null = null;
  const tick = async () => {
    if (busy) return;
    busy = true;
    try {
      await coordinatorTick(uid, deps);
    } catch (err) {
      console.warn(`[pincode-check] coordinator: ${err instanceof Error ? err.message.split("\n")[0] : err}`);
    } finally {
      busy = false;
    }
  };
  timer = setInterval(() => void tick(), everyMs);
  timer.unref();
  void tick();
  return { tick, stop: () => timer && clearInterval(timer) };
}

/**
 * A price_probe job carries a run id and an account index — nothing else. One that carries anything more (an
 * order's fields, a product, an address, a payment mode) is refused: the queue is not a way into the order flow.
 */
export function assertProbeJob(data: unknown): { runId: string; idx: number } {
  const d = (data || {}) as Record<string, unknown>;
  const extra = Object.keys(d).filter((k) => k !== "runId" && k !== "idx");
  if (extra.length) throw new Error(`refused: a pincode check job carries only runId and idx (it had ${extra.join(", ")})`);
  if (!Types.ObjectId.isValid(String(d.runId)) || !Number.isInteger(d.idx) || Number(d.idx) < 0) throw new Error("refused: not a pincode check job (runId / idx)");
  return { runId: String(d.runId), idx: Number(d.idx) };
}
