import { Types } from "mongoose";
import mongoose from "mongoose";
import { config } from "../config.js";
import {
  EMPTY_COUNTS,
  OPEN_RUN_STATUSES,
  PincodeCheckResult,
  PincodeCheckRun,
  PincodeCheckSettings,
  type IPincodeCheckRun,
  type IPincodeCheckSettings,
  type PincodeCheckMode,
  type PincodeRunStatus,
} from "../models/PincodeCheck.js";
import { loadPincodes, loadProducts } from "./pincodeCheckPlanner.js";
import { minutesOfDay, nextSlot } from "./scheduleClock.js";

/**
 * The pincode check's runs: the settings as Trade Flow reads them, a run's
 * deadline, creating one (one open run per workspace), stopping and closing
 * one, and whether an order batch is running on this machine.
 *
 *   one open run   a run carries `openKey` = its workspace id while it is
 *                  queued, running or paused; a unique sparse index on it makes
 *                  a second open run impossible, whichever Mac or route tries
 *                  (409 with the open run's id). Closing unsets it.
 *   deadline       nightly: the next `stopAt` (IST) after the scheduled time;
 *                  hourly: the scheduled time + `hourlyMaxMinutes`; a manual
 *                  run (Run now): MANUAL_RUN_MINUTES after it was asked for.
 */

export const MANUAL_RUN_MINUTES = 180;

export interface PincodeSettings {
  enabled: boolean;
  mode: PincodeCheckMode;
  nightlyAt: string;
  stopAt: string;
  hourlyMaxMinutes: number;
  productIds: Types.ObjectId[];
  extraLinks: string[];
  addressIds: number[];
  accountsPerDomain: number;
  minAccountsPerPincode: number;
  parallel: number;
  maxProductsPerAccount: number;
  telegramEnabled: boolean;
  changedBy: string;
  changedAt: Date | null;
}

const clampInt = (v: unknown, lo: number, hi: number, dflt: number) => {
  const n = Number(v);
  return Number.isFinite(n) ? Math.min(hi, Math.max(lo, Math.round(n))) : dflt;
};
const hhmm = (v: unknown, dflt: string) => {
  try {
    const m = minutesOfDay(String(v ?? ""));
    return `${String(Math.floor(m / 60)).padStart(2, "0")}:${String(m % 60).padStart(2, "0")}`;
  } catch {
    return dflt;
  }
};

/** The contract's defaults and ranges; a missing document is the defaults (switched off, nothing ticked). */
export function normalizeSettings(doc: Partial<IPincodeCheckSettings> | null | undefined): PincodeSettings {
  const d = doc || {};
  return {
    enabled: d.enabled === true,
    mode: d.mode === "hourly" ? "hourly" : "nightly",
    nightlyAt: hhmm(d.nightlyAt, "01:00"),
    stopAt: hhmm(d.stopAt, "04:00"),
    hourlyMaxMinutes: clampInt(d.hourlyMaxMinutes, 10, 55, 50),
    productIds: (Array.isArray(d.productIds) ? d.productIds : []).filter((x) => Types.ObjectId.isValid(String(x))).map((x) => new Types.ObjectId(String(x))),
    extraLinks: (Array.isArray(d.extraLinks) ? d.extraLinks : []).map((s) => String(s || "").trim()).filter(Boolean),
    addressIds: (Array.isArray(d.addressIds) ? d.addressIds : []).map(Number).filter((n) => Number.isInteger(n)),
    accountsPerDomain: clampInt(d.accountsPerDomain, 1, 30, 15),
    minAccountsPerPincode: clampInt(d.minAccountsPerPincode, 1, 10, 3),
    parallel: clampInt(d.parallel, 1, 24, 12),
    maxProductsPerAccount: clampInt(d.maxProductsPerAccount, 1, 100, 50),
    telegramEnabled: d.telegramEnabled !== false,
    changedBy: String(d.changedBy || ""),
    changedAt: d.changedAt || null,
  };
}

export async function readSettings(userId: Types.ObjectId): Promise<PincodeSettings> {
  return normalizeSettings(await PincodeCheckSettings.findOne({ userId }).lean());
}

/** The schedule clock of the pincode check, from its settings: daily at nightlyAt, or every hour at :00. */
export function clockFromSettings(s: Pick<PincodeSettings, "mode" | "nightlyAt">): { kind: "daily" | "every"; at: string; everyMin: number; phaseMin: number; lateMin: number } {
  return s.mode === "hourly" ? { kind: "every", at: "", everyMin: 60, phaseMin: 0, lateMin: 15 } : { kind: "daily", at: s.nightlyAt, everyMin: 0, phaseMin: 0, lateMin: 60 };
}

/** When a run must stop at the latest. `slotAt` = the scheduled time (null for a manual run). */
export function deadlineFor(trigger: "schedule" | "manual", s: Pick<PincodeSettings, "mode" | "stopAt" | "hourlyMaxMinutes">, now: Date, slotAt: Date | null = null): Date {
  if (trigger === "manual") return new Date(now.getTime() + MANUAL_RUN_MINUTES * 60_000);
  const from = slotAt || now;
  if (s.mode === "hourly") return new Date(from.getTime() + s.hourlyMaxMinutes * 60_000);
  return nextSlot({ kind: "daily", at: s.stopAt, everyMin: 0, phaseMin: 0, tz: "Asia/Kolkata" }, from);
}

const indexed = new Set<string>();

/** The runs' and the results' indexes (results: the contract's three + the 30-day TTL). Once per process; a clash is said, not fatal. */
export async function ensurePincodeCheckIndexes(): Promise<void> {
  for (const model of [PincodeCheckRun, PincodeCheckResult] as Array<{ modelName: string; createIndexes(): Promise<unknown> }>) {
    if (indexed.has(model.modelName)) continue;
    try {
      await model.createIndexes();
      indexed.add(model.modelName);
    } catch (err) {
      console.warn(`[pincode-check] ${model.modelName} indexes: ${err instanceof Error ? err.message.split("\n")[0] : err}`);
      if (model.modelName === "PincodeCheckRun") throw err; // one open run per workspace rests on it
    }
  }
}

export async function openRunOf(userId: Types.ObjectId): Promise<IPincodeCheckRun | null> {
  return PincodeCheckRun.findOne({ userId, status: { $in: OPEN_RUN_STATUSES } }).lean();
}

export interface CreateRunInput {
  userId: Types.ObjectId;
  trigger: "schedule" | "manual";
  by: string;
  productIds?: unknown[];
  extraLinks?: unknown[];
  addressIds?: unknown[];
  accountsPerPincode?: unknown;
  schedule?: { name: string; token: string; slotAt: Date | null } | null;
  now?: Date;
  systemId?: string;
  host?: string;
  settings?: PincodeSettings;
}

export type CreateRunResult =
  | { ok: true; run: IPincodeCheckRun }
  | { ok: false; status: 409; message: string; runId: string }
  | { ok: false; status: 400; message: string; runId?: undefined };

/**
 * A new run, queued: its products and pincodes resolved now (phones only), its
 * accounts sampled when it starts (the worker's coordinator). A manual run may
 * name a subset; anything not given comes from the settings.
 */
export async function createRun(input: CreateRunInput): Promise<CreateRunResult> {
  const now = input.now || new Date();
  const s = input.settings || (await readSettings(input.userId));
  const open = await openRunOf(input.userId);
  if (open) return { ok: false, status: 409, message: `A pincode check run is already ${open.status}`, runId: String(open._id) };
  const productIds = Array.isArray(input.productIds) ? input.productIds : s.productIds;
  const extraLinks = Array.isArray(input.extraLinks) ? input.extraLinks : s.extraLinks;
  const addressIds = Array.isArray(input.addressIds) ? input.addressIds : s.addressIds;
  const k = input.accountsPerPincode == null || input.accountsPerPincode === "" ? null : Number(input.accountsPerPincode);
  if (k != null && !(Number.isInteger(k) && k >= 1 && k <= 30)) return { ok: false, status: 400, message: "accountsPerPincode must be a whole number from 1 to 30" };
  const prod = await loadProducts(input.userId, productIds, extraLinks);
  const pins = await loadPincodes(input.userId, addressIds);
  if (!prod.products.length) return { ok: false, status: 400, message: `No phone to check${prod.skippedNotPhone ? ` (${prod.skippedNotPhone} ticked product(s) are not phones)` : ""} — tick phones in Price Scraper → Pincode check` };
  if (!pins.pincodes.length) return { ok: false, status: 400, message: "No pincode to check — tick addresses in Price Scraper → Pincode check" };
  try {
    const doc = await PincodeCheckRun.create({
      userId: input.userId,
      trigger: input.trigger,
      by: String(input.by || "").trim().slice(0, 120),
      systemId: input.systemId || config.systemId,
      host: input.host || config.hostId,
      status: "queued",
      createdAt: now,
      deadlineAt: deadlineFor(input.trigger, s, now, input.schedule?.slotAt ?? null),
      plan: { products: prod.products, pincodes: pins.pincodes, accounts: 0, probes: 0, skippedNotPhone: prod.skippedNotPhone, notes: [...prod.notes, ...pins.notes].slice(0, 50) },
      counts: { ...EMPTY_COUNTS },
      openKey: String(input.userId),
      options: { accountsPerDomain: s.accountsPerDomain, minAccountsPerPincode: s.minAccountsPerPincode, parallel: s.parallel, maxProductsPerAccount: s.maxProductsPerAccount, accountsPerPincode: k, mode: s.mode },
      assignments: [],
      schedule: input.schedule || null,
      heartbeatAt: now,
    });
    if (prod.skippedNotPhone) console.log(`[pincode-check] run ${doc._id}: ${prod.skippedNotPhone} product(s) not a phone — skipped`);
    return { ok: true, run: doc.toObject() as IPincodeCheckRun };
  } catch (err) {
    if ((err as { code?: number })?.code === 11000) {
      const again = await openRunOf(input.userId);
      return { ok: false, status: 409, message: `A pincode check run is already ${again?.status || "open"}`, runId: again ? String(again._id) : "" };
    }
    throw err;
  }
}

/** Close an open run: its status, why, and every probe not done counted as not checked. False = it was not open. */
export async function closeRun(runId: Types.ObjectId | string, status: Extract<PincodeRunStatus, "finished" | "stopped" | "failed">, reason: string, now = new Date(), extra: { error?: string } = {}): Promise<boolean> {
  const run = await PincodeCheckRun.findOne({ _id: runId, status: { $in: OPEN_RUN_STATUSES } }).select("counts").lean();
  if (!run) return false;
  const c = { ...EMPTY_COUNTS, ...(run.counts || {}) };
  const notChecked = Math.max(c.notChecked, c.planned - c.done);
  const res = await PincodeCheckRun.updateOne(
    { _id: runId, status: { $in: OPEN_RUN_STATUSES } },
    { $set: { status, finishedAt: now, stopReason: reason, waitingFor: "", "counts.notChecked": notChecked, ...(extra.error ? { error: extra.error } : {}) }, $unset: { openKey: "" } }
  );
  if (res.modifiedCount) console.log(`[pincode-check] run ${runId} ${status}${reason ? ` — ${reason}` : ""}`);
  return res.modifiedCount === 1;
}

/** Stop a run: probes in flight finish, nothing new starts. A queued run closes at once. Answers the run (null = not this workspace's). */
export async function requestStop(userId: Types.ObjectId, runId: string, by: string, now = new Date()): Promise<IPincodeCheckRun | null> {
  if (!Types.ObjectId.isValid(runId)) return null;
  const run = await PincodeCheckRun.findOne({ _id: runId, userId }).lean();
  if (!run) return null;
  if (OPEN_RUN_STATUSES.includes(run.status)) {
    await PincodeCheckRun.updateOne({ _id: runId, status: { $in: OPEN_RUN_STATUSES }, stopRequestedAt: null }, { $set: { stopRequestedAt: now, stopRequestedBy: String(by || "").trim().slice(0, 120) } });
    if (run.status === "queued") await closeRun(runId, "stopped", `stopped by ${by || "someone"} before it started`, now);
  }
  return PincodeCheckRun.findById(runId).lean();
}

/** What the routes answer: the contract's fields (no assignments, no claim token). */
export function runView(run: IPincodeCheckRun | null) {
  if (!run) return null;
  const { assignments, openKey, schedule, ...rest } = run as IPincodeCheckRun & { __v?: number };
  void openKey;
  delete (rest as { __v?: number }).__v;
  const accounts = Array.isArray(assignments) ? assignments : [];
  return {
    ...rest,
    schedule: schedule ? { name: schedule.name, slotAt: schedule.slotAt } : null,
    progress: { accountsDone: accounts.filter((a) => a.state === "done").length, accountsRunning: accounts.filter((a) => a.state === "running").length, accounts: accounts.length },
  };
}

/**
 * Is an order batch running on THIS machine? A checkout job of this machine
 * (tradeflowjobs.systemId) that is running and was touched in the last 30
 * min, or queued and touched in the last 6 h. (Batch rows alone are not
 * trusted: old ones are left "running" for days.)
 */
export async function orderBatchRunningHere(systemId: string = config.systemId, now = new Date()): Promise<boolean> {
  const d = mongoose.connection.db;
  if (!d) return false;
  const row = await d.collection("tradeflowjobs").findOne(
    { systemId, $or: [{ status: "running", updatedAt: { $gte: new Date(now.getTime() - 30 * 60_000) } }, { status: "queued", updatedAt: { $gte: new Date(now.getTime() - 6 * 3600_000) } }] },
    { projection: { _id: 1 } }
  );
  return Boolean(row);
}
