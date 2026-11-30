import { Types } from "mongoose";
import { config } from "../config.js";
import type { IScheduleClock } from "../models/ScheduleLease.js";
import { createRun, clockFromSettings, deadlineFor, openRunOf, readSettings, requestStop } from "./pincodeCheckRuns.js";
import { nextSlot, scheduleDefaults, type ExternalSchedule, type ScheduleDeps, type ScheduleRunner } from "./scheduleClock.js";
import { ensureScheduleIndexes } from "./scheduleSettings.js";

/**
 * The `pincode_check` schedule on the shared clock (scheduleClock.ts): one
 * Mac runs each time (the Mongo lease), like the fetch and the sweeps. What
 * differs: its switch and its times are the dashboard's pincode_check_settings
 * (`enabled`; `mode` nightly at `nightlyAt` IST, or every hour at :00), read at
 * every look (`external`), and its clock is created here, not by the seed.
 *
 * A time that is taken creates a queued run (pincodeCheckRuns.ts createRun) —
 * never while another run is open (skipped). The worker's coordinator starts
 * it, and holds it queued while an order batch runs on this machine: it
 * starts when the batch ends, still before its stop time. The lease follows
 * the run (runRef kind "pincode_check") until it closes.
 *
 * May this machine run it? PINCODE_CHECK_SCHEDULE=0 in the .env says no;
 * missing or anything else, yes. The worker must have the `pincode` role.
 */

/** The clock as first written: the settings' times (01:00 nightly by default), this machine preferred. */
export function pincodeClock(settings: Parameters<typeof clockFromSettings>[0], systemId: string = config.systemId): IScheduleClock {
  return { ...clockFromSettings(settings), tz: "Asia/Kolkata", preferSystemId: systemId, standbyGraceSec: 120, preferChangedBy: "", preferChangedAt: null };
}

/** Create the pincode_check clock of a workspace if it has none (never touches one that exists). Answers whether it wrote one. */
export async function seedPincodeCheckClock(userId: string, deps: ScheduleDeps = scheduleDefaults): Promise<boolean> {
  if (!Types.ObjectId.isValid(userId)) return false;
  const id = new Types.ObjectId(userId);
  await ensureScheduleIndexes(deps);
  const clock = pincodeClock(await readSettings(id));
  try {
    const res = await deps.Leases.updateOne(
      { userId: id, name: "pincode_check" },
      { $setOnInsert: { userId: id, name: "pincode_check", clock, nextAt: nextSlot(clock, deps.now()), lastSlotAt: null, armedAt: null, holder: null, attempt: 0, manual: false, ticks: [] } },
      { upsert: true }
    );
    return Boolean(res.upsertedCount);
  } catch (err) {
    if ((err as { code?: number })?.code === 11000) return false;
    throw err;
  }
}

/** The clock's `external` reader: the switch and the times from pincode_check_settings. No document = switched off. */
export function pincodeExternal(userId: string): () => Promise<ExternalSchedule | null> {
  const id = new Types.ObjectId(userId);
  return async () => {
    const s = await readSettings(id);
    return { on: s.enabled, clock: clockFromSettings(s) };
  };
}

/** Less than this before the stop time, a time is skipped (nothing useful could run). */
const MIN_WINDOW_MS = 5 * 60_000;

export function pincodeCheckRunner(userId: string, opts: { now?: () => Date } = {}): ScheduleRunner {
  const id = new Types.ObjectId(userId);
  const now = opts.now || (() => new Date());
  return {
    async run(claim) {
      const s = await readSettings(id);
      if (!s.enabled) return { skipped: true, reason: "switched off" };
      const open = await openRunOf(id);
      if (open) return { skipped: true, reason: `a pincode check run is still ${open.status} (${open._id})` };
      const at = now();
      const deadline = deadlineFor("schedule", s, at, claim.slotAt);
      if (deadline.getTime() - at.getTime() < MIN_WINDOW_MS) return { skipped: true, reason: "too close to the stop time" };
      const r = await createRun({ userId: id, trigger: "schedule", by: "schedule", schedule: { name: claim.name, token: claim.token, slotAt: claim.slotAt }, settings: s, now: at });
      if (!r.ok) return r.status === 409 ? { skipped: true, reason: r.message } : { done: true, reason: r.message };
      return { runRef: { kind: "pincode_check", id: String(r.run._id) }, reason: `${r.run.plan.products.length} phone(s) × ${r.run.plan.pincodes.length} pincode(s)${r.run.plan.skippedNotPhone ? ` · ${r.run.plan.skippedNotPhone} not a phone, skipped` : ""}` };
    },
    async supersede(info) {
      // Another machine took this schedule over: what this one still has of that run stops.
      if (info.runRef?.kind !== "pincode_check") return;
      await requestStop(id, info.runRef.id, `superseded — ${info.by.host || info.by.systemId} took over`);
    },
  };
}
