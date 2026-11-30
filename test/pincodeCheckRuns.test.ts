import { test } from "node:test";
import assert from "node:assert/strict";
import { clockFromSettings, deadlineFor, MANUAL_RUN_MINUTES, normalizeSettings } from "../src/services/pincodeCheckRuns.js";
import { assertProbeJob } from "../src/services/pincodeCheckExecutor.js";
import { nextSlot } from "../src/services/scheduleClock.js";

/** "2026-12-01 01:00" India time as a Date. */
const ist = (s: string) => new Date(`${s.replace(" ", "T")}:00+05:30`);

test("settings: the contract's defaults and ranges", () => {
  const d = normalizeSettings(null);
  assert.deepEqual([d.enabled, d.mode, d.nightlyAt, d.stopAt, d.hourlyMaxMinutes, d.accountsPerDomain, d.minAccountsPerPincode, d.parallel, d.maxProductsPerAccount, d.telegramEnabled], [false, "nightly", "01:00", "04:00", 50, 15, 3, 12, 50, true]);
  const c = normalizeSettings({ enabled: true, mode: "hourly", nightlyAt: "1:30", stopAt: "bad", hourlyMaxMinutes: 99, accountsPerDomain: 0, minAccountsPerPincode: 50, parallel: 30, maxProductsPerAccount: 0, productIds: ["nope", "aaaaaaaaaaaaaaaaaaaaaaaa"] as never, addressIds: [1, "2", "x"] as never });
  assert.deepEqual([c.mode, c.nightlyAt, c.stopAt, c.hourlyMaxMinutes, c.accountsPerDomain, c.minAccountsPerPincode, c.parallel, c.maxProductsPerAccount], ["hourly", "01:30", "04:00", 55, 1, 10, 24, 1]);
  assert.equal(c.productIds.length, 1);
  assert.deepEqual(c.addressIds, [1, 2]);
});

test("the schedule's clock follows the mode", () => {
  assert.deepEqual(clockFromSettings({ mode: "nightly", nightlyAt: "01:00" }), { kind: "daily", at: "01:00", everyMin: 0, phaseMin: 0, lateMin: 60 });
  assert.deepEqual(clockFromSettings({ mode: "hourly", nightlyAt: "01:00" }), { kind: "every", at: "", everyMin: 60, phaseMin: 0, lateMin: 15 });
  const nightly = { ...clockFromSettings({ mode: "nightly", nightlyAt: "01:00" }), tz: "Asia/Kolkata" };
  assert.equal(nextSlot(nightly, ist("2026-11-30 22:10")).toISOString(), ist("2026-12-01 01:00").toISOString());
  const hourly = { ...clockFromSettings({ mode: "hourly", nightlyAt: "01:00" }), tz: "Asia/Kolkata" };
  assert.equal(nextSlot(hourly, ist("2026-11-30 22:10")).toISOString(), ist("2026-11-30 23:00").toISOString());
});

test("deadlines: nightly at the next stopAt after the time, hourly after hourlyMaxMinutes, manual after 3 h", () => {
  const s = { mode: "nightly" as const, stopAt: "04:00", hourlyMaxMinutes: 50 };
  assert.equal(deadlineFor("schedule", s, ist("2026-12-01 01:01"), ist("2026-12-01 01:00")).toISOString(), ist("2026-12-01 04:00").toISOString());
  // A run started at 23:00 stops at 04:00 the next day.
  assert.equal(deadlineFor("schedule", { ...s }, ist("2026-11-30 23:00"), ist("2026-11-30 23:00")).toISOString(), ist("2026-12-01 04:00").toISOString());
  assert.equal(deadlineFor("schedule", { ...s, mode: "hourly" }, ist("2026-12-01 10:02"), ist("2026-12-01 10:00")).toISOString(), ist("2026-12-01 10:50").toISOString());
  const now = ist("2026-12-01 15:00");
  assert.equal(deadlineFor("manual", s, now).getTime() - now.getTime(), MANUAL_RUN_MINUTES * 60_000);
});

test("a price_probe job carries a run id and an account index, nothing else", () => {
  assert.deepEqual(assertProbeJob({ runId: "aaaaaaaaaaaaaaaaaaaaaaaa", idx: 3 }), { runId: "aaaaaaaaaaaaaaaaaaaaaaaa", idx: 3 });
  assert.throws(() => assertProbeJob({ runId: "aaaaaaaaaaaaaaaaaaaaaaaa", idx: 0, paymentMode: "cod" }), /carries only runId and idx/);
  assert.throws(() => assertProbeJob({ runId: "aaaaaaaaaaaaaaaaaaaaaaaa", idx: 0, productUrl: "x", address: {} }), /refused/);
  assert.throws(() => assertProbeJob({ runId: "nope", idx: 0 }), /not a pincode check job/);
  assert.throws(() => assertProbeJob({ runId: "aaaaaaaaaaaaaaaaaaaaaaaa", idx: -1 }), /not a pincode check job/);
});
