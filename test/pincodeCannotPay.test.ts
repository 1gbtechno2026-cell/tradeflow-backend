/**
 * The pincode check can never pay — checked two ways:
 *
 *   static   the import graph of the probe and of the pincode-check worker
 *            code (every local module they import, transitively) never
 *            reaches the order engine (httpCheckout.ts), the checkout runner,
 *            the payment phase or the payment watcher, and no module in it
 *            mentions the pay API, onBeforePay or the card hand-off. The one
 *            exception is the guard (noPayGuard.ts), whose job is to name the
 *            pay URL in order to refuse it.
 *   runtime  the probe's session refuses a pay-API URL before it is sent, and
 *            a whole probe against the fake Flipkart makes no call to the
 *            payments host.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { guardNoPay, isPayCall, PayCallRefused } from "../src/services/noPayGuard.js";
import { runHttpProbe } from "../src/services/httpProbe.js";
import { FAKE_COOKIES, FAKE_PRODUCT, fakeState, installFakeFlipkart } from "./helpers/fakeFlipkart.js";
import { payPageHtml } from "./fixtures/payPage.synthetic.js";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

/** The pincode check's own code: the probe, and everything the worker runs for a pincode check. */
export const PROBE_PATH_ENTRIES = [
  "src/services/httpProbe.ts",
  "src/services/pincodeCheckPlanner.ts",
  "src/services/pincodeCheckRuns.ts",
  "src/services/pincodeCheckExecutor.ts",
  "src/services/pincodeCheckSchedule.ts",
  "src/routes/pincodeCheck.ts",
];

const FORBIDDEN_MODULES = ["src/services/httpCheckout.ts", "src/services/checkoutRunner.ts", "src/services/paymentPhase.ts", "src/automation/PaymentApiWatcher.ts", "src/automation/FlipkartPayment.ts"];
const GUARD = "src/services/noPayGuard.ts";
/** Words that would mean the pay step is reachable from here. */
const FORBIDDEN_TEXT: Array<[RegExp, string]> = [
  [/payments\/pay|payments\\\/pay/, "the pay API path"],
  [/fkpay/i, "the fkpay API"],
  [/onBeforePay/, "onBeforePay"],
  [/card_handoff|runHttpCheckout/, "the card hand-off / order engine"],
];

/** Every local module reachable from the entries through import / export … from (type-only imports included: the strictest reading). */
function importGraph(entries: string[]): string[] {
  const seen = new Set<string>();
  const stack = entries.map((e) => path.join(ROOT, e));
  while (stack.length) {
    const file = stack.pop()!;
    if (seen.has(file)) continue;
    seen.add(file);
    const src = fs.readFileSync(file, "utf8");
    for (const m of src.matchAll(/(?:import|export)\s[^;]*?from\s+["'](\.{1,2}\/[^"']+)["']|import\(\s*["'](\.{1,2}\/[^"']+)["']\s*\)/g)) {
      const spec = m[1] || m[2];
      const resolved = path.resolve(path.dirname(file), spec).replace(/\.js$/, ".ts");
      if (fs.existsSync(resolved)) stack.push(resolved);
      else assert.fail(`${path.relative(ROOT, file)} imports ${spec}, which does not resolve to a .ts file — the scan must see every module`);
    }
  }
  return [...seen].map((f) => path.relative(ROOT, f)).sort();
}

test("static: the probe path's import graph never reaches the pay step", () => {
  for (const e of PROBE_PATH_ENTRIES) assert.ok(fs.existsSync(path.join(ROOT, e)), `${e} exists`);
  const graph = importGraph(PROBE_PATH_ENTRIES);
  assert.ok(graph.includes("src/services/httpCheckoutSteps.ts") && graph.includes(GUARD), "the scan sees the shared steps and the guard");
  for (const bad of FORBIDDEN_MODULES) assert.ok(!graph.includes(bad), `${bad} is reachable from the pincode check — it must not be`);
  for (const file of graph) {
    if (file === GUARD) continue;
    const src = fs.readFileSync(path.join(ROOT, file), "utf8");
    for (const [re, what] of FORBIDDEN_TEXT) assert.ok(!re.test(src), `${file} mentions ${what}`);
  }
});

test("static: the scan itself would catch the order engine (it is not vacuous)", () => {
  const src = fs.readFileSync(path.join(ROOT, "src/services/httpCheckout.ts"), "utf8");
  assert.ok(FORBIDDEN_TEXT.some(([re]) => re.test(src)), "httpCheckout.ts trips the text check");
  assert.ok(importGraph(["src/services/checkoutRunner.ts"]).includes("src/services/httpCheckout.ts"), "the graph walk follows imports");
});

test("runtime: the guarded session refuses a pay-API URL before sending it", async () => {
  const sent: string[] = [];
  const raw = { post: async (url: string) => (sent.push(url), { status: () => 200 }), get: async (url: string) => (sent.push(url), { status: () => 200 }), fetch: async (url: string) => (sent.push(url), { status: () => 200 }), dispose: async () => undefined };
  const ctx = guardNoPay(raw as never);
  for (const url of ["https://2.payments.flipkart.com/fkpay/api/v3/payments/pay?instrument=COD", "https://1.payments.flipkart.com/fkpay/api/v3/payments/pay", "https://pay.flipkart.com/payments/pay"]) {
    await assert.rejects(ctx.post(url), PayCallRefused);
    await assert.rejects(ctx.fetch(url, { method: "POST" }), PayCallRefused);
  }
  assert.deepEqual(sent, [], "nothing was sent");
  await ctx.get("https://pay.flipkart.com/payments?token=PNINVENTED");
  assert.deepEqual(sent, ["https://pay.flipkart.com/payments?token=PNINVENTED"], "the payment PAGE is allowed");
  assert.equal(isPayCall("https://2.rome.api.flipkart.com/api/1/action/view"), false);
});

test("runtime: a whole probe makes no call to the payments host", async () => {
  const fake = installFakeFlipkart(fakeState({ payPageHtml: payPageHtml() }));
  try {
    const out = await runHttpProbe({ cookies: FAKE_COOKIES, productUrl: FAKE_PRODUCT, pincode: "560001", address: { name: "Invented", mobile: "9000000005", pincode: "560001", locality: "", addressLine1: "1 Road", city: "Bengaluru", state: "Karnataka", addressType: "Home", gstNumber: "", companyName: "" }, log: () => undefined });
    assert.equal(out.outcome, "ok");
    assert.ok(fake.calls.length > 5);
    assert.deepEqual(fake.calls.filter((c) => /payments\.flipkart\.com|fkpay/.test(c.url)), []);
  } finally {
    fake.restore();
  }
});
