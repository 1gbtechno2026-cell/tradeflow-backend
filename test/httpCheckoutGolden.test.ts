/**
 * The order engine (services/httpCheckout.ts runHttpCheckout) against a fake
 * Flipkart: every call it makes, in order, with its body, and what it answers.
 * The snapshot (test/fixtures/httpCheckout.golden.json) was recorded on the
 * engine BEFORE the pincode check split its pre-token steps into
 * httpCheckoutSteps.ts; this test proves the order paths still make exactly
 * the same calls and give exactly the same answers (timings aside).
 *
 *   npx tsx --test test/httpCheckoutGolden.test.ts
 *   UPDATE_GOLDEN=1 npx tsx --test test/httpCheckoutGolden.test.ts   (re-record — only on purpose)
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { runHttpCheckout, type HttpCheckoutInput } from "../src/services/httpCheckout.js";
import { FAKE_COOKIES, FAKE_LID, FAKE_PID, FAKE_PRODUCT, fakeState, installFakeFlipkart, type FakeState } from "./helpers/fakeFlipkart.js";
import type { AddressDetails } from "../src/types.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const GOLDEN = path.join(here, "fixtures", "httpCheckout.golden.json");

const ADDRESS: AddressDetails = { name: "Invented Name", mobile: "9000000002", pincode: "560001", locality: "Invented Layout", addressLine1: "42 Invented Road", city: "Bengaluru", state: "Karnataka", addressType: "Home", gstNumber: "", companyName: "", checkoutPincode: "", label: "", gstLabel: "" };

interface Scenario {
  name: string;
  state: () => FakeState;
  input: Partial<HttpCheckoutInput>;
}

const withCart = (lines: Array<[string, string, number]>, over: Partial<FakeState> = {}) => {
  const s = fakeState(over);
  for (const [lid, pid, q] of lines) s.cart.set(lid, { productId: pid, quantity: q });
  return s;
};

const SCENARIOS: Scenario[] = [
  { name: "dry run, address already right", state: () => fakeState({ contacts: [{ id: "CNTCT0001", name: "Invented Name", pincode: "560001", phone: "9000000003", addressLine1: "x", city: "Bengaluru", isDefault: true }] }), input: { dryRun: true } },
  { name: "dry run, address edited and selected, a foreign cart line removed", state: () => withCart([["LSTOTHERLISTING00001XYZ", "OTHERPID00000001", 1]]), input: { dryRun: true } },
  { name: "card hand-off", state: () => fakeState(), input: { dryRun: false, paymentMode: "card" } },
  { name: "COD placed", state: () => fakeState(), input: { dryRun: false, paymentMode: "cod", verifyWaitMs: 5000 } },
  { name: "not serviceable", state: () => fakeState({ serviceable: false }), input: { dryRun: false } },
  { name: "cart page asks for login", state: () => fakeState({ loginWall: true }), input: { dryRun: false } },
  { name: "out of stock at add", state: () => fakeState({ addError: { errorCode: "OUT_OF_STOCK", errorMessage: "This item is currently out of stock" } }), input: { dryRun: false } },
  { name: "address refused (pincode/city)", state: () => fakeState({ addressRefusal: "PINCODE_MAPPING_ERROR" }), input: { dryRun: false } },
  { name: "rome 401", state: () => fakeState({ romeStatus: 401 }), input: { dryRun: false } },
  { name: "upto mode capped", state: () => fakeState({ maxQty: 2 }), input: { dryRun: true, quantity: 5, quantityMode: "upto" } },
  { name: "cart amount limit", state: () => fakeState({ totalCost: 99_999 }), input: { dryRun: false, cartAmountLimit: 50_000 } },
  { name: "SLA exceeded", state: () => fakeState({ slaDays: 9 }), input: { dryRun: false, deliverySlaDays: 5 } },
];

async function play(s: Scenario) {
  const fake = installFakeFlipkart(s.state());
  const logs: string[] = [];
  let beforePay = 0;
  try {
    const out = await runHttpCheckout({
      cookies: FAKE_COOKIES,
      proxy: null,
      productUrl: FAKE_PRODUCT,
      quantity: 1,
      pincode: "560001",
      address: { ...ADDRESS },
      gstMandatory: false,
      dryRun: false,
      log: (level, message) => logs.push(`${level} ${message}`),
      onBeforePay: async () => {
        beforePay += 1;
      },
      ...s.input,
    });
    const { timings, ...rest } = out as typeof out & { timings: Record<string, number> };
    const answer = JSON.parse(JSON.stringify(rest, (k, v) => (k === "verifyMs" ? "<ms>" : v)));
    return { calls: fake.calls, answer, timingSteps: Object.keys(timings), beforePay, disposed: fake.disposed, contexts: fake.contexts, logs: logs.map((l) => l.replace(/\d+ ms/g, "<n> ms").replace(/after \d+ s/g, "after <n> s")) };
  } finally {
    fake.restore();
  }
}

test("the order engine makes the same calls and gives the same answers as before the split", async () => {
  const got: Record<string, unknown> = {};
  for (const s of SCENARIOS) got[s.name] = await play(s);
  if (process.env.UPDATE_GOLDEN === "1" || !fs.existsSync(GOLDEN)) {
    fs.mkdirSync(path.dirname(GOLDEN), { recursive: true });
    fs.writeFileSync(GOLDEN, JSON.stringify(got, null, 1) + "\n");
    console.log(`recorded ${GOLDEN}`);
    return;
  }
  const want = JSON.parse(fs.readFileSync(GOLDEN, "utf8")) as Record<string, unknown>;
  assert.deepEqual(Object.keys(got), Object.keys(want));
  for (const name of Object.keys(want)) assert.deepEqual(got[name], want[name], `scenario "${name}" changed`);
});

test("the fake is what the scenarios say (sanity)", async () => {
  const placed = (await play(SCENARIOS[3])) as { answer: { kind: string; orderId: string }; beforePay: number };
  assert.equal(placed.answer.kind, "placed");
  assert.equal(placed.beforePay, 1);
  const dry = (await play(SCENARIOS[1])) as { answer: { kind: string; cartCleaned: boolean }; beforePay: number; calls: Array<{ url: string }> };
  assert.equal(dry.answer.kind, "dry_run");
  assert.equal(dry.answer.cartCleaned, true);
  assert.equal(dry.beforePay, 0);
  assert.ok(!dry.calls.some((c) => /fkpay/.test(c.url)), "a dry run never calls the pay API");
  void FAKE_LID;
  void FAKE_PID;
});
