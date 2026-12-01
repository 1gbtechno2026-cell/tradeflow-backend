import { test } from "node:test";
import assert from "node:assert/strict";
import { probeOutcomeOf, runHttpProbe, type ProbeInput } from "../src/services/httpProbe.js";
import { FAKE_COOKIES, FAKE_LID, FAKE_PRODUCT, fakeState, installFakeFlipkart, type FakeState } from "./helpers/fakeFlipkart.js";
import { payPageHtml } from "./fixtures/payPage.synthetic.js";
import type { AddressDetails } from "../src/types.js";

const ADDRESS: AddressDetails = { name: "Invented Name", mobile: "9000000004", pincode: "560001", locality: "Invented Layout", addressLine1: "42 Invented Road", city: "Bengaluru", state: "Karnataka", addressType: "Home", gstNumber: "", companyName: "", checkoutPincode: "", label: "", gstLabel: "" };

async function probe(state: FakeState, over: Partial<ProbeInput> = {}) {
  const fake = installFakeFlipkart(state);
  try {
    const out = await runHttpProbe({ cookies: FAKE_COOKIES, proxy: null, productUrl: FAKE_PRODUCT, pincode: "560001", address: { ...ADDRESS }, log: () => undefined, ...over });
    return { out, fake };
  } finally {
    fake.restore();
  }
}

const payCalls = (calls: Array<{ url: string }>) => calls.filter((c) => /payments\.flipkart\.com|fkpay|\/payments\/pay/.test(c.url));

test("ok: COD and the price read off the payment page; the item is taken out and checked gone; no pay call", async () => {
  const { out, fake } = await probe(fakeState({ payPageHtml: payPageHtml() }));
  assert.equal(out.outcome, "ok", out.reason);
  assert.equal(out.payable, 12_345);
  assert.equal(out.codAvailable, true);
  assert.equal(out.codFee, 49);
  assert.deepEqual(out.fees, [{ label: "Invented Assurance Fee", amount: 49 }]);
  assert.equal(out.discount, 7_703);
  assert.equal(out.sellingPrice, 19_999);
  assert.equal(out.deliveryDays, 3);
  assert.equal(out.seller, "Invented Retail Pvt Ltd");
  assert.equal(out.title, "Invented Phone 5G (Black, 128 GB)");
  assert.equal(out.addressWorked, true);
  assert.equal(out.cartCleaned, true);
  assert.equal(fake.state.cart.has(FAKE_LID), false);
  assert.deepEqual(payCalls(fake.calls), []);
  assert.ok(fake.calls.some((c) => c.method === "GET" && c.url.startsWith("https://pay.flipkart.com/payments?token=")), "the payment page is read");
  assert.equal(fake.disposed, fake.contexts, "every session closed");
});

test("COD not applicable / absent", async () => {
  const na = (await probe(fakeState({ payPageHtml: payPageHtml({ cod: "not_applicable" }) }))).out;
  assert.equal(na.outcome, "ok");
  assert.equal(na.codAvailable, false);
  assert.match(na.codReason, /not available/);
  const absent = (await probe(fakeState({ payPageHtml: payPageHtml({ cod: "absent" }) }))).out;
  assert.equal(absent.codAvailable, false);
  assert.equal(absent.codFee, null);
});

test("not deliverable: outcome, the address counts as working, the item still comes out of the cart", async () => {
  const { out, fake } = await probe(fakeState({ serviceable: false }));
  assert.equal(out.outcome, "not_deliverable");
  assert.equal(out.reason, "Not deliverable to 560001");
  assert.equal(out.addressWorked, true);
  assert.equal(out.cartCleaned, true);
  assert.equal(fake.state.cart.size, 0);
});

test("address refused (PINCODE_MAPPING_ERROR): address_refused; the cleanup uses the pincode that last worked", async () => {
  const { out, fake } = await probe(fakeState({ addressRefusal: "PINCODE_MAPPING_ERROR" }), { cleanupPincode: "800001" });
  assert.equal(out.outcome, "address_refused");
  assert.match(out.reason, /refused the address for 560001.*PINCODE_MAPPING_ERROR/);
  assert.equal(out.addressWorked, false);
  assert.equal(out.cartCleaned, true);
  const cleanup = fake.calls.filter((c) => String((c.body as { pageUri?: string } | null)?.pageUri || "").startsWith("/viewcart")).slice(-2);
  assert.equal(cleanup.length, 2);
  for (const c of cleanup) assert.equal((c.body as { locationContext: { pincode: number } }).locationContext.pincode, 800001);
  assert.equal(fake.state.cart.size, 0);
});

test("out of stock at add: out_of_stock, nothing in the cart to clean", async () => {
  const { out } = await probe(fakeState({ addError: { errorCode: "OUT_OF_STOCK", errorMessage: "This item is currently out of stock" } }));
  assert.equal(out.outcome, "out_of_stock");
  assert.equal(out.cartCleaned, null);
});

test("dead session: rome 401 and the login wall are session_dead; no cookies too", async () => {
  assert.equal((await probe(fakeState({ romeStatus: 401 }))).out.outcome, "session_dead");
  assert.equal((await probe(fakeState({ loginWall: true }))).out.outcome, "session_dead");
  assert.equal((await probe(fakeState(), { cookies: [] })).out.outcome, "session_dead");
});

test("a payment page without state is an error (with the checkout's numbers kept), never a guess", async () => {
  const { out } = await probe(fakeState({ payPageHtml: "<html>nothing</html>" }));
  assert.equal(out.outcome, "error");
  assert.match(out.reason, /no readable state/);
  assert.equal(out.checkoutTotal, 12_345);
  assert.equal(out.cartCleaned, true);
  const bad = (await probe(fakeState({ payPageStatus: 500 }))).out;
  assert.equal(bad.outcome, "error");
  assert.match(bad.reason, /answered 500/);
});

test("the item that would not come out is reported (cartCleaned false)", async () => {
  const { out } = await probe(fakeState({ payPageHtml: payPageHtml(), stickyCart: true }));
  assert.equal(out.outcome, "ok");
  assert.equal(out.cartCleaned, false);
});

test("outcome mapping", () => {
  const m = (reason: string, code?: string) => probeOutcomeOf({ code, reason }, "560001").outcome;
  assert.equal(m("cart page asks for login — session challenge"), "session_dead");
  assert.equal(m("checkout init landed on login — session challenge"), "session_dead");
  assert.equal(m("viewcart: rome answered 401 — challenge or session issue"), "session_dead");
  assert.equal(m("Saved Flipkart session has no usable cookies", "SESSION_EXPIRED"), "session_dead");
  assert.equal(m("viewcart: rome answered 429 — challenge or session issue"), "error", "rate limiting is not a dead session");
  assert.equal(m("Pincode 560001 is not serviceable for this cart", "ITEM_NOT_DELIVERABLE"), "not_deliverable");
  assert.equal(m('address edit: rome answered 400: {"ERROR_CODE":"PINCODE_MAPPING_ERROR"}'), "address_refused");
  assert.equal(m("address error on checkout: invalid"), "address_refused");
  assert.equal(m("OUT_OF_STOCK: This item is currently out of stock", "ADD_TO_CART_FAILED"), "out_of_stock");
  assert.equal(m("checkout init refused: Sold Out"), "out_of_stock");
  assert.equal(m("no payment token"), "error");
  // Flipkart's own words, never rome's JSON keys (first run 2026-12-01 said only "STATUS_CODE").
  const r = (reason: string) => probeOutcomeOf({ reason }, "500081").reason;
  assert.equal(r('address edit: rome answered 400: {"STATUS_CODE":400,"ERROR_CODE":"INVALID_INPUT","ERROR_MESSAGE":"Please enter a valid name"}'), "Flipkart refused the address for 500081: INVALID_INPUT — Please enter a valid name");
  assert.equal(r('address edit: rome answered 400: {"STATUS_CODE":400,"ERROR_MESSAGE":"Address line is too sh'), "Flipkart refused the address for 500081: Address line is too sh", "a body cut short still gives the message");
  assert.equal(r('address add: rome answered 400: {"ERROR_CODE":"PINCODE_MAPPING_ERROR"}'), "Flipkart refused the address for 500081 (pincode/city): PINCODE_MAPPING_ERROR");
  assert.equal(r('address edit: rome answered 400: {"STATUS_CODE":400,"REQUEST_ID":"x"}'), 'Flipkart refused the address for 500081: rome answered 400: {"STATUS_CODE":400,"REQUEST_ID":"x"}', "no code, no message → the answer itself");
  assert.doesNotMatch(r('address edit: rome answered 400: {"STATUS_CODE":400,"ERROR_MESSAGE":"9876543210 is not valid for a@b.com"}'), /9876543210|a@b\.com/, "masked");
  assert.doesNotMatch(r('address edit: rome answered 400: {"STATUS_CODE":400}'), /: STATUS_CODE$/);
  const e = probeOutcomeOf({ reason: "something about a@b.com and 9876543210" });
  assert.equal(e.outcome, "error");
  assert.doesNotMatch(e.reason, /a@b\.com|9876543210/, "no e-mail or phone in a public reason");
});
