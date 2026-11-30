import { test } from "node:test";
import assert from "node:assert/strict";
import { extractInitialState, feeFromSentence, parsePayPage } from "../src/services/payPageParser.js";
import { PAY_PAGE_WITHOUT_STATE, payPageHtml, payPageState } from "./fixtures/payPage.synthetic.js";

test("the state is cut out of the page at its matching brace, not at the line end", () => {
  const state = extractInitialState(payPageHtml());
  assert.deepEqual(state, JSON.parse(JSON.stringify(payPageState())));
  assert.equal(extractInitialState(PAY_PAGE_WITHOUT_STATE), null);
  assert.equal(extractInitialState('<script>window.__INITIAL_STATE__ = {"a": "unterminated</script>'), null);
});

test("COD offered: available, its ₹ fee from the sentence, the price summary in rupees", () => {
  const r = parsePayPage(payPageHtml());
  assert.equal(r.ok, true);
  assert.equal(r.payable, 12_345);
  assert.equal(r.sellingPrice, 19_999);
  assert.deepEqual(r.fees, [{ label: "Invented Assurance Fee", amount: 49 }]);
  assert.equal(r.discount, 7_703);
  assert.equal(r.codOffered, true);
  assert.equal(r.codAvailable, true);
  assert.equal(r.codReason, "");
  assert.equal(r.codFee, 49);
  assert.match(r.codFeeText, /nominal fee of ₹49/);
  assert.equal(r.payableWithCod, 12_394);
});

test("COD shown but applicable:false → not available, with the page's reason, no fee", () => {
  const r = parsePayPage(payPageHtml({ cod: "not_applicable" }));
  assert.equal(r.ok, true);
  assert.equal(r.codOffered, true);
  assert.equal(r.codAvailable, false);
  assert.equal(r.codReason, "Cash on Delivery is not available for this order");
  assert.equal(r.codFee, null);
  assert.equal(r.payable, 12_345);
});

test("COD absent from the options → not available, 'not offered'", () => {
  const r = parsePayPage(payPageHtml({ cod: "absent" }));
  assert.equal(r.ok, true);
  assert.equal(r.codOffered, false);
  assert.equal(r.codAvailable, false);
  assert.match(r.codReason, /not offered/);
  assert.equal(r.codFee, null);
});

test("no fee sentence: the fee comes from feesInfo; with neither, from the COD price diff; never invented", () => {
  const fromInfo = parsePayPage(payPageHtml({ noFeeSentence: true, codFeePaise: 2_900 }));
  assert.equal(fromInfo.codAvailable, true);
  assert.equal(fromInfo.codFee, 29);
  assert.equal(fromInfo.codFeeText, "");
  const fromDiff = parsePayPage(payPageHtml({ noFeeSentence: true, noFeeInfo: true, codFeePaise: 1_500 }));
  assert.equal(fromDiff.codFee, 15);
  // Nothing anywhere: null, not 0.
  const state = payPageState({ noFeeSentence: true, noFeeInfo: true });
  const items = (state.paymentOptions as { items: Array<{ data?: { instrumentType?: string; content?: { options?: Array<Record<string, unknown>> } } }> }).items;
  const cod = items.find((i) => i.data?.instrumentType === "COD")!;
  delete (cod.data!.content!.options![0] as { instrumentDetails?: unknown }).instrumentDetails;
  const html = `<script>window.__INITIAL_STATE__ = ${JSON.stringify(state)};</script>`;
  const none = parsePayPage(html);
  assert.equal(none.codAvailable, true);
  assert.equal(none.codFee, null);
  assert.equal(none.payableWithCod, null);
});

test("the summary under pageData.priceSummaryDetails (the contract's name) is read too", () => {
  const r = parsePayPage(payPageHtml({ summaryUnderDetails: true, totalPaise: 99_900 }));
  assert.equal(r.ok, true);
  assert.equal(r.payable, 999);
});

test("a page without state, or an error page, is not ok and says why", () => {
  const a = parsePayPage(PAY_PAGE_WITHOUT_STATE);
  assert.equal(a.ok, false);
  assert.match(a.reason, /no readable state/);
  assert.equal(a.codAvailable, null);
  const errState = payPageState();
  (errState.pageData as Record<string, unknown>).responseStatus = "FAILURE";
  (errState.pageData as Record<string, unknown>).error = { message: "Session timed out" };
  const b = parsePayPage(`<script>window.__INITIAL_STATE__ = ${JSON.stringify(errState)};</script>`);
  assert.equal(b.ok, false);
  assert.match(b.reason, /FAILURE: Session timed out/);
});

test("fee sentences", () => {
  assert.equal(feeFromSentence("Due to handling costs, a nominal fee of ₹99 will be charged"), 99);
  assert.equal(feeFromSentence("a nominal fee of ₹ 1,299.50 will be charged"), 1299.5);
  assert.equal(feeFromSentence("A ₹10 fee is charged to cover handling costs"), 10);
  assert.equal(feeFromSentence("Pay on delivery"), null);
});
