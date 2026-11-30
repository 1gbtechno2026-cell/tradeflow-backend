import type { APIRequestContext } from "playwright";
import { fullOrderId, shortOrderId } from "../automation/PaymentApiWatcher.js";
import { CheckoutFailure } from "./checkoutErrors.js";
import {
  CALL_TIMEOUT_MS,
  cleanListingFromCart,
  Fallback,
  findAll,
  findKey,
  newSession,
  PAY_PAGE,
  parseProductIds,
  prepareCheckout,
  R,
  resolveProductIds,
  Rome,
  type CheckoutProgress,
  type CheckoutStepsInput,
  type HttpStepTimings,
  type Json,
} from "./httpCheckoutSteps.js";

// The engine's public surface did not move: still importable from here.
export { httpEngineDeps, parseProductIds, resolveProductIds, type HttpProxy, type HttpStepTimings } from "./httpCheckoutSteps.js";

/**
 * The HTTP checkout engine — a Flipkart COD order placed with the calls the
 * Flipkart page itself makes, no Chrome.
 *
 * Every call below was taken from a recorded, successful COD order
 * (debug/test-runs/happy-2026-10-15T07-25-34-235Z/network/payments.json,
 * OD438890447913742100), in the same order and with the same bodies:
 *
 *   1  POST rome /api/4/page/fetch  /viewcart              what is in the cart now
 *   2  POST rome /api/5/cart                               add the listing (quantity per order)
 *   3  POST rome /api/1/action/view CHECKOUT_INIT          "Place Order" on the cart → viewcheckout
 *   4  POST rome /api/4/page/fetch  /viewcheckout          the summary: address, pincode serviceability, total, checkout id
 *   5  POST rome /api/1/action/view CHECKOUT_PAYMENT_TOKEN_GENERATE  → /payments?token=PN…
 *   6  GET  pay.flipkart.com/payments?token=…              the payment page (its cookies)
 *   7  POST 2.payments.flipkart.com/fkpay/api/v3/payments/pay?instrument=COD   the order
 *   8  POST rome /api/4/page/fetch  ORDER_CONFIRMATION_PAGE  details, best effort
 *
 * Verdicts it can give on its own (no Chrome needed): the listing cannot be
 * added, the pincode is not serviceable, the cart is over the limit, COD is
 * refused. Anything it cannot be sure about — a login or captcha challenge,
 * an unexpected answer, a cart with other items, an address that is not the
 * job's, GST required — is a FALLBACK: the caller runs the Chrome flow, which
 * handles all of those today. `dryRun` stops after the payment token: every
 * call before the order is exercised, nothing is bought, and the item is
 * taken out of the cart again.
 *
 * Steps 1–5 (cart, listing, checkout, address, token) live in
 * httpCheckoutSteps.ts, shared with the pincode check's probe. Everything
 * after the token — the dry run's cleanup, the card hand-off, the payment
 * page, the COD pay call, the confirmation — lives here and only here.
 */

/** The payments API host on the session's data centre (see DC Change in httpCheckoutSteps.ts). */
const payApiHost = (dc: string) => `https://${dc}.payments.flipkart.com`;

export interface HttpCheckoutInput extends CheckoutStepsInput {
  cookies: unknown[];
  productUrl: string;
  pincode: string;
  /** Stop after the payment token; nothing is bought; the cart is cleaned. */
  dryRun: boolean;
  /** How long to wait after Pay for My Orders to list the order (default VERIFY_WAIT_MS). */
  verifyWaitMs?: number;
  /** "cod" (default): the engine places the order itself with the COD pay call.
   *  "card": the engine runs the whole Flipkart side to the payment token and
   *  then hands the checkout back (a browser opens the pay page for the card +
   *  bank + confirm). The engine never touches a card itself. */
  paymentMode?: "cod" | "card";
  /** Called right before the order call — the line between "safe to re-run" and "an order may exist". */
  onBeforePay?: () => Promise<void>;
}

export interface HttpPlaced {
  kind: "placed";
  /** Units actually on the order — below the quantity asked only in "upto" mode. */
  quantityPlaced?: number;
  orderId: string;
  referenceId: string;
  /** Flipkart's My Orders lists the order (checked after the pay call). false = the pay call said
   *  SUCCESS and gave an id, but the account's My Orders does not show it: Flipkart dropped it. */
  confirmed: boolean;
  /** The status My Orders shows ("Approved", …) when confirmed; how long the check waited. */
  listedStatus: string;
  verifyMs: number;
  amount: string;
  paymentFee: string;
  checkoutTotal: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  exitIp: string;
  /** Product title read off the checkout's own product card (same field the Chrome scrape fills). */
  productName: string;
  details: { orderStatus?: string; sellerName?: string; price?: number; mrp?: number; slaDays?: number | null };
  timings: HttpStepTimings;
}
export interface HttpDryRun {
  kind: "dry_run";
  token: string;
  checkoutTotal: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  addressId: string;
  exitIp: string;
  productName: string;
  cartCleaned: boolean;
  timings: HttpStepTimings;
}
/**
 * Card mode only: the Flipkart side is done and the payment token is in hand.
 * The caller opens a browser at `payPageUrl` (the account's own session) and
 * runs the card + bank + confirmation there. Nothing has been paid yet; the
 * cart still holds the item, which is what the pay page needs.
 */
export interface HttpCardHandoff {
  kind: "card_handoff";
  token: string;
  /** pay.flipkart.com/payments?token=… — where the browser takes over. */
  payPageUrl: string;
  /** The data-centre prefix the session settled on (the pay page is DC-scoped). */
  dc: string;
  checkoutTotal: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  addressId: string;
  exitIp: string;
  productName: string;
  timings: HttpStepTimings;
}
export interface HttpFallback {
  kind: "fallback";
  reason: string;
  timings: HttpStepTimings;
}
export interface HttpFailed {
  kind: "failed";
  failure: CheckoutFailure;
  /** The order call was sent and no answer came back: an order MAY exist.
   *  Never re-run blindly — reconcile against the account's orders first. */
  payUnknown?: boolean;
  timings: HttpStepTimings;
}
export type HttpCheckoutOutcome = HttpPlaced | HttpDryRun | HttpCardHandoff | HttpFallback | HttpFailed;

/**
 * After the pay call: is the order really there? Flipkart's payment answer
 * says SUCCESS and hands out an order id even for orders its risk filter
 * then drops (2026-10-28: 72 of 204 "paid" orders never appeared in My
 * Orders). The account's My Orders list is the truth: poll it for up to
 * VERIFY_WAIT_MS; an order that is listed is confirmed, with its status.
 */
// 2026-10-30: of 733 paid orders none was listed within 90 s, so the default is
// a short confirmation only; the order sync keeps checking for hours after.
const VERIFY_WAIT_MS = Math.max(5_000, Number(process.env.HTTP_VERIFY_WAIT_MS) || 15_000);
const VERIFY_STEP_MS = 6_000;

async function verifyPlaced(rome: Rome, orderId: string, log: HttpCheckoutInput["log"], waitMs = VERIFY_WAIT_MS): Promise<{ confirmed: boolean; listedStatus: string; verifyMs: number }> {
  const short = shortOrderId(orderId);
  const full = orderId;
  const t0 = Date.now();
  let tries = 0;
  while (Date.now() - t0 < waitMs) {
    tries += 1;
    try {
      const page = await rome.get("/api/5/self-serve/orders/?page=1", "my orders");
      const orders = findAll(page, (o) => typeof o.orderId === "string" && (String(o.orderId) === short || String(o.orderId) === full || `OD${String(o.orderId)}` === short));
      if (orders.length) {
        const o = orders[0];
        const unitStatus = findAll(o, (x) => typeof x.status === "string" && String(x.status).length < 40)[0];
        const status = String(unitStatus?.status || o.status || o.orderStatus || "listed");
        return { confirmed: true, listedStatus: status, verifyMs: Date.now() - t0 };
      }
    } catch (err) {
      log("warn", `[http] my orders check: ${err instanceof Error ? err.message.split("\n")[0].slice(0, 120) : String(err)}`, "verify");
    }
    await new Promise((r) => setTimeout(r, VERIFY_STEP_MS));
  }
  log("warn", `[http] ${orderId} is NOT in My Orders after ${Math.round((Date.now() - t0) / 1000)} s (${tries} checks) — Flipkart dropped the order`, "verify");
  return { confirmed: false, listedStatus: "", verifyMs: Date.now() - t0 };
}

export async function runHttpCheckout(input: HttpCheckoutInput): Promise<HttpCheckoutOutcome> {
  const timings: HttpStepTimings = {};
  const t0 = Date.now();
  let mark = t0;
  const lap = (step: string) => {
    const now = Date.now();
    timings[step] = now - mark;
    mark = now;
  };
  const log = input.log;
  let ids = parseProductIds(input.productUrl);
  if (!ids) {
    // A short Flipkart URL (no ?pid=&lid=): the product page HTML carries both in its
    // embedded state (pageContext.productId / listingId) — one GET, same proxy.
    ids = await resolveProductIds(input.productUrl, input.proxy).catch(() => null);
    if (ids) log("info", `[http] resolved listing from the product page: pid ${ids.pid} lid ${ids.lid}`, "product");
  }
  if (!ids) return { kind: "fallback", reason: "product URL has no pid/lid and the product page did not reveal them — the page flow resolves the listing", timings };
  const pincode = String(input.pincode || "").replace(/\D/g, "").slice(-6);
  if (pincode.length !== 6) return { kind: "fallback", reason: "no 6-digit pincode on the job", timings };

  let ctx: APIRequestContext | null = null;
  const progress: CheckoutProgress = { addedToCart: false };
  try {
    ctx = await newSession(input.cookies, input.proxy);
    const rome = new Rome(ctx);
    lap("session");

    // 1–5: the shared steps (httpCheckoutSteps.ts) — the cart, the listing, the checkout, the address, the token.
    const ready = await prepareCheckout(ctx, rome, ids, pincode, input, lap, progress);
    if (ready.kind === "failed") return { kind: "failed", failure: ready.failure, timings };
    const { token, totalCost, deliveryDays, deliveryText, addressId, exitIp, productTitle } = ready;
    const placedQty = ready.placedQty;

    if (input.dryRun) {
      const cartCleaned = await cleanListingFromCart(rome, ids.lid, pincode);
      lap("cart_cleanup");
      log("info", `[http] DRY RUN — payment token obtained in ${Date.now() - t0} ms; nothing bought; cart ${cartCleaned ? "cleaned" : "NOT cleaned"}`, "dry_run");
      return { kind: "dry_run", token, checkoutTotal: totalCost, deliveryDays, deliveryText, addressId, exitIp, productName: productTitle, cartCleaned, timings };
    }

    // Card: the Flipkart side is done. Hand the checkout to the browser — the
    // item stays in the cart (the pay page needs it), nothing is paid here, and
    // the engine never sees the card. The caller opens payPageUrl in the
    // account's own session and runs the card + bank + confirmation.
    if (input.paymentMode === "card") {
      log("info", `[http] card hand-off — Flipkart side done in ${Date.now() - t0} ms on DC ${rome.dc}; browser takes the payment page`, "card_handoff");
      return {
        kind: "card_handoff",
        token,
        payPageUrl: `${PAY_PAGE}/payments?token=${token}`,
        dc: rome.dc,
        checkoutTotal: totalCost,
        deliveryDays,
        deliveryText,
        addressId,
        exitIp,
        productName: productTitle,
        timings,
      };
    }

    // 6. the payment page, for its cookies
    const payPage = await ctx.get(`${PAY_PAGE}/payments?token=${token}`, { headers: { accept: "text/html,application/xhtml+xml,*/*;q=0.8", referer: "https://www.flipkart.com/" }, timeout: CALL_TIMEOUT_MS });
    if (payPage.status() >= 400) throw new Fallback(`payment page answered ${payPage.status()}`);
    lap("pay_page");

    // 7. the order
    await input.onBeforePay?.();
    let pay: Awaited<ReturnType<APIRequestContext["post"]>>;
    try {
      pay = await ctx.post(`${payApiHost(rome.dc)}/fkpay/api/v3/payments/pay?instrument=COD`, {
      headers: { origin: PAY_PAGE, referer: `${PAY_PAGE}/payments?token=${token}` },
      data: {
        token,
        payment_instrument: "COD",
        remove_captcha_page: true,
        device_information: { colorDepth: 30, javaEnabled: false, javaScriptEnabled: true, language: "en-IN", screenHeight: 915, screenWidth: 412, timeDifference: -330 },
        device_capabilities: { read_sms: false, phonepe_sdk: false, juspay_sdk: false, nda_enabled: false, upi_enabled: false },
        is_diff_shown_to_user: false,
      },
    });
    } catch (err) {
      // Sent, not answered. Flipkart may have the order: this is not a fallback
      // (Chrome would buy it again) and not a retry — a person or the order
      // sync checks the account first.
      const msg = err instanceof Error ? err.message.split("\n")[0] : String(err);
      log("error", `[http] the COD order call got no answer (${msg.slice(0, 160)}) — an order may exist; NOT re-run`, "payment");
      return { kind: "failed", payUnknown: true, failure: new CheckoutFailure("PAYMENT_FAILED", `COD order call sent, no answer: ${msg.slice(0, 160)}. Check the account's orders before anything else.`), timings };
    }
    const payStatus = pay.status();
    const payText = await pay.text();
    let payJson: Json = {};
    try {
      payJson = JSON.parse(payText) as Json;
    } catch {
      /* not JSON */
    }
    lap("pay_cod");
    const responseStatus = String(payJson.response_status || "");
    const params = ((payJson.primary_action as Json | undefined)?.parameters ?? {}) as Record<string, string>;
    const orderId = fullOrderId(params.merchant_reference_id || params.merchant_transaction_id?.split("-")[0] || "");
    if (payStatus === 200 && responseStatus === "SUCCESS" && orderId) {
      const paise = Number(params.transaction_amount || 0);
      let fee = "";
      try {
        const fees = JSON.parse(params.payment_handling_fees_details || "{}") as { applied_charges?: Array<{ type: string; amount: number }> };
        fee = (fees.applied_charges || []).map((c) => `${c.type} ₹${(c.amount / 100).toFixed(0)}`).join("; ");
      } catch {
        /* none */
      }
      // 8. confirmation details, best effort
      const details: HttpPlaced["details"] = {};
      try {
        const conf = await rome.post("/api/4/page/fetch", { requestContext: { type: "ORDER_CONFIRMATION_PAGE", referenceId: shortOrderId(orderId), pageView: "", src: "or", cxTenant: "cs" }, pageType: "ORDER_CONFIRMATION_PAGE", pageUri: "/cx/order_confirmation", locationContext: { pincode: "" }, pageContext: { pageHashKey: null, slotContextMap: null, paginationContextMap: null, paginatedFetch: false, pageNumber: 1, fetchAllPages: false, networkSpeed: 0, trackingContext: null, fetchSeoData: false } }, "order confirmation");
        const unit = ((findKey(R(conf), "ocUnitDetails") as Json[] | undefined) || [])[0] || {};
        details.orderStatus = unit.orderStatus ? String(unit.orderStatus) : undefined;
        details.sellerName = unit.sellerName ? String(unit.sellerName) : undefined;
        details.price = typeof unit.price === "number" ? unit.price : undefined;
        details.mrp = typeof unit.mrp === "number" ? unit.mrp : undefined;
        const sla = (unit.sla as Array<{ maxSla?: number }> | undefined)?.[0];
        details.slaDays = sla?.maxSla ?? null;
      } catch {
        /* the order exists regardless */
      }
      lap("confirmation");
      const verify = await verifyPlaced(rome, orderId, log, input.verifyWaitMs && input.verifyWaitMs >= 5_000 ? input.verifyWaitMs : VERIFY_WAIT_MS);
      lap("verify");
      if (verify.confirmed) log("info", `[http] COD order placed — ${orderId} · ₹${(paise / 100).toFixed(0)}${fee ? ` · ${fee}` : ""} · My Orders: ${verify.listedStatus} after ${verify.verifyMs} ms · ${Date.now() - t0} ms end to end`, "paid");
      return { kind: "placed", quantityPlaced: placedQty, orderId, referenceId: shortOrderId(orderId), confirmed: verify.confirmed, listedStatus: verify.listedStatus, verifyMs: verify.verifyMs, amount: paise ? `₹${(paise / 100).toFixed(2)}` : "", paymentFee: fee, checkoutTotal: totalCost, deliveryDays, deliveryText, exitIp, productName: productTitle, details: { ...details, orderStatus: details.orderStatus || verify.listedStatus || undefined }, timings };
    }
    const message = String(findKey(payJson, "default_text") || findKey(payJson, "message") || payText.slice(0, 200));
    if (payStatus === 401 || payStatus === 403 || payStatus === 429) throw new Fallback(`pay answered ${payStatus} — challenge`);
    if (/cod|cash on delivery/i.test(message) && /not (available|eligible|allowed)|unavailable|disabled/i.test(message)) {
      return { kind: "failed", failure: new CheckoutFailure("COD_UNAVAILABLE", message), timings };
    }
    return { kind: "failed", failure: new CheckoutFailure("PAYMENT_FAILED", `COD order call answered ${payStatus} ${responseStatus || ""}: ${message}`.trim()), timings };
  } catch (err) {
    if (err instanceof Fallback) {
      log("warn", `[http] falling back to the page flow — ${err.message}`, "session");
      return { kind: "fallback", reason: err.message, timings };
    }
    if (err instanceof CheckoutFailure) return { kind: "failed", failure: err, timings };
    const msg = err instanceof Error ? err.message : String(err);
    log("warn", `[http] falling back to the page flow — ${msg.split("\n")[0].slice(0, 200)}`, "session");
    return { kind: "fallback", reason: msg.split("\n")[0].slice(0, 200), timings };
  } finally {
    void progress;
    await ctx?.dispose().catch(() => undefined);
  }
}
