import type { APIRequestContext } from "playwright";
import { CheckoutFailure } from "./checkoutErrors.js";
import {
  CALL_TIMEOUT_MS,
  cleanListingFromCart,
  Fallback,
  findKey,
  newSession,
  PAY_PAGE,
  parseProductIds,
  prepareCheckout,
  R,
  resolveProductIds,
  Rome,
  type CheckoutProgress,
  type HttpProxy,
  type HttpStepTimings,
} from "./httpCheckoutSteps.js";
import { guardNoPay, PayCallRefused } from "./noPayGuard.js";
import { parsePayPage, type PayPageFee } from "./payPageParser.js";
import type { AddressDetails, LogLevel } from "../types.js";

/**
 * One probe of the pincode price check: one account × one product × one
 * pincode, a MOCK checkout that stops at the payment page. It NEVER pays.
 *
 *   1–5  the engine's shared steps (httpCheckoutSteps.ts prepareCheckout): the
 *        account's other cart lines removed, the address set to the pincode's
 *        (the saved one edited into it, as an order does), the product added
 *        (quantity 1), the checkout summary read (serviceable, total, SLA,
 *        title, seller), the payment token
 *   6    GET pay.flipkart.com/payments?token=… with the same session; its
 *        embedded state read (payPageParser.ts): COD offered and applicable,
 *        the COD fee, the price summary
 *   7    the product taken out of the cart again, and the cart read to check
 *
 * Why it cannot pay: this module imports the shared steps, never the order
 * engine (httpCheckout.ts), where the pay call, the pre-pay hook and the card
 * hand-off live; and its session is wrapped in guardNoPay, which refuses any
 * pay-API URL before it is sent. test/pincodeCannotPay.test.ts checks both.
 * There is no Chrome fallback: anything the steps cannot settle is an `error`
 * with its reason.
 */

export type ProbeOutcome = "ok" | "not_deliverable" | "address_refused" | "out_of_stock" | "session_dead" | "error";

export interface ProbeInput {
  cookies: unknown[];
  proxy?: HttpProxy | null;
  productUrl: string;
  /** pid + lid, when the caller resolved them once for the run (else read from the URL, or the product page). */
  ids?: { pid: string; lid: string } | null;
  pincode: string;
  /** The pincode's address with the delivery phone set (`mobile`). */
  address: AddressDetails;
  /** The pincode the account's checkout last worked on, for the cart clean-up when this probe's address was refused. */
  cleanupPincode?: string;
  log: (level: LogLevel, message: string, step?: string) => void;
}

export interface ProbeResult {
  outcome: ProbeOutcome;
  /** Public sentence (no e-mail, no phone); "" when ok. */
  reason: string;
  /** Payment page "Total Amount", ₹. */
  payable: number | null;
  sellingPrice: number | null;
  fees: PayPageFee[];
  discount: number | null;
  codAvailable: boolean | null;
  codFee: number | null;
  codReason: string;
  /** The checkout summary's total, ₹ (before the payment page). */
  checkoutTotal: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  seller: string;
  title: string;
  /** The checkout ended on this pincode's address: it is the account's working address now. */
  addressWorked: boolean;
  /** null = nothing was put in the cart; true = taken out and checked gone; false = still there. */
  cartCleaned: boolean | null;
  exitIp: string;
  ms: number;
  timings: HttpStepTimings;
}

const MASK = (s: string) => String(s || "").replace(/[\w.+-]+@[\w-]+\.[\w.-]+/g, "<e-mail>").replace(/(?<!\d)\d{10,12}(?!\d)/g, "<number>");

/**
 * The contract's outcome for what the steps said, with a public reason.
 *   session_dead     the cart page asked for login, a call landed on login, rome 401 / 403, no usable cookies
 *   not_deliverable  ITEM_NOT_DELIVERABLE (the checkout says the pincode is not serviceable)
 *   address_refused  Flipkart refused the address edit / add (e.g. PINCODE_MAPPING_ERROR: the pincode is not the city's)
 *   out_of_stock     the cart add or the checkout says out of stock / sold out
 *   error            anything else (a Fallback included — probes have no Chrome flow)
 */
/** Rome's own JSON keys: they look like codes but say nothing about why (the first run, 2026-12-01, reported "STATUS_CODE"). */
const ROME_KEYS = /^(STATUS_CODE|ERROR_CODE|ERROR_MESSAGE|ERROR_TYPE|REQUEST_ID|RESPONSE|RESPONSE_CODE|SESSION_ID)$/;

/**
 * Why Flipkart refused the address, in Flipkart's words: its error code (PINCODE_MAPPING_ERROR …) and its message
 * ("ERROR_MESSAGE" / "message"; the body may be cut short, so an unclosed string is read too). "(pincode/city)" only
 * when the code says the pincode is not the city's. Neither found → the masked answer itself, so a refusal is never
 * reported without its cause.
 */
export function addressRefusalReason(text: string, pincode = ""): string {
  const code = [...text.matchAll(/\b([A-Z][A-Z0-9]*_[A-Z0-9_]{3,})\b/g)].map((m) => m[1]).find((c) => !ROME_KEYS.test(c)) || "";
  const message = (text.match(/"(?:ERROR_MESSAGE|errorMessage|message)"\s*:\s*"((?:[^"\\]|\\.){2,160})/)?.[1] || "").replace(/\\(.)/g, "$1").trim();
  const status = text.match(/rome answered (\d{3})/)?.[1] || "";
  const head = `Flipkart refused the address${pincode ? ` for ${pincode}` : ""}${/PINCODE_MAPPING/.test(code) ? " (pincode/city)" : ""}`;
  const detail = [code, message].filter(Boolean).join(" — ") || MASK(text.replace(/^[^:]*:\s*/, "")).replace(/\s+/g, " ").trim().slice(0, 160) || (status ? `answered ${status}` : "");
  return MASK(`${head}${detail ? `: ${detail}` : ""}`).slice(0, 240);
}

export function probeOutcomeOf(failure: { code?: string; reason: string }, pincode = ""): { outcome: ProbeOutcome; reason: string } {
  const code = String(failure.code || "");
  const text = String(failure.reason || "");
  if (code === "SESSION_EXPIRED" || /asks for login|landed on login|login page|rome answered (401|403)\b|no usable cookies|SESSION_EXPIRED/i.test(text)) {
    return { outcome: "session_dead", reason: `Flipkart session not usable: ${MASK(text).slice(0, 160)}` };
  }
  if (code === "ITEM_NOT_DELIVERABLE" || /not serviceable|not deliverable|cannot be delivered|does not deliver/i.test(text)) {
    return { outcome: "not_deliverable", reason: pincode ? `Not deliverable to ${pincode}` : "Not deliverable to this pincode" };
  }
  if (/PINCODE_MAPPING_ERROR|^address (edit|add)\b|address error on checkout|INVALID_ADDRESS|address .*refused/i.test(text)) {
    return { outcome: "address_refused", reason: addressRefusalReason(text, pincode) };
  }
  if (/out of stock|out_of_stock|sold out|currently unavailable|no longer available/i.test(text)) {
    return { outcome: "out_of_stock", reason: "Out of stock" };
  }
  return { outcome: "error", reason: MASK(`${code && code !== "UNKNOWN" ? `${code}: ` : ""}${text}`).replace(/\s+/g, " ").trim().slice(0, 200) || "unknown error" };
}

export async function runHttpProbe(input: ProbeInput): Promise<ProbeResult> {
  const timings: HttpStepTimings = {};
  const t0 = Date.now();
  let mark = t0;
  const lap = (step: string) => {
    const now = Date.now();
    timings[step] = now - mark;
    mark = now;
  };
  const out: ProbeResult = { outcome: "error", reason: "", payable: null, sellingPrice: null, fees: [], discount: null, codAvailable: null, codFee: null, codReason: "", checkoutTotal: null, deliveryDays: null, deliveryText: "", seller: "", title: "", addressWorked: false, cartCleaned: null, exitIp: "", ms: 0, timings };
  const done = (over: Partial<ProbeResult>): ProbeResult => Object.assign(out, over, { ms: Date.now() - t0 });
  const log = input.log;

  const pincode = String(input.pincode || "").replace(/\D/g, "").slice(-6);
  if (pincode.length !== 6) return done({ reason: "no 6-digit pincode" });
  let ids = input.ids || parseProductIds(input.productUrl);
  if (!ids) ids = await resolveProductIds(input.productUrl, input.proxy).catch(() => null);
  if (!ids) return done({ reason: "the product link has no pid/lid and the product page did not reveal them" });

  let ctx: APIRequestContext | null = null;
  let rome: Rome | null = null;
  const progress: CheckoutProgress = { addedToCart: false };
  try {
    try {
      // The session can never reach the pay API: every request goes through the guard.
      ctx = guardNoPay(await newSession(input.cookies, input.proxy));
    } catch (err) {
      const f = err instanceof CheckoutFailure ? { code: err.code, reason: err.message } : { reason: err instanceof Error ? err.message : String(err) };
      return done(probeOutcomeOf(f, pincode));
    }
    rome = new Rome(ctx);
    lap("session");
    const ready = await prepareCheckout(ctx, rome, ids, pincode, { proxy: input.proxy, quantity: 1, quantityMode: "minimum", address: input.address, gstMandatory: false, log }, lap, progress);
    if (ready.kind === "failed") {
      const mapped = probeOutcomeOf({ code: ready.failure.code, reason: ready.failure.message }, pincode);
      // The checkout reached its summary on this pincode before it said "not serviceable".
      return done({ ...mapped, addressWorked: mapped.outcome === "not_deliverable" });
    }
    const summary = R(ready.summary);
    const seller = String(findKey(summary, "sellerName") || "").replace(/\s+/g, " ").trim().slice(0, 120);
    Object.assign(out, { checkoutTotal: ready.totalCost, deliveryDays: ready.deliveryDays, deliveryText: ready.deliveryText, seller, title: ready.productTitle, exitIp: ready.exitIp, addressWorked: true });

    // 6. the payment page, read only.
    const page = await ctx.get(`${PAY_PAGE}/payments?token=${ready.token}`, { headers: { accept: "text/html,application/xhtml+xml,*/*;q=0.8", referer: "https://www.flipkart.com/" }, timeout: CALL_TIMEOUT_MS });
    lap("pay_page");
    if (page.status() >= 400) return done({ outcome: "error", reason: `the payment page answered ${page.status()}` });
    const reading = parsePayPage(await page.text());
    if (!reading.ok) return done({ outcome: "error", reason: reading.reason, codAvailable: reading.codAvailable });
    log("info", `[probe] ${pincode}: ₹${reading.payable} · COD ${reading.codAvailable ? `yes${reading.codFee != null ? ` (fee ₹${reading.codFee})` : ""}` : reading.codAvailable === false ? `no — ${reading.codReason}` : "?"} · ${ready.deliveryDays ?? "?"} d`, "probe");
    return done({ outcome: "ok", reason: "", payable: reading.payable, sellingPrice: reading.sellingPrice, fees: reading.fees, discount: reading.discount, codAvailable: reading.codAvailable, codFee: reading.codFee, codReason: reading.codReason });
  } catch (err) {
    if (err instanceof PayCallRefused) return done({ outcome: "error", reason: err.message });
    if (err instanceof Fallback) return done(probeOutcomeOf({ reason: err.message }, pincode));
    if (err instanceof CheckoutFailure) return done(probeOutcomeOf({ code: err.code, reason: err.message }, pincode));
    const msg = err instanceof Error ? err.message.split("\n")[0] : String(err);
    return done(probeOutcomeOf({ reason: msg.slice(0, 200) }, pincode));
  } finally {
    // 7. the probe's own item out of the cart, whatever happened after it went in — then checked gone.
    if (rome && progress.addedToCart) {
      const cleanPin = out.addressWorked ? pincode : String(input.cleanupPincode || pincode).replace(/\D/g, "").slice(-6) || pincode;
      out.cartCleaned = await cleanListingFromCart(rome, ids.lid, cleanPin);
      lap("cart_cleanup");
      if (!out.cartCleaned) log("warn", `[probe] ${ids.lid} could NOT be taken out of the cart (or the cart could not be read to check)`, "cart");
      out.ms = Date.now() - t0;
    }
    await ctx?.dispose().catch(() => undefined);
  }
}
