/**
 * What the Flipkart payment page (pay.flipkart.com/payments?token=…, a plain
 * GET with the account's session) says about Cash on Delivery and the price —
 * read from its embedded `window.__INITIAL_STATE__`, no further call.
 *
 * Paths, as read on the real page during the 2026-11-30 research probe:
 *
 *   COD offered       pageData.viewTracking.paymentOptionsRegular.paymentOptions[]
 *                     has { paymentOption: "COD" }
 *   COD applicable    paymentOptions.items[] { type: "PAYMENT_OPTION",
 *                     data.instrumentType: "COD", data.applicable,
 *                     data.content.options[0].applicable } (also
 *                     pageData.viewTracking.isCODApplicable)
 *   COD fee           that option's message: "Due to handling costs, a nominal
 *                     fee of ₹99 will be charged…", else its clickTracking
 *                     feesInfo[{ feesType: "COD_FEE", feesValue: 9900 }] (paise),
 *                     else its pageDiff PAYMENT_HANDLING_FEE line
 *   price             pageData.basePriceSummary (instrument-neutral; also
 *                     finalPriceSummary, and priceSummaryDetails when it holds
 *                     the summary): finalPrice "Total Amount", breakup[]
 *                     "Selling price (Incl. of all taxes)", "Fees" with its
 *                     children (groupInfo.parentGroupName "FEES"), "Discounts".
 *                     Every value is a string in paise.
 *
 * Pure: no I/O. The probe (httpProbe.ts) calls it on the page it fetched.
 */

type Json = Record<string, unknown>;

export interface PayPageFee {
  label: string;
  /** ₹ */
  amount: number;
}

export interface PayPageReading {
  /** The state was found and holds a price summary. */
  ok: boolean;
  /** Why not, when !ok. */
  reason: string;
  /** "Total Amount" in ₹ — what is paid online, without the COD fee. */
  payable: number | null;
  /** The page's "Selling price (Incl. of all taxes)" line, ₹. */
  sellingPrice: number | null;
  fees: PayPageFee[];
  /** The "Discounts" total, ₹ (a positive number). */
  discount: number | null;
  /** COD is among the page's payment options. */
  codOffered: boolean;
  /** true = COD can be chosen; false = offered or not, it cannot; null = the page did not say. */
  codAvailable: boolean | null;
  /** Why COD cannot be chosen ("" when it can). */
  codReason: string;
  /** The COD fee in ₹; null when there is none to read (or COD is not available). */
  codFee: number | null;
  /** The sentence the fee was read from ("" when it came from elsewhere). */
  codFeeText: string;
  /** The total with COD chosen, ₹ (the COD option's own price summary), when the page has it. */
  payableWithCod: number | null;
}

const MARKER = "window.__INITIAL_STATE__";

/**
 * The JSON object assigned to window.__INITIAL_STATE__, or null. Scans for the
 * matching brace (strings and escapes respected) instead of trusting the line
 * end: the script carries more statements after it.
 */
export function extractInitialState(html: string): Json | null {
  const at = html.indexOf(MARKER);
  if (at < 0) return null;
  const start = html.indexOf("{", html.indexOf("=", at + MARKER.length));
  if (start < 0) return null;
  let depth = 0;
  let inString = false;
  let escaped = false;
  for (let i = start; i < html.length; i++) {
    const ch = html[i];
    if (inString) {
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') inString = false;
      continue;
    }
    if (ch === '"') inString = true;
    else if (ch === "{") depth += 1;
    else if (ch === "}") {
      depth -= 1;
      if (depth === 0) {
        try {
          const parsed = JSON.parse(html.slice(start, i + 1)) as unknown;
          return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? (parsed as Json) : null;
        } catch {
          return null;
        }
      }
    }
  }
  return null;
}

const obj = (v: unknown): Json => (v && typeof v === "object" && !Array.isArray(v) ? (v as Json) : {});
const arr = (v: unknown): unknown[] => (Array.isArray(v) ? v : []);

/** A price line's value in ₹ (the page gives paise as a string). */
function rupeesOf(line: unknown): number | null {
  const first = obj(arr(obj(line).prices)[0]);
  const paise = Number(first.value);
  return Number.isFinite(paise) && String(first.value ?? "").trim() !== "" ? Math.round(paise) / 100 : null;
}

/** The price summary block: the contract's priceSummaryDetails when it holds one, else basePriceSummary, else finalPriceSummary. */
function priceSummaryOf(pageData: Json): Json | null {
  for (const key of ["priceSummaryDetails", "basePriceSummary", "finalPriceSummary"]) {
    const s = obj(pageData[key]);
    if (s.finalPrice || arr(s.breakup).length) return s;
  }
  return null;
}

/** "₹99", "₹ 1,299", "Rs. 49" in a sentence about a fee → 99. */
export function feeFromSentence(text: string): number | null {
  const m = /(?:fee of|fee:)\s*(?:₹|rs\.?|inr)\s*([\d,]+(?:\.\d+)?)/i.exec(text) || /(?:₹|rs\.?|inr)\s*([\d,]+(?:\.\d+)?)\s+(?:fee|handling fee)/i.exec(text);
  if (!m) return null;
  const n = Number(m[1].replace(/,/g, ""));
  return Number.isFinite(n) ? n : null;
}

function codItemOf(state: Json): Json | null {
  const items = arr(obj(state.paymentOptions).items).map(obj);
  return items.find((it) => it.type === "PAYMENT_OPTION" && obj(it.data).instrumentType === "COD") || null;
}

export function parsePayPage(html: string): PayPageReading {
  const empty: PayPageReading = { ok: false, reason: "", payable: null, sellingPrice: null, fees: [], discount: null, codOffered: false, codAvailable: null, codReason: "", codFee: null, codFeeText: "", payableWithCod: null };
  const state = extractInitialState(String(html || ""));
  if (!state) return { ...empty, reason: "the payment page carries no readable state (window.__INITIAL_STATE__)" };
  const pageData = obj(state.pageData);
  if (pageData.error || (pageData.responseStatus && pageData.responseStatus !== "SUCCESS")) {
    const err = obj(pageData.error);
    return { ...empty, reason: `the payment page answered ${String(pageData.responseStatus || "an error")}${err.message ? `: ${String(err.message).slice(0, 160)}` : ""}` };
  }

  // ── price ──
  const summary = priceSummaryOf(pageData);
  const breakup = arr(summary?.breakup).map(obj);
  const payable = summary ? rupeesOf(summary.finalPrice) : null;
  const selling = breakup.find((b) => /^selling price/i.test(String(b.label || ""))) || breakup.find((b) => b.breakupType === "SELLING_PRICE");
  const feeChildren = breakup.filter((b) => obj(b.groupInfo).parentGroupName === "FEES");
  const feeGroup = breakup.find((b) => obj(b.groupInfo).groupName === "FEES" || b.breakupType === "FEES");
  const fees: PayPageFee[] = (feeChildren.length ? feeChildren : feeGroup ? [feeGroup] : [])
    .map((b) => ({ label: String(b.label || "").trim(), amount: rupeesOf(b) }))
    .filter((f): f is PayPageFee => f.amount != null && f.label !== "");
  const discountGroup = breakup.find((b) => obj(b.groupInfo).groupName === "DISCOUNTS" || b.breakupType === "DISCOUNTS");
  const discountChildren = breakup.filter((b) => obj(b.groupInfo).parentGroupName === "DISCOUNTS");
  const discount = discountGroup ? rupeesOf(discountGroup) : discountChildren.length ? discountChildren.reduce((a, b) => a + (rupeesOf(b) || 0), 0) : null;

  // ── cash on delivery ──
  const viewTracking = obj(pageData.viewTracking);
  const listed = arr(obj(viewTracking.paymentOptionsRegular).paymentOptions).some((o) => obj(o).paymentOption === "COD");
  const item = codItemOf(state);
  const data = obj(item?.data);
  const option = obj(arr(obj(data.content).options)[0]);
  const codOffered = listed || Boolean(item);
  let codAvailable: boolean | null;
  if (!codOffered) codAvailable = false;
  else if (item) codAvailable = data.applicable !== false && option.applicable !== false;
  else codAvailable = typeof viewTracking.isCODApplicable === "boolean" ? viewTracking.isCODApplicable : null;
  const message = String(option.message || "").replace(/\s+/g, " ").trim();
  let codReason = "";
  if (!codOffered) codReason = "Cash on Delivery is not offered for this order";
  else if (codAvailable === false) codReason = message || "Cash on Delivery is shown but cannot be chosen";
  else if (codAvailable === null) codReason = "the payment page did not say whether Cash on Delivery can be chosen";

  let codFee: number | null = null;
  let codFeeText = "";
  let payableWithCod: number | null = null;
  if (codAvailable) {
    const sentenceFee = feeFromSentence(message);
    if (sentenceFee != null) {
      codFee = sentenceFee;
      codFeeText = message;
    } else {
      const feeInfo = arr(obj(item?.clickTracking).feesInfo).map(obj).find((f) => f.feesType === "COD_FEE");
      const paise = Number(feeInfo?.feesValue);
      if (feeInfo && Number.isFinite(paise)) codFee = Math.round(paise) / 100;
      else {
        const diff = obj(obj(obj(option.instrumentDetails).pageDiff).priceSummary);
        const handling = arr(diff.breakup).map(obj).find((b) => b.breakupType === "PAYMENT_HANDLING_FEE");
        if (handling) codFee = rupeesOf(handling);
      }
    }
    payableWithCod = rupeesOf(obj(obj(obj(obj(option.instrumentDetails).pageDiff).priceSummary).finalPrice));
  }

  if (payable == null) return { ...empty, codOffered, codAvailable, codReason, codFee, codFeeText, payableWithCod, reason: "the payment page shows no Total Amount" };
  return { ok: true, reason: "", payable, sellingPrice: selling ? rupeesOf(selling) : null, fees, discount, codOffered, codAvailable, codReason, codFee, codFeeText, payableWithCod };
}
