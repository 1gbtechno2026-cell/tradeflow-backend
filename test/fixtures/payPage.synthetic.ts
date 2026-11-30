/**
 * A SYNTHETIC Flipkart payment page (pay.flipkart.com/payments?token=…) for the
 * parser's tests. Its structure mirrors the real page's `window.__INITIAL_STATE__`
 * as read during the 2026-11-30 research probe (the JSON paths, the keys, the
 * paise strings); every value in it is invented: the product, the prices, the
 * ids, the token. No real page is in the repository.
 *
 * `payPageHtml(variant)` builds the page; the variants are the cases the probe
 * must tell apart: COD offered (with its fee sentence), COD shown but not
 * applicable, COD absent, the fee sentence missing, the page with no state.
 */
type Json = Record<string, unknown>;

export interface PayPageVariant {
  /** "offered" (default), "not_applicable", "absent". */
  cod?: "offered" | "not_applicable" | "absent";
  /** Leave the "nominal fee of ₹…" sentence (and the footer note) out. */
  noFeeSentence?: boolean;
  /** Also leave the COD_FEE feesInfo out (no fee anywhere). */
  noFeeInfo?: boolean;
  /** Paise. */
  totalPaise?: number;
  sellingPaise?: number;
  feePaise?: number;
  discountPaise?: number;
  codFeePaise?: number;
  /** Put the price summary under pageData.priceSummaryDetails instead of basePriceSummary. */
  summaryUnderDetails?: boolean;
}

const price = (paise: number, priceType = "PRICE") => [{ priceType, currency: "INR", value: String(paise) }];

function summary(v: Required<Pick<PayPageVariant, "totalPaise" | "sellingPaise" | "feePaise" | "discountPaise">>): Json {
  return {
    finalPrice: { label: "Total Amount", prices: price(v.totalPaise), dlsToken: "primary-500" },
    finalPriceBreakup: [{ label: "Total Amount", prices: price(v.totalPaise) }],
    breakup: [
      { label: "Selling price (Incl. of all taxes)", prices: price(v.sellingPaise), breakupType: "MRP", priceAttributeList: [] },
      { label: "Fees", prices: price(v.feePaise), breakupType: "FEES", groupInfo: { groupName: "FEES", expandable: true, showSeparator: true } },
      { label: "Invented Assurance Fee", prices: price(v.feePaise), breakupType: "PROTECT_PROMISE_FEE", groupInfo: { parentGroupName: "FEES", expandable: false, showSeparator: false } },
      { label: "Discounts", prices: price(v.discountPaise, "DISCOUNT"), breakupType: "DISCOUNTS", groupInfo: { groupName: "DISCOUNTS", expandable: true, showSeparator: false } },
      { label: "MRP Discount", prices: price(v.discountPaise, "DISCOUNT"), breakupType: "MRP_DISCOUNT", groupInfo: { parentGroupName: "DISCOUNTS", expandable: false, showSeparator: false } },
    ],
    additionalExpandedOrderingList: [],
    additionalExpandedList: [],
    messages: [],
  };
}

export function payPageState(variant: PayPageVariant = {}): Json {
  const v = { cod: "offered" as const, totalPaise: 1_234_500, sellingPaise: 1_999_900, feePaise: 4_900, discountPaise: 770_300, codFeePaise: 4_900, ...variant };
  const rupees = (p: number) => Math.round(p / 100);
  const feeSentence = `Due to handling costs, a nominal fee of ₹${rupees(v.codFeePaise)} will be charged for orders placed using this option. Avoid this fee by paying online now.`;
  const codOption: Json = {
    title: "Cash on Delivery",
    applicable: v.cod === "offered",
    selected: v.cod === "offered",
    instrumentCheckRequired: false,
    payButtonDetails: { irisKey: "placeOrder", disablePayButton: v.cod !== "offered", buttonAction: { displayType: "BOTTOM_SHEET", content: { type: "COD_CONFIRMATION_BOTTOMSHEET", header: { title: "Confirm Cash on Delivery Order" } } } },
    instrumentDetails: {
      disablePayButton: v.cod !== "offered",
      paymentInstrument: "COD",
      pageDiff: {
        priceSummary: {
          finalPrice: { label: "Total Amount", prices: price(v.totalPaise + v.codFeePaise), breakupType: "AMOUNT_PAYABLE" },
          breakup: [
            {
              label: "Payment Handling Fee",
              prices: price(v.codFeePaise),
              breakupType: "PAYMENT_HANDLING_FEE",
              ...(v.noFeeSentence ? {} : { labelFMV: { data: [{ content: { information: { footerNotes: [{ formatText: `A ₹${rupees(v.codFeePaise)} fee is charged to cover handling costs of cash on delivery orders.` }] } } }] } }),
              groupInfo: { parentGroupName: "FEES", expandable: false, showSeparator: false },
            },
          ],
        },
      },
      infoMessages: [],
    },
    ...(v.cod === "not_applicable" ? { message: "Cash on Delivery is not available for this order" } : v.noFeeSentence ? {} : { message: feeSentence }),
    advancePaymentApplicable: false,
  };
  const feesInfo = v.noFeeInfo ? [] : [{ feesType: "COD_FEE", feesValue: v.codFeePaise }];
  const items: Json[] = [
    { type: "OFFER_LIST", data: { offerSummary: {}, offers: [] } },
    { type: "PAYMENT_OPTION", expanded: false, clickTracking: { amountPayable: rupees(v.totalPaise) }, data: { instrumentType: "UPI", applicable: true, header: { title: "UPI" }, content: { options: [{ applicable: true }] } } },
    { type: "PAYMENT_OPTION", expanded: false, clickTracking: { amountPayable: rupees(v.totalPaise) }, data: { instrumentType: "CREDIT", applicable: true, header: { title: "Credit / Debit / ATM Card" }, content: { options: [{ applicable: false }] } } },
    { type: "PAYMENT_OPTION", expanded: false, clickTracking: { amountPayable: rupees(v.totalPaise) }, data: { instrumentType: "NET_OPTIONS", applicable: true, header: { title: "Net Banking" }, content: { options: [] } } },
  ];
  if (v.cod !== "absent") {
    items.push({
      type: "PAYMENT_OPTION",
      expanded: false,
      clickTracking: { isOfferApplied: false, feesInfo, amountPayable: rupees(v.totalPaise), productsInfoList: [{ fsn: "MOBINVENTED00001", listingId: "LSTMOBINVENTED00001ZZZZZZ" }] },
      data: { instrumentType: "COD", applicable: v.cod === "offered", header: { title: "Cash on Delivery" }, content: { options: [codOption] } },
    });
  }
  items.push({ type: "DYNAMIC_BANNER", data: { text: "Invented banner", icon: "" } });
  const regular = [{ paymentOption: "UPI" }, { paymentOption: "CREDIT" }, { paymentOption: "NET_OPTIONS" }, ...(v.cod === "absent" ? [] : [{ paymentOption: "COD" }])];
  const s = summary(v);
  return {
    pageData: {
      asyncStatus: "SSR_LOADED",
      pageTitle: { title: "Payments", superTitle: "Step 3 of 3" },
      viewTracking: {
        disabledPaymentOptions: v.cod === "not_applicable" ? ["COD"] : [],
        amountPayable: rupees(v.totalPaise + (v.cod === "offered" ? v.codFeePaise : 0)),
        productsInfoList: [{ fsn: "MOBINVENTED00001", listingId: "LSTMOBINVENTED00001ZZZZZZ" }],
        isCODApplicable: v.cod === "offered",
        paymentOptionsRegular: { paymentOptions: regular, count: regular.length },
        checkouttype: "normalcheckout",
      },
      responseType: "PAYMENT_OPTIONS",
      responseStatus: "SUCCESS",
      priceSummaryDetails: v.summaryUnderDetails ? s : { expanded: false, clickTracking: {} },
      ...(v.summaryUnderDetails ? {} : { basePriceSummary: s, finalPriceSummary: s }),
      error: null,
      merchantId: "INVENTEDMERCHANT",
    },
    paymentOptions: { items, selectedPaymentOption: v.cod === "offered" ? "COD" : "", codOptionData: v.cod === "absent" ? null : { instrumentTrackingData: { feesInfo, amountPayable: rupees(v.totalPaise) } } },
  };
}

/** The page as Flipkart serves it: HTML with the state assigned in an inline script (a "};" inside a string too). */
export function payPageHtml(variant: PayPageVariant = {}): string {
  const state = JSON.stringify(payPageState(variant));
  return `<!doctype html><html><head><title>Flipkart Payments</title></head><body><div id="root"></div>
<script nonce="invented">window.__INITIAL_STATE__ = ${state};
    // setting of sessionId to track an invented session "};" here
    window.__SESSION__ = { id: "INVENTED" };</script></body></html>`;
}

/** A page without the state (a login wall, an error page). */
export const PAY_PAGE_WITHOUT_STATE = `<!doctype html><html><body><h1>Something went wrong</h1></body></html>`;
