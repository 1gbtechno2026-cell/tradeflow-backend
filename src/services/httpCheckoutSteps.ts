import { devices, request as playwrightRequest, type APIRequestContext } from "playwright";
import { config } from "../config.js";
import { mapPlaywrightCookies } from "./browser.js";
import { CheckoutFailure } from "./checkoutErrors.js";
import type { AddressDetails, LogLevel } from "../types.js";

/**
 * The HTTP engine's steps up to the payment token, shared by the order engine
 * (httpCheckout.ts — dry run, card hand-off, COD order) and the pincode price
 * check's probe (httpProbe.ts — reads the payment page, never pays).
 *
 * THIS MODULE HAS NO PAY STEP and must never get one: the pay call, the
 * card hand-off and the pre-pay hook live only in httpCheckout.ts. The probe
 * imports this module and not that one; test/pincodeCannotPay.test.ts fails
 * if the probe's import graph reaches the pay call.
 *
 * The calls, in order (see httpCheckout.ts for where each was recorded):
 *
 *   1  POST rome /api/4/page/fetch  /viewcart              what is in the cart now (other lines removed)
 *   2  POST rome /api/5/cart                               add the listing (quantity per order)
 *   3  POST rome /api/1/action/view CHECKOUT_INIT          "Place Order" on the cart → viewcheckout
 *   4  POST rome /api/4/page/fetch  /viewcheckout          the summary: address, pincode serviceability, total, checkout id
 *      (address book edit + CHECKOUT_CHANGE_SHIPPING_ADDRESS when the checkout is on another pincode)
 *   5  POST rome /api/1/action/view CHECKOUT_PAYMENT_TOKEN_GENERATE  → /payments?token=PN…
 */

/**
 * Flipkart pins every account to a data centre and the host prefix names it:
 * `1.rome.api.flipkart.com` (CH), `2.rome.api.flipkart.com` (HYD). A call on
 * the wrong one answers 406 {"ERROR_MESSAGE":"DC Change","RESPONSE":{"id":"1"}}
 * — the page client then re-issues the call on the named prefix. So does this
 * engine: the first DC Change switches the session's prefix (rome and payments
 * alike) and the call is repeated once.
 */
export const DEFAULT_DC = "2";
export const romeHost = (dc: string) => `https://${dc}.rome.api.flipkart.com`;
export const PAY_PAGE = "https://pay.flipkart.com";
/**
 * The m-site identity, as the Chrome flow's mobile leg presents it: the checkout
 * page URIs this engine fetches (/viewcheckout…) are the m-site's; asked for
 * with the desktop FKUA, rome answers 404 "Url not found!!".
 */
export const UA = devices[config.mobileDevice || "Pixel 7"]?.userAgent || "Mozilla/5.0 (Linux; Android 14; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36";
export const FKUA = `${UA} FKUA/msite/0.0.3/msite/Mobile`;
export const CALL_TIMEOUT_MS = 25_000;
export const ECHO_URL = process.env.PROXY_ECHO_URL || "https://api.ipify.org?format=json";

/**
 * How the engine opens its HTTP sessions. Always Playwright's request context;
 * the tests swap `newContext` for a fake Flipkart (test/helpers/fakeFlipkart.ts)
 * so no call ever leaves the machine.
 */
export const httpEngineDeps: { newContext: (options: Parameters<typeof playwrightRequest.newContext>[0]) => Promise<APIRequestContext> } = {
  newContext: (options) => playwrightRequest.newContext(options),
};

export interface HttpProxy {
  server: string;
  username?: string;
  password?: string;
}

export interface HttpStepTimings {
  [step: string]: number;
}

/** What the shared steps need from the caller (the order engine's input has all of it). */
export interface CheckoutStepsInput {
  proxy?: HttpProxy | null;
  quantity: number;
  /** The job's delivery address. When the checkout's address is another one,
   *  the engine fixes the account's address book the way the Chrome flow does
   *  (one address per account: edit the saved one into this), then selects it. */
  address?: AddressDetails;
  cartAmountLimit?: number;
  /** Max promised delivery days; the checkout's own SLA above it = SLA_EXCEEDED. */
  deliverySlaDays?: number;
  gstMandatory?: boolean;
  /** "upto": when Flipkart caps the units below `quantity`, place the capped amount (≥ 1) instead of handing off; default "minimum" = exactly `quantity`. */
  quantityMode?: "minimum" | "upto";
  log: (level: LogLevel, message: string, step?: string) => void;
}

/** Anything the steps cannot be sure about: the order engine hands the job to the Chrome flow, the probe records an error. */
export class Fallback extends Error {}

/** `pid` and `lid` from a Flipkart product URL. Both are required for the cart call. */
export function parseProductIds(productUrl: string): { pid: string; lid: string } | null {
  try {
    const u = new URL(productUrl);
    const pid = String(u.searchParams.get("pid") || "").toUpperCase();
    const lid = String(u.searchParams.get("lid") || "").toUpperCase();
    return pid && lid ? { pid, lid } : null;
  } catch {
    return null;
  }
}

/** pid + lid from the product page's `window.__INITIAL_STATE__` (plain GET, no cookies). */
export async function resolveProductIds(productUrl: string, proxy?: HttpProxy | null): Promise<{ pid: string; lid: string } | null> {
  const ctx = await httpEngineDeps.newContext({ ...(proxy ? { proxy } : {}), extraHTTPHeaders: { "user-agent": UA, accept: "text/html,*/*" }, timeout: 20_000 });
  try {
    const res = await ctx.get(productUrl);
    if (res.status() !== 200) return null;
    const html = await res.text();
    const pid = html.match(/"productId":"([A-Z0-9]{16})"/)?.[1] || html.match(/[?&]pid=([A-Z0-9]{16})/)?.[1] || "";
    const lid = html.match(/"listingId":"(LST[A-Z0-9]{16,})"/)?.[1] || html.match(/[?&]lid=(LST[A-Z0-9]{16,})/)?.[1] || "";
    return pid && lid ? { pid: pid.toUpperCase(), lid: lid.toUpperCase() } : null;
  } finally {
    await ctx.dispose().catch(() => undefined);
  }
}

export async function newSession(cookies: unknown[], proxy?: HttpProxy | null): Promise<APIRequestContext> {
  const mapped = mapPlaywrightCookies(cookies);
  if (!mapped.length) throw new CheckoutFailure("SESSION_EXPIRED", "Saved Flipkart session has no usable cookies");
  return httpEngineDeps.newContext({
    ...(proxy ? { proxy } : {}),
    storageState: { cookies: mapped.map((c) => ({ ...c, expires: c.expires ?? -1 })), origins: [] },
    extraHTTPHeaders: {
      accept: "*/*",
      "accept-language": "en-IN,en;q=0.9",
      "content-type": "application/json",
      origin: "https://www.flipkart.com",
      referer: "https://www.flipkart.com/",
      "user-agent": UA,
      "x-user-agent": FKUA,
    },
    timeout: CALL_TIMEOUT_MS,
  });
}
export type Json = Record<string, unknown>;

export class Rome {
  dc = DEFAULT_DC;
  constructor(private readonly ctx: APIRequestContext) {}

  post(path: string, body: unknown, label: string): Promise<Json> {
    return this.send("POST", path, body, label);
  }

  get(path: string, label: string): Promise<Json> {
    return this.send("GET", path, undefined, label);
  }

  put(path: string, body: unknown, label: string): Promise<Json> {
    return this.send("PUT", path, body, label);
  }

  async send(method: "GET" | "POST" | "PUT", path: string, body: unknown, label: string, retried = false): Promise<Json> {
    let res: Awaited<ReturnType<APIRequestContext["post"]>>;
    try {
      res = await this.ctx.fetch(`${romeHost(this.dc)}${path}`, { method, ...(body === undefined ? {} : { data: body }) });
    } catch (err) {
      // A dropped tunnel on a read/prepare call (nothing is bought before the
      // pay call, which does not come through here): one more try.
      const msg = err instanceof Error ? err.message : String(err);
      if (!retried && /aborted|ECONNRESET|ECONNREFUSED|socket hang up|socket disconnected|EPIPE|ETIMEDOUT|Timeout|tunnel/i.test(msg)) return this.send(method, path, body, label, true);
      throw err;
    }
    const status = res.status();
    const text = await res.text();
    const json: Json | null = text.trim().startsWith("{") ? (JSON.parse(text) as Json) : null;
    if (status === 406 && json && /DC Change/i.test(String(json.ERROR_MESSAGE || ""))) {
      const id = String(((json.RESPONSE as Json | null) || {}).id || "");
      if (/^\d+$/.test(id) && !retried) {
        // Either the other DC, or the same one answered DC Change under load:
        // one more try on the named prefix after a short pause.
        this.dc = id;
        await new Promise((r) => setTimeout(r, id === this.dc ? 400 : 0));
        return this.send(method, path, body, label, true);
      }
      throw new Fallback(`${label}: rome insists on DC ${id || "?"} after switching — session issue`);
    }
    if (status === 401 || status === 403 || status === 406 || status === 429) throw new Fallback(`${label}: rome answered ${status} — challenge or session issue`);
    if (status >= 500) throw new Fallback(`${label}: rome answered ${status}`);
    if (!json && text.trim().startsWith("[")) return { RESPONSE: JSON.parse(text) as unknown } as Json;
    if (!json) throw new Fallback(`${label}: rome answered non-JSON (${status})`);
    if (status >= 400) throw new Fallback(`${label}: rome answered ${status}: ${text.slice(0, 160)}`);
    return json;
  }
}

// ── Address book ───────────────────────────────────────────────────────────
// The same calls the account's Manage Addresses page makes (captured 2026-10-27):
//   GET /api/1/contacts                      → RESPONSE: [{ id, name, addressLine1, addressLine2, city, state, pincode, phone, locationTypeTag, isDefault, … }]
//   PUT /api/3/user/contact  { …fields, contactId }   edit → RESPONSE.id (a NEW contact id)
//   POST /api/3/user/contact { …fields }              add
// and, on the checkout, the address sheet's own select action:
//   POST /api/1/action/view  CHECKOUT_CHANGE_SHIPPING_ADDRESS { cartItemRefIds, contactId }

interface Contact {
  id: string;
  name: string;
  pincode: string;
  phone: string;
  addressLine1: string;
  city: string;
  isDefault: boolean;
}

function contactsFrom(json: Json): Contact[] {
  const list = Array.isArray(json.RESPONSE) ? (json.RESPONSE as Json[]) : [];
  return list.map((c) => ({
    id: String(c.id || ""),
    name: String(c.name || ""),
    pincode: String(c.pincode || ""),
    phone: String(c.phone || ""),
    addressLine1: String(c.addressLine1 || ""),
    city: String(c.city || ""),
    isDefault: c.isDefault === true,
  })).filter((c) => c.id);
}

const norm = (s: string) => s.toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();

function contactMatches(c: Contact, address: AddressDetails, pincode: string): boolean {
  const wanted = norm(address.companyName || address.name || "");
  return c.pincode === pincode && (!wanted || norm(c.name) === wanted);
}

function contactBody(address: AddressDetails, pincode: string, phone: string): Json {
  return {
    name: (address.companyName || address.name || "").trim(),
    addressLine1: address.addressLine1 || "",
    addressLine2: address.locality || "",
    city: address.city || "",
    state: address.state || "",
    pincode,
    phone,
    locationTypeTag: String(address.addressType || "Home").toUpperCase() === "WORK" ? "WORK" : "HOME",
  };
}

/** The checkout line ids the address select action needs ("LST…:0:VER-…:U"). */
function cartItemRefIds(summary: Json): string[] {
  const text = JSON.stringify(summary);
  const fromQuery = text.match(/cartItemRefIds=([^"&\\]+)/)?.[1];
  if (fromQuery) return decodeURIComponent(fromQuery).split(",").filter(Boolean);
  const ids = new Set<string>();
  for (const m of text.matchAll(/"cartItemRefId":"([^"]+)"/g)) ids.add(m[1]);
  return [...ids];
}

export const R = (json: Json) => (json.RESPONSE ?? {}) as Json;

export function findKey(value: unknown, key: string, depth = 0): unknown {
  if (depth > 14 || value == null || typeof value !== "object") return undefined;
  if (Array.isArray(value)) {
    for (const v of value) {
      const hit = findKey(v, key, depth + 1);
      if (hit !== undefined) return hit;
    }
    return undefined;
  }
  const obj = value as Json;
  if (key in obj) return obj[key];
  for (const v of Object.values(obj)) {
    const hit = findKey(v, key, depth + 1);
    if (hit !== undefined) return hit;
  }
  return undefined;
}

/** Every object in the tree that passes `pick` (bounded depth). */
export function findAll(value: unknown, pick: (o: Json) => boolean, out: Json[] = [], depth = 0): Json[] {
  if (depth > 18 || value == null || typeof value !== "object") return out;
  if (Array.isArray(value)) {
    for (const v of value) findAll(v, pick, out, depth + 1);
    return out;
  }
  const obj = value as Json;
  if (pick(obj)) out.push(obj);
  for (const v of Object.values(obj)) findAll(v, pick, out, depth + 1);
  return out;
}

/**
 * The cart page's own "Remove" buttons: one CART_REMOVE action per cart line,
 * whose params carry the cart item id ("<listing>:<account>:P:A-0001:U:SPCMS")
 * and the product id.
 */
export function cartRemoveActions(json: Json): Array<{ listingId: string; itemId: string; productId: string }> {
  const seen = new Set<string>();
  const out: Array<{ listingId: string; itemId: string; productId: string }> = [];
  for (const a of findAll(json, (o) => o.type === "CART_REMOVE" && typeof (o.params as Json | undefined)?.listingId === "string")) {
    const params = a.params as Json;
    const itemId = String(params.listingId);
    if (seen.has(itemId)) continue;
    seen.add(itemId);
    out.push({ listingId: itemId.split(":")[0].toUpperCase(), itemId, productId: String(params.productId || "") });
  }
  return out;
}

/**
 * What the m-site posts when Remove is tapped (captured from the page on
 * 2026-10-27): one CART_REMOVE action with every item to drop. The page then
 * answers with the cart as it is.
 */
export async function removeCartLines(rome: Rome, lines: Array<{ itemId: string; productId: string }>): Promise<void> {
  if (!lines.length) return;
  await rome.post("/api/1/action/view", {
    actionRequestContext: {
      isPartialPageLoadEnabled: false,
      pageSlotsMap: [],
      pageFetchRequest: { pageUri: "" },
      type: "CART_REMOVE",
      items: lines.map((l) => ({ productId: l.productId, listingId: l.itemId })),
      marketPlaces: [],
      pageUri: "/viewcart?exploreMode=TRUE&marketplace=FLIPKART",
      pageNumber: 1,
      userContext: {},
    },
  }, "cart remove");
}

export const VIEWCART_BODY = (pincode: string) => ({ pageUri: "/viewcart?exploreMode=TRUE&preference=FLIPKART", pageContext: { trackingContext: { context: { eVar61: "" } }, networkSpeed: 10000 }, locationContext: { pincode: Number(pincode), changed: false } });

/** The cart's own lines (not the recommendations under them): pageContext.fdpTrackingData.marketplaceData[].items[]. */
export function cartLines(json: Json): Array<{ listingId: string; productId: string }> {
  const fdp = (findKey(json, "fdpTrackingData") || {}) as Json;
  const out: Array<{ listingId: string; productId: string }> = [];
  for (const mp of ((fdp.marketplaceData as Json[] | undefined) || [])) {
    for (const it of ((mp.items as Json[] | undefined) || [])) {
      const listingId = String(it.listingId || "").toUpperCase();
      if (listingId) out.push({ listingId, productId: String(it.productId || "").toUpperCase() });
    }
  }
  return out;
}

/**
 * Is a GST invoice already applied to this checkout? Read from the summary's
 * checkoutSummaryTrackingData (gbCheckBoxSelected = ticked, gstApplicable = the
 * box is offered for this item/account).
 *
 * Ticking GST is deliberately NOT done over the API. The checkout exposes a
 * `CHECKOUT_UPDATE_GST` action and it answers actionSuccess:true, but Flipkart
 * does not actually apply the invoice from that single call — gbCheckBoxSelected
 * stays false in the response and in a fresh fetch. Applying GST needs the
 * page's multi-step drawer confirm, which the Chrome flow does reliably. A
 * GST-mandatory order placed without the invoice is a tax problem, so when GST
 * must be on and is not already ticked, this engine hands the order to the
 * Chrome flow rather than guessing. (If Flipkart ever applies it from the API,
 * this is where to revisit — see git history for the probe.)
 */

/** How far the steps got: whether the listing went into the cart (the probe takes it out again whatever happened next). */
export interface CheckoutProgress {
  addedToCart: boolean;
}

/** The checkout is ready to pay: the payment token and what the summary said. Nothing has been paid. */
export interface CheckoutReady {
  kind: "ready";
  token: string;
  checkoutUri: string;
  totalCost: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  addressId: string;
  exitIp: string;
  productTitle: string;
  /** Units on the checkout (below the quantity asked only in "upto" mode). */
  placedQty: number;
  /** The checkout summary as last read (after any address fix and cart cleanup). */
  summary: Json;
}

/** A verdict the steps give on their own (not deliverable, cart add refused, amount limit, SLA, GST). */
export interface CheckoutVerdict {
  kind: "failed";
  failure: CheckoutFailure;
}

/**
 * Steps 1–5 on an open session: the cart as it is (other lines removed), the
 * listing added, Place Order, the summary (address fixed and selected when it
 * is on another pincode), the checks, and the payment token. Throws Fallback
 * for anything it cannot be sure about; `lap` is called with each step's name.
 * It never pays and never opens the payment page.
 */
export async function prepareCheckout(
  ctx: APIRequestContext,
  rome: Rome,
  ids: { pid: string; lid: string },
  pincode: string,
  input: CheckoutStepsInput,
  lap: (step: string) => void,
  progress: CheckoutProgress
): Promise<CheckoutReady | CheckoutVerdict> {
  const log = input.log;
  let placedQty = input.quantity;
  // Exit address — informational, fetched alongside the first cart call.
  let exitIp = "";
  const echo = ctx.get(ECHO_URL, { timeout: 4000 }).then(async (r) => String(((await r.json().catch(() => ({}))) as { ip?: string }).ip || "")).catch(() => "");
  log("info", `[http] engine start · ${input.proxy ? `via ${input.proxy.server.replace(/^https?:\/\//, "")}` : "direct"} · pid ${ids.pid} lid ${ids.lid} · qty ${input.quantity} · pin ${pincode}`, "session");

  // 1. the cart as it is
  const cart0 = await rome.post("/api/4/page/fetch?cacheFirst=false", VIEWCART_BODY(pincode), "viewcart");
  exitIp = await echo;
  if (exitIp) log("info", `[http] exit IP ${exitIp}`, "session");
  const loginHint = JSON.stringify(R(cart0)).includes('"LOGIN"') && !JSON.stringify(R(cart0)).includes("cartItem");
  if (loginHint && findKey(R(cart0), "loginType") === "CHECKOUT_LOGIN") throw new Fallback("cart page asks for login — session challenge");
  // Other items in the cart would ride along on the order: take them out, as
  // the page flow does, so the checkout holds this listing alone.
  const foreignLines = cartLines(R(cart0)).filter((l) => l.listingId !== ids.lid);
  if (foreignLines.length) {
    const removable = cartRemoveActions(R(cart0)).filter((a) => a.listingId !== ids.lid);
    if (!removable.length) throw new Fallback(`cart holds ${foreignLines.length} other item(s) and the page offers no remove action — the page flow empties it`);
    await removeCartLines(rome, removable);
    const again = await rome.post("/api/4/page/fetch?cacheFirst=false", VIEWCART_BODY(pincode), "viewcart after remove");
    const still = cartLines(R(again)).filter((l) => l.listingId !== ids.lid);
    if (still.length) throw new Fallback(`cart still holds ${still.length} other item(s) after removing them — the page flow empties it`);
    log("info", `[http] removed ${removable.length} other item(s) from the cart (${removable.map((l) => l.listingId).join(", ")})`, "cart");
  }
  lap("cart_view");

  // 2. add to cart
  const cartBody = (qty: number) => ({ cartContext: { [ids.lid]: { productId: ids.pid, quantity: qty, cashifyDiscountApplied: false, vulcanDiscountApplied: false, payWithEMISelected: false, selectedActions: [] } }, pageType: "ProductPage" });
  const add = await rome.post("/api/5/cart", cartBody(input.quantity), "cart add");
  const cartResponse = (R(add).cartResponse ?? {}) as Record<string, Json>;
  let mine = cartResponse[ids.lid] ?? Object.values(cartResponse)[0];
  if (!mine) throw new Fallback("cart add answered without a cartResponse for the listing");
  if (mine.errorCode && !mine.presentInCart && input.quantityMode === "upto" && input.quantity > 1) {
    // Upto: Flipkart refused the quantity itself; take the cap it names (else 1) and add that.
    const capMatch = String(mine.errorMessage || "").match(/(\d+)/);
    const cap = Math.max(1, Math.min(input.quantity - 1, capMatch ? Number(capMatch[1]) : 1));
    log("warn", `[http] cart add refused ${input.quantity} unit(s) (${String(mine.errorMessage || mine.errorCode)}) — Upto mode, adding ${cap}`, "cart");
    const again = await rome.post("/api/5/cart", cartBody(cap), "cart add (upto)");
    const r2 = (R(again).cartResponse ?? {}) as Record<string, Json>;
    mine = r2[ids.lid] ?? Object.values(r2)[0] ?? mine;
    if (!(mine.errorCode && !mine.presentInCart)) placedQty = cap;
  }
  if (mine.errorCode && !mine.presentInCart) {
    return { kind: "failed", failure: new CheckoutFailure("ADD_TO_CART_FAILED", `${String(mine.errorCode)}${mine.errorMessage ? `: ${String(mine.errorMessage)}` : ""}`) };
  }
  progress.addedToCart = true;
  if (mine.errorMessage) log("warn", `[http] cart add note: ${String(mine.errorMessage)}`, "cart");
  lap("cart_add");

  // 3. Place Order → CHECKOUT_INIT
  const init = await rome.post("/api/1/action/view", { actionRequestContext: { actionContext: {}, asgardCheckoutFlow: false, consentRequired: false, isPartialPageLoadEnabled: false, pageNumber: 1, pageUri: "/viewcheckout?view=FLIPKART&marketplace=FLIPKART", type: "CHECKOUT_INIT", userContext: {} } }, "checkout init");
  const initR = R(init);
  const initLanding = String(findKey(initR, "originalUrl") || "");
  // The checkout page the init answer points at (params.pageUri), else the recorded default.
  const landingParams = (findKey(initR, "params") || {}) as Json;
  const checkoutUri = /viewcheckout/i.test(String(landingParams.pageUri || "")) ? String(landingParams.pageUri) : /^\/viewcheckout/i.test(initLanding) ? initLanding : "/viewcheckout?view=FLIPKART&marketplace=FLIPKART&tr_tenant=FLIPKART";
  if ((initR as { actionSuccess?: boolean }).actionSuccess === false) {
    const msgs = ((findKey(initR, "actionMessages") as Array<{ text?: string }> | null) || []).map((m) => m?.text).filter(Boolean).join(" ");
    throw new Fallback(`checkout init refused${msgs ? `: ${msgs}` : ""}`);
  }
  if (/\/login/i.test(initLanding) && !/viewcheckout/i.test(initLanding)) throw new Fallback("checkout init landed on login — session challenge");
  log("info", `[http] checkout opened on DC ${rome.dc} · ${checkoutUri}`, "checkout");
  lap("checkout_init");

  // 4. the checkout summary
  const readSummary = async () => {
    const summary = await rome.post("/api/4/page/fetch?cacheFirst=false", { pageUri: checkoutUri, pageContext: { trackingContext: { context: { eVar61: "" } }, networkSpeed: 10000 }, locationContext: { pincode: Number(pincode), changed: false } }, "viewcheckout");
    const track = (findKey(R(summary), "checkoutSummaryTrackingData") || {}) as Json;
    // Delivery promise: fdpTrackingData.marketPlaceData[].checkoutItems[].slaInfo[] (maxSLA in days,
    // the selected option), with the page's "Delivery by …" text for the row.
    const slaInfos = findAll(R(summary), (o) => Array.isArray(o.slaInfo)).flatMap((o) => o.slaInfo as Json[]);
    const slaPick = slaInfos.find((x) => x.isSelected === true) || slaInfos[0];
    return {
      summary,
      track,
      addressId: String(track.addressId || ""),
      summaryPin: String(track.pincode || ""),
      serviceable: track.pincodeServiceability,
      totalCost: typeof track.totalCost === "number" ? track.totalCost : Number(track.totalCost) || null,
      checkoutId: String(track.checkoutID || ""),
      deliveryDays: slaPick && typeof slaPick.maxSLA === "number" ? (slaPick.maxSLA as number) : null,
      deliveryText: String((findAll(R(summary), (o) => typeof o.text === "string" && /^Delivery by /i.test(String(o.text)))[0] || {}).text || ""),
    };
  };
  let sum = await readSummary();
  lap("checkout_summary");

  // The checkout is on another address (or none). Same policy as the Chrome
  // flow's address preflight, one account = one address: pick the saved
  // address that already matches, else edit the saved one into the job's
  // address (its phone stays), else add it; then select it on the checkout.
  if (input.address && (!sum.addressId || (sum.summaryPin && sum.summaryPin !== pincode))) {
    const contacts = contactsFrom(await rome.get("/api/1/contacts", "address book"));
    let target = contacts.find((c) => contactMatches(c, input.address!, pincode)) || null;
    if (!target) {
      const base = contacts.find((c) => c.isDefault) || contacts[0] || null;
      // Prefer the phone the runner resolved for this order (Ordering pool, or
      // the Platform ID's own DB phone) over whatever is on the saved contact;
      // fall back to the saved contact's number only when none was resolved.
      const phone = (String(input.address.mobile || "").replace(/\D/g, "").slice(-10)) || (base?.phone || "").replace(/\D/g, "").slice(-10);
      if (!phone) throw new Fallback("account has no saved address and the job has no phone — the page flow adds the address");
      const body = contactBody(input.address, pincode, phone);
      const saved = base
        ? await rome.put("/api/3/user/contact", { ...body, contactId: base.id }, "address edit")
        : await rome.post("/api/3/user/contact", body, "address add");
      const id = String(((saved.RESPONSE as Json | null) || {}).id || "");
      if (!id) throw new Fallback(`address ${base ? "edit" : "add"} answered without an id`);
      target = { id, name: body.name as string, pincode, phone, addressLine1: body.addressLine1 as string, city: body.city as string, isDefault: true };
      log("info", `[http] address book: ${base ? `edited ${base.city || "?"} ${base.pincode} into` : "added"} ${body.city} ${pincode} (contact ${id})`, "address");
    } else {
      log("info", `[http] address book: saved address ${target.city} ${target.pincode} matches (contact ${target.id})`, "address");
    }
    const refs = cartItemRefIds(R(sum.summary));
    if (!refs.length) throw new Fallback("checkout page shows no cart item ref — cannot select the address; the page flow does it");
    await rome.post("/api/1/action/view", { actionRequestContext: { actionContext: {}, checkoutUpsertGroupRequest: { cartItemRefIds: refs, contactId: target.id, preferredMarketplace: "FLIPKART" }, expressCoFlow: false, isPartialPageLoadEnabled: false, pageNumber: 0, pageUri: "/viewcheckout?view=FLIPKART&marketplace=FLIPKART", type: "CHECKOUT_CHANGE_SHIPPING_ADDRESS" } }, "address select");
    sum = await readSummary();
    if (!sum.addressId || (sum.summaryPin && sum.summaryPin !== pincode)) throw new Fallback(`checkout still on pincode ${sum.summaryPin || "none"} after selecting ${pincode} — the page flow selects the address`);
    lap("address_fix");
  }
  const { summary, track, addressId, summaryPin, serviceable, totalCost, checkoutId, deliveryDays, deliveryText } = sum;
  log("info", `[http] checkout summary · address ${addressId || "none"} · pin ${summaryPin || "?"} serviceable=${String(serviceable)} · total ₹${totalCost ?? "?"} · sla ${deliveryDays ?? "?"} d${deliveryText ? ` (${deliveryText})` : ""} · gst ${track.gbCheckBoxSelected === true ? "ticked" : track.gstApplicable === true ? "available, not ticked" : "n/a"}${checkoutId ? ` · checkout ${checkoutId}` : ""}`, "order-summary");
  if (!addressId) throw new Fallback("no delivery address on the checkout summary — the page flow adds one");
  if (summaryPin && summaryPin !== pincode) throw new Fallback(`checkout address pincode ${summaryPin} is not the job's ${pincode} — the page flow selects the address`);
  if (serviceable === false) return { kind: "failed", failure: new CheckoutFailure("ITEM_NOT_DELIVERABLE", `Pincode ${pincode} is not serviceable for this cart`) };
  if (track.addressError === true) throw new Fallback(`address error on checkout: ${String(track.addressErrorReason || "")}`);

  // GST invoice, driven entirely by the job's toggle (gstMandatory):
  //   ON  → the box MUST end up ticked. Already ticked → proceed. Not ticked
  //         but Flipkart does not offer GST on this item (gstApplicable false)
  //         → the order cannot carry it: GST_NOT_APPLICABLE (a real verdict,
  //         the same one Chrome gives, so no pointless fallback). Not ticked
  //         but offered → the Chrome flow ticks it reliably (its GST drawer).
  //   OFF → do nothing: the box is left untouched (it is unticked by default;
  //         Flipkart does not pre-tick GST without a saved default), so the
  //         order passes without GST.
  // gstApplicable says the box exists; gbCheckBoxSelected says it is ticked.
  if (input.gstMandatory && track.gbCheckBoxSelected !== true) {
    if (track.gstApplicable !== true) {
      return { kind: "failed", failure: new CheckoutFailure("GST_NOT_APPLICABLE", "GST invoice is mandatory but Flipkart does not offer a GST invoice for this item on this account") };
    }
    throw new Fallback("GST invoice required and not ticked — the page flow ticks it (reliably, via the GST drawer)");
  }
  if (input.gstMandatory && track.gbCheckBoxSelected === true) {
    log("info", "[http] GST invoice already applied on the checkout", "gst");
  }
  // The checkout's own lines: every product card must be this listing, at this quantity.
  const cards = findAll(R(summary), (o) => o.type === "CART_PAGE_PRODUCT_CARD" && typeof o.data === "object")
    .map((o) => (((o.data as Json).productInfo as Json | undefined)?.baseInfo as Json | undefined)?.value as Json | undefined)
    .filter((v): v is Json => !!v && typeof v.listingId === "string");
  // The product's own title, straight off the checkout card for this listing.
  // Same value the Chrome scrape records as result.productName; the HTTP flow
  // never had it before, so High Speed batches showed no product name.
  const myCardRaw = findAll(R(summary), (o) => o.type === "CART_PAGE_PRODUCT_CARD" && typeof o.data === "object")
    .map((o) => o.data as Json)
    .find((d) => String((((d.productInfo as Json | undefined)?.baseInfo as Json | undefined)?.value as Json | undefined)?.listingId || "").toUpperCase() === ids.lid);
  const myCardValue = ((myCardRaw?.productInfo as Json | undefined)?.baseInfo as Json | undefined)?.value as Json | undefined;
  const productTitle = String(
    myCardValue?.title || myCardValue?.productTitle || myCardValue?.name || findKey(myCardRaw || {}, "title") || ""
  ).replace(/\s+/g, " ").trim();
  let others = cards.filter((v) => String(v.listingId).toUpperCase() !== ids.lid);
  if (others.length) {
    // Another listing rides on this checkout (left in the cart by an earlier
    // run, or added after our cart check). Take it out here instead of
    // handing the whole order to Chrome: 6 of 30 accounts hit this on 2026-10-30.
    const cartNow = await rome.post("/api/4/page/fetch?cacheFirst=false", VIEWCART_BODY(pincode), "viewcart for checkout cleanup");
    const removable = cartRemoveActions(R(cartNow)).filter((a) => a.listingId !== ids.lid);
    if (!removable.length) {
      const lines = cartLines(R(cartNow));
      log("warn", `[http] checkout holds ${others.map((v) => v.listingId).join(", ")} but the cart page lists ${lines.length ? lines.map((l) => l.listingId).join(", ") : "nothing"} and offers ${cartRemoveActions(R(cartNow)).length} remove action(s)`, "cart");
    }
    if (removable.length) {
      await removeCartLines(rome, removable);
      log("info", `[http] removed ${removable.length} other item(s) from the cart (${removable.map((a) => a.listingId).join(", ")}) and re-read the checkout`, "cart");
      sum = await readSummary();
      const again = findAll(R(sum.summary), (o) => o.type === "CART_PAGE_PRODUCT_CARD" && typeof o.data === "object")
        .map((o) => (((o.data as Json).productInfo as Json | undefined)?.baseInfo as Json | undefined)?.value as Json | undefined)
        .filter((v): v is Json => !!v && typeof v.listingId === "string");
      others = again.filter((v) => String(v.listingId).toUpperCase() !== ids.lid);
    }
    if (others.length) throw new Fallback(`checkout holds ${others.length} other item(s) (${others.map((v) => v.listingId).join(", ")}) — the page flow empties the cart`);
  }
  const qtyOnCheckout = cards.filter((v) => String(v.listingId).toUpperCase() === ids.lid).reduce((a, v) => a + (Number(v.quantity) || 0), 0);
  if (cards.length && qtyOnCheckout !== placedQty) {
    if (input.quantityMode === "upto" && qtyOnCheckout >= 1 && qtyOnCheckout < placedQty) {
      log("warn", `[http] checkout holds ${qtyOnCheckout} of the ${placedQty} unit(s) asked — Upto mode, placing ${qtyOnCheckout}`, "checkout");
      placedQty = qtyOnCheckout;
    } else throw new Fallback(`checkout shows quantity ${qtyOnCheckout}, the job wants ${placedQty} — the page flow sets it`);
  }
  if (input.cartAmountLimit && totalCost && totalCost > input.cartAmountLimit) {
    return { kind: "failed", failure: new CheckoutFailure("CART_AMOUNT_LIMIT", `Cart total ₹${totalCost} is above the limit ₹${input.cartAmountLimit}`) };
  }
  if (input.deliverySlaDays != null && deliveryDays != null && deliveryDays > input.deliverySlaDays) {
    return { kind: "failed", failure: new CheckoutFailure("SLA_EXCEEDED", `Promised delivery ${deliveryDays} day(s)${deliveryText ? ` (${deliveryText})` : ""} is above the limit of ${input.deliverySlaDays}`) };
  }
  if (input.deliverySlaDays != null && deliveryDays == null) throw new Fallback("checkout shows no delivery SLA — the page flow reads the delivery text");
  lap("checks");

  // 5. payment token
  const tok = await rome.post("/api/1/action/view", { actionRequestContext: { actionContext: {}, isPartialPageLoadEnabled: false, pageNumber: 1, pageUri: checkoutUri, preferredPayOptions: [], type: "CHECKOUT_PAYMENT_TOKEN_GENERATE" } }, "payment token");
  const tokR = R(tok);
  const tokenUrl = String(findKey(tokR, "originalUrl") || findKey(tokR, "url") || "");
  const token = tokenUrl.match(/[?&]token=([^&#\s"]+)/)?.[1] || "";
  if ((tokR as { actionSuccess?: boolean }).actionSuccess === false || !token) {
    const msgs = ((findKey(tokR, "actionMessages") as Array<{ text?: string }> | null) || []).map((m) => m?.text).filter(Boolean).join(" ");
    throw new Fallback(`no payment token${msgs ? `: ${msgs}` : ""}`);
  }
  lap("payment_token");
  return { kind: "ready", token, checkoutUri, totalCost, deliveryDays, deliveryText, addressId, exitIp, productTitle, placedQty, summary: sum.summary };
}

/**
 * Take one listing out of the cart and read the cart again: true = it is gone.
 * Never throws (a cleanup that fails answers false).
 */
export async function cleanListingFromCart(rome: Rome, lid: string, pincode: string): Promise<boolean> {
  try {
    const cartNow = await rome.post("/api/4/page/fetch?cacheFirst=false", VIEWCART_BODY(pincode), "viewcart for cleanup");
    const mine = cartRemoveActions(R(cartNow)).filter((a) => a.listingId === lid);
    if (mine.length) await removeCartLines(rome, mine);
    const after = await rome.post("/api/4/page/fetch?cacheFirst=false", VIEWCART_BODY(pincode), "viewcart after cleanup");
    return !cartLines(R(after)).some((l) => l.listingId === lid);
  } catch {
    return false;
  }
}
