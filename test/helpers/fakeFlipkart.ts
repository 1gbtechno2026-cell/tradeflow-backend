/**
 * A fake Flipkart for the HTTP engine's tests: an object that answers the calls
 * of services/httpCheckout.ts and services/httpProbe.ts the way the recorded
 * Flipkart answers them, in memory. Every value here is invented.
 *
 * `installFakeFlipkart(state)` swaps the engine's request factory
 * (httpEngineDeps.newContext) for one that returns a fake request context;
 * every call is recorded on `calls`. Nothing leaves the machine — a URL the
 * fake does not know answers 599 and is recorded too.
 */
import { httpEngineDeps } from "../../src/services/httpCheckoutSteps.js";

export interface FakeCall {
  method: string;
  url: string;
  body: unknown;
}

export interface FakeContact {
  id: string;
  name: string;
  pincode: string;
  phone: string;
  addressLine1: string;
  city: string;
  isDefault: boolean;
}

export interface FakeState {
  /** Lines in the cart: listing id → { productId, quantity }. */
  cart: Map<string, { productId: string; quantity: number }>;
  contacts: FakeContact[];
  /** The contact the checkout is on ("" = none). */
  selectedContact: string;
  serviceable: boolean;
  totalCost: number;
  slaDays: number | null;
  /** Answer the cart add with this error (e.g. out of stock). */
  addError?: { errorCode: string; errorMessage: string } | null;
  /** Answer the address edit with a 400 carrying this code. */
  addressRefusal?: string | null;
  /** The cart page asks for login. */
  loginWall?: boolean;
  /** Rome answers every call with this status (401 = a dead session). */
  romeStatus?: number;
  /** The pay page HTML (GET pay.flipkart.com/payments?token=…). */
  payPageHtml: string;
  payPageStatus?: number;
  /** Units Flipkart allows per order (upto mode); null = any. */
  maxQty?: number | null;
  seller: string;
  title: string;
  /** The cart remove call removes nothing (to test "not cleaned"). */
  stickyCart?: boolean;
}

export function fakeState(over: Partial<FakeState> = {}): FakeState {
  return {
    cart: new Map(),
    contacts: [{ id: "CNTCT0001", name: "Test Person", pincode: "110001", phone: "9000000001", addressLine1: "1 Test Street", city: "Delhi", isDefault: true }],
    selectedContact: "CNTCT0001",
    serviceable: true,
    totalCost: 12_345,
    slaDays: 3,
    addError: null,
    addressRefusal: null,
    loginWall: false,
    payPageHtml: "<html><body>pay</body></html>",
    maxQty: null,
    seller: "Invented Retail Pvt Ltd",
    title: "Invented Phone 5G (Black, 128 GB)",
    ...over,
  };
}

class FakeResponse {
  constructor(private readonly code: number, private readonly payload: unknown) {}
  status() {
    return this.code;
  }
  ok() {
    return this.code >= 200 && this.code < 300;
  }
  async text() {
    return typeof this.payload === "string" ? this.payload : JSON.stringify(this.payload);
  }
  async json() {
    return typeof this.payload === "string" ? JSON.parse(this.payload) : this.payload;
  }
  headers() {
    return {};
  }
}

type Json = Record<string, unknown>;

function cartPage(state: FakeState): Json {
  const lines = [...state.cart.entries()];
  return {
    RESPONSE: {
      pageContext: { fdpTrackingData: { marketplaceData: [{ items: lines.map(([listingId, l]) => ({ listingId, productId: l.productId })) }] } },
      slots: lines.map(([listingId, l]) => ({ widget: { data: { actions: [{ type: "CART_REMOVE", params: { listingId: `${listingId}:ACC0001:P:A-0001:U:SPCMS`, productId: l.productId } }] } } })),
      ...(state.loginWall ? { loginType: "CHECKOUT_LOGIN", widgets: ["LOGIN"] } : {}),
    },
  };
}

function summaryPage(state: FakeState): Json {
  const contact = state.contacts.find((c) => c.id === state.selectedContact) || null;
  const lines = [...state.cart.entries()];
  return {
    RESPONSE: {
      pageData: { url: `/viewcheckout?cartItemRefIds=${encodeURIComponent(lines.map(([lid]) => `${lid}:0:VER-1:U`).join(","))}` },
      pageContext: {
        checkoutSummaryTrackingData: {
          addressId: contact ? contact.id : "",
          pincode: contact ? contact.pincode : "",
          pincodeServiceability: state.serviceable,
          totalCost: state.totalCost,
          checkoutID: "CHK0001",
          gstApplicable: false,
          gbCheckBoxSelected: false,
        },
        fdpTrackingData: { marketPlaceData: [{ checkoutItems: lines.map(() => ({ slaInfo: state.slaDays == null ? [] : [{ isSelected: true, maxSLA: state.slaDays }] })) }] },
      },
      slots: [
        { widget: { data: { text: "Delivery by Thu Dec 3" } } },
        ...lines.map(([listingId, l]) => ({
          type: "CART_PAGE_PRODUCT_CARD",
          data: { productInfo: { baseInfo: { value: { listingId, quantity: l.quantity, title: state.title } } }, sellerInfo: { sellerName: state.seller } },
        })),
      ],
    },
  };
}

/** One answer per call; see the state's switches for the variations. */
export function answer(state: FakeState, method: string, url: string, body: unknown): { status: number; body: unknown } {
  const u = new URL(url);
  const b = (body || {}) as Json;
  const arc = (b.actionRequestContext || {}) as Json;
  if (u.hostname === "api.ipify.org") return { status: 200, body: { ip: "203.0.113.7" } };
  if (/rome\.api\.flipkart\.com$/.test(u.hostname)) {
    if (state.romeStatus) return { status: state.romeStatus, body: { ERROR_MESSAGE: "Unauthorized" } };
    if (u.pathname === "/api/4/page/fetch") {
      const pageUri = String(b.pageUri || "");
      if (pageUri.startsWith("/viewcart")) return { status: 200, body: cartPage(state) };
      if (pageUri.startsWith("/viewcheckout")) return { status: 200, body: summaryPage(state) };
      if (b.pageType === "ORDER_CONFIRMATION_PAGE") return { status: 200, body: { RESPONSE: { ocUnitDetails: [{ orderStatus: "Approved", sellerName: state.seller, price: 12_000, mrp: 15_000, sla: [{ maxSla: 3 }] }] } } };
    }
    if (u.pathname === "/api/5/cart") {
      const ctx = (b.cartContext || {}) as Record<string, { productId: string; quantity: number }>;
      const [lid, line] = Object.entries(ctx)[0];
      if (state.addError) return { status: 200, body: { RESPONSE: { cartResponse: { [lid]: { ...state.addError, presentInCart: false } } } } };
      if (state.maxQty != null && line.quantity > state.maxQty) return { status: 200, body: { RESPONSE: { cartResponse: { [lid]: { errorCode: "MAX_QTY", errorMessage: `You can buy only up to ${state.maxQty} units`, presentInCart: false } } } } };
      state.cart.set(lid, { productId: line.productId, quantity: line.quantity });
      return { status: 200, body: { RESPONSE: { cartResponse: { [lid]: { presentInCart: true } } } } };
    }
    if (u.pathname === "/api/1/action/view") {
      const type = String(arc.type || "");
      if (type === "CART_REMOVE") {
        if (!state.stickyCart) for (const it of (arc.items as Array<{ listingId: string }>) || []) state.cart.delete(String(it.listingId).split(":")[0]);
        return { status: 200, body: { RESPONSE: { actionSuccess: true } } };
      }
      if (type === "CHECKOUT_INIT") return { status: 200, body: { RESPONSE: { actionSuccess: true, action: { originalUrl: "/viewcheckout?view=FLIPKART&marketplace=FLIPKART", params: { pageUri: "/viewcheckout?view=FLIPKART&marketplace=FLIPKART" } } } } };
      if (type === "CHECKOUT_CHANGE_SHIPPING_ADDRESS") {
        state.selectedContact = String(((arc.checkoutUpsertGroupRequest || {}) as Json).contactId || "");
        return { status: 200, body: { RESPONSE: { actionSuccess: true } } };
      }
      if (type === "CHECKOUT_PAYMENT_TOKEN_GENERATE") return { status: 200, body: { RESPONSE: { actionSuccess: true, action: { originalUrl: "https://pay.flipkart.com/payments?token=PNTESTTOKEN0001" } } } };
    }
    if (u.pathname === "/api/1/contacts") return { status: 200, body: { RESPONSE: state.contacts } };
    if (u.pathname === "/api/3/user/contact") {
      if (state.addressRefusal) return { status: 400, body: { ERROR_CODE: state.addressRefusal, ERROR_MESSAGE: `${state.addressRefusal}: the pincode does not match the city` } };
      const id = `CNTCT${String(state.contacts.length + 1).padStart(4, "0")}`;
      const c: FakeContact = { id, name: String(b.name || ""), pincode: String(b.pincode || ""), phone: String(b.phone || ""), addressLine1: String(b.addressLine1 || ""), city: String(b.city || ""), isDefault: true };
      if (method === "PUT") state.contacts = state.contacts.filter((x) => x.id !== b.contactId);
      state.contacts.push(c);
      return { status: 200, body: { RESPONSE: { id } } };
    }
    if (u.pathname === "/api/5/self-serve/orders/") return { status: 200, body: { RESPONSE: { orders: [{ orderId: "OD100000000000000001", units: [{ status: "Approved" }] }] } } };
  }
  if (u.hostname === "pay.flipkart.com" && u.pathname === "/payments") return { status: state.payPageStatus || 200, body: state.payPageHtml };
  if (/payments\.flipkart\.com$/.test(u.hostname) && u.pathname.startsWith("/fkpay/")) {
    return { status: 200, body: { response_status: "SUCCESS", primary_action: { parameters: { merchant_reference_id: "OD100000000000000001", transaction_amount: "1234500", payment_handling_fees_details: JSON.stringify({ applied_charges: [{ type: "COD_FEE", amount: 9900 }] }) } } } };
  }
  return { status: 599, body: { ERROR_MESSAGE: `fake Flipkart does not know ${method} ${url}` } };
}

export interface FakeFlipkart {
  state: FakeState;
  calls: FakeCall[];
  contexts: number;
  disposed: number;
  restore(): void;
}

/** Swap the engine's request factory for the fake; `restore()` puts the real one back. */
export function installFakeFlipkart(state: FakeState = fakeState()): FakeFlipkart {
  const real = httpEngineDeps.newContext;
  const fake: FakeFlipkart = { state, calls: [], contexts: 0, disposed: 0, restore: () => (httpEngineDeps.newContext = real) };
  const send = async (method: string, url: string, body: unknown) => {
    fake.calls.push({ method, url, body: body === undefined ? null : JSON.parse(JSON.stringify(body)) });
    const out = answer(state, method, url, body);
    return new FakeResponse(out.status, out.body);
  };
  httpEngineDeps.newContext = (async () => {
    fake.contexts += 1;
    return {
      fetch: (url: string, opts: { method?: string; data?: unknown } = {}) => send(String(opts.method || "GET"), url, opts.data),
      get: (url: string) => send("GET", url, undefined),
      post: (url: string, opts: { data?: unknown } = {}) => send("POST", url, opts.data),
      put: (url: string, opts: { data?: unknown } = {}) => send("PUT", url, opts.data),
      delete: (url: string) => send("DELETE", url, undefined),
      head: (url: string) => send("HEAD", url, undefined),
      patch: (url: string, opts: { data?: unknown } = {}) => send("PATCH", url, opts.data),
      dispose: async () => {
        fake.disposed += 1;
      },
    };
  }) as unknown as typeof httpEngineDeps.newContext;
  return fake;
}

/** Invented session cookies: enough for the engine to open a session, nothing real. */
export const FAKE_COOKIES = [{ name: "SN", value: "invented", domain: ".flipkart.com", path: "/", secure: true, httpOnly: true, sameSite: "Lax" }];

export const FAKE_PRODUCT = "https://www.flipkart.com/invented-phone/p/itm0000000000001?pid=MOBTESTPID000001&lid=LSTMOBTESTPID000001ABCDEF&marketplace=FLIPKART";
export const FAKE_LID = "LSTMOBTESTPID000001ABCDEF";
export const FAKE_PID = "MOBTESTPID000001";
