import type { APIRequestContext } from "playwright";

/**
 * The pincode check's runtime guard: a request context that refuses any call
 * to Flipkart's pay API. The probe (httpProbe.ts) wraps its session in it, so
 * even a future change that tried to pay from the probe would throw before a
 * byte left the machine. (The probe's code path has no pay step to begin
 * with — see httpCheckoutSteps.ts; test/pincodeCannotPay.test.ts checks both.)
 *
 * Refused: any URL whose path has the payments-pay segment, or the fkpay API.
 * Allowed: the payment PAGE (pay.flipkart.com/payments?token=…), which the
 * probe reads.
 */
const PAY_CALL = /\/payments\/pay(?:[/?#]|$)|\/fkpay\//i;

export class PayCallRefused extends Error {
  constructor(url: string) {
    super(`refused: the pincode check never calls the pay API (${url.split("?")[0]})`);
    this.name = "PayCallRefused";
  }
}

export function isPayCall(url: string): boolean {
  try {
    return PAY_CALL.test(new URL(url).pathname);
  } catch {
    return PAY_CALL.test(String(url));
  }
}

const METHODS = new Set(["fetch", "get", "post", "put", "patch", "delete", "head"]);

/** The same context, with every request method refusing a pay-API URL (it rejects; nothing is sent). */
export function guardNoPay(ctx: APIRequestContext): APIRequestContext {
  return new Proxy(ctx, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver) as unknown;
      if (typeof value !== "function") return value;
      // Everything else (dispose, storageState, …) runs on the real context, as it was.
      if (typeof prop !== "string" || !METHODS.has(prop)) return (value as (...a: unknown[]) => unknown).bind(target);
      return (urlOrRequest: unknown, ...rest: unknown[]) => {
        const url = typeof urlOrRequest === "string" ? urlOrRequest : String((urlOrRequest as { url?: () => string })?.url?.() ?? "");
        if (isPayCall(url)) return Promise.reject(new PayCallRefused(url));
        return (value as (...a: unknown[]) => unknown).call(target, urlOrRequest, ...rest);
      };
    },
  });
}
