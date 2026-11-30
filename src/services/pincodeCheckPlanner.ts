import { createHash } from "node:crypto";
import mongoose, { Types } from "mongoose";
import { getRedis } from "../lib/redis.js";
import type { PlanPincode, PlanProduct, RunAssignment } from "../models/PincodeCheck.js";
import { PlatformId } from "../models/PlatformId.js";

/**
 * Who checks what in a pincode check run.
 *
 *   products   the ticked watchlist products (scrape_products `sourceUrl ||
 *              lastUrl`) and the extra links — PHONES ONLY (owner, 2026-11-30):
 *              a watchlist product must have category "phone", an extra link a
 *              pid starting "MOB" (Flipkart's mobile pids). Anything else is
 *              left out and counted (`plan.skippedNotPhone`).
 *   pincodes   the ticked addresses, one per pincode (the first ticked wins
 *              when two share a pincode).
 *   accounts   a fresh random sample of logged-in accounts with a saved
 *              session, `accountsPerDomain` per domain, leaving out accounts
 *              with a queued/running checkout job, used by an order in the
 *              last 6 h, or locked (account:lock). When that sample is too
 *              small for `minAccountsPerPincode` × pincodes, domains with
 *              accounts to spare give more. A manual run with
 *              `accountsPerPincode` takes exactly that many per pincode.
 *   the split  each account gets ONE pincode (its address is set once) and
 *              checks every product at it, at most `maxProductsPerAccount`;
 *              when the cap is below the product count, the accounts of a
 *              pincode start at different products so together they cover
 *              all. Accounts go to the pincode with the fewest so far, and
 *              among those the one with the fewest of the account's domain,
 *              so each pincode is spread across domains.
 *
 * buildPlan is pure (tests: test/pincodeCheckPlanner.test.ts); the loaders
 * read Mongo (and the Redis account locks).
 */

export interface AccountRef {
  accountId: string;
  /** Kept in memory for the lock and the busy check — never written to a run or a result. */
  email: string;
  domain: string;
}

export interface PlanInput {
  pincodes: PlanPincode[];
  productKeys: string[];
  /** Candidates per domain, already random-ordered and with busy accounts removed. */
  accountsByDomain: Record<string, AccountRef[]>;
  accountsPerDomain: number;
  minAccountsPerPincode: number;
  /** Manual "Run now": exactly this many accounts per pincode (overrides the per-domain sample). */
  accountsPerPincode?: number | null;
  maxProductsPerAccount: number;
  /** For tests: the domain order to interleave in (default: shuffled). */
  random?: () => number;
}

export interface PlanOutput {
  assignments: Array<Pick<RunAssignment, "accountId" | "domain" | "pincode" | "addressId" | "productKeys">>;
  /** The e-mails of the assigned accounts, by account id — in memory only, for the caller's own use. */
  emails: Record<string, string>;
  probes: number;
  notes: string[];
}

function shuffle<T>(list: T[], random: () => number): T[] {
  const out = [...list];
  for (let i = out.length - 1; i > 0; i--) {
    const j = Math.floor(random() * (i + 1));
    [out[i], out[j]] = [out[j], out[i]];
  }
  return out;
}

/** How many accounts each domain gives: the per-domain number, raised round-robin where accounts spare until the target is met. */
export function domainQuotas(available: Record<string, number>, perDomain: number, target: number, order: string[]): Record<string, number> {
  const quota: Record<string, number> = {};
  for (const d of order) quota[d] = Math.min(Math.max(0, perDomain), available[d] || 0);
  let total = Object.values(quota).reduce((a, b) => a + b, 0);
  while (total < target) {
    let grew = false;
    for (const d of order) {
      if (total >= target) break;
      if (quota[d] < (available[d] || 0)) {
        quota[d] += 1;
        total += 1;
        grew = true;
      }
    }
    if (!grew) break;
  }
  return quota;
}

export function buildPlan(input: PlanInput): PlanOutput {
  const random = input.random || Math.random;
  const notes: string[] = [];
  const P = input.pincodes.length;
  const N = input.productKeys.length;
  if (!P || !N) return { assignments: [], emails: {}, probes: 0, notes: [!N ? "no products to check" : "no pincodes to check"] };
  const domains = shuffle(Object.keys(input.accountsByDomain).filter((d) => input.accountsByDomain[d].length), random);
  const available = Object.fromEntries(domains.map((d) => [d, input.accountsByDomain[d].length]));
  const minPer = Math.max(1, Math.floor(input.minAccountsPerPincode || 1));
  const manualK = input.accountsPerPincode && input.accountsPerPincode > 0 ? Math.floor(input.accountsPerPincode) : null;

  // How many from each domain.
  let quota: Record<string, number>;
  if (manualK) {
    quota = domainQuotas(available, 0, P * manualK, domains);
  } else {
    quota = domainQuotas(available, input.accountsPerDomain, P * minPer, domains);
  }
  // Interleave the domains: d1, d2, d3, d1, d2, … so the assignment below sees them mixed.
  const queues = Object.fromEntries(domains.map((d) => [d, input.accountsByDomain[d].slice(0, quota[d])]));
  const picked: AccountRef[] = [];
  for (let round = 0; picked.length < Object.values(quota).reduce((a, b) => a + b, 0); round++) {
    let any = false;
    for (const d of domains) {
      const a = queues[d][round];
      if (a) {
        picked.push(a);
        any = true;
      }
    }
    if (!any) break;
  }
  const accounts = manualK ? picked.slice(0, P * manualK) : picked;
  if (accounts.length < P * (manualK || minPer)) notes.push(`only ${accounts.length} account(s) free for ${P} pincode(s) — fewer than ${manualK || minPer} per pincode`);

  // One pincode per account: the emptiest pincode, then the one with the fewest of this account's domain.
  const perPin = new Array(P).fill(0);
  const perPinDomain: Array<Record<string, number>> = Array.from({ length: P }, () => ({}));
  const assignments: PlanOutput["assignments"] = [];
  const emails: Record<string, string> = {};
  const cap = Math.max(1, Math.floor(input.maxProductsPerAccount || N));
  for (const a of accounts) {
    let best = 0;
    for (let p = 1; p < P; p++) {
      if (perPin[p] < perPin[best] || (perPin[p] === perPin[best] && (perPinDomain[p][a.domain] || 0) < (perPinDomain[best][a.domain] || 0))) best = p;
    }
    const nth = perPin[best];
    perPin[best] += 1;
    perPinDomain[best][a.domain] = (perPinDomain[best][a.domain] || 0) + 1;
    // Products: all of them, or `cap` of them starting where the pincode's previous account stopped.
    const productKeys = N <= cap ? [...input.productKeys] : Array.from({ length: cap }, (_, t) => input.productKeys[(nth * cap + t) % N]);
    const pin = input.pincodes[best];
    assignments.push({ accountId: a.accountId, domain: a.domain, pincode: pin.pincode, addressId: pin.addressId, productKeys });
    emails[a.accountId] = a.email;
  }
  if (N > cap) notes.push(`${N} products, at most ${cap} per account — the accounts of a pincode share them`);
  return { assignments, emails, probes: assignments.reduce((n, a) => n + a.productKeys.length, 0), notes };
}

// ── products and pincodes ──────────────────────────────────────────────────

type Doc = Record<string, unknown>;

const pidOf = (url: string) => {
  try {
    return String(new URL(url).searchParams.get("pid") || "").toUpperCase();
  } catch {
    return "";
  }
};

/** A Flipkart product link, or "" when it is not one. */
function flipkartLink(raw: unknown): string {
  const s = String(raw || "").trim();
  try {
    const u = new URL(s);
    return /(^|\.)flipkart\.com$/i.test(u.hostname) && u.protocol === "https:" ? u.toString() : "";
  } catch {
    return "";
  }
}

/** A phone, for the pincode check: a watchlist product of category "phone"; a link whose pid is a mobile pid ("MOB…"). */
export const isPhoneProduct = (category: unknown) => String(category || "").trim().toLowerCase() === "phone";
export const isPhonePid = (pid: string) => /^MOB[A-Z0-9]{6,}$/i.test(pid);

export interface ProductSelection {
  products: PlanProduct[];
  skippedNotPhone: number;
  notes: string[];
}

/** Pure: the plan's products from the watchlist rows asked for and the extra links — phones only, de-duplicated by pid. */
export function selectProducts(rows: Array<{ _id: unknown; name?: unknown; category?: unknown; sourceUrl?: unknown; lastUrl?: unknown }>, extraLinks: unknown[]): ProductSelection {
  const products: PlanProduct[] = [];
  const notes: string[] = [];
  const pids = new Set<string>();
  let skippedNotPhone = 0;
  for (const row of rows) {
    if (!isPhoneProduct(row.category)) {
      skippedNotPhone += 1;
      notes.push(`not a phone — skipped: ${String(row.name || row._id).slice(0, 80)}`);
      continue;
    }
    const url = flipkartLink(row.sourceUrl) || flipkartLink(row.lastUrl);
    if (!url) {
      notes.push(`no Flipkart link — skipped: ${String(row.name || row._id).slice(0, 80)}`);
      continue;
    }
    const pid = pidOf(url);
    if (pid && pids.has(pid)) continue;
    if (pid) pids.add(pid);
    products.push({ key: String(row._id), url, pid, title: String(row.name || "").trim() });
  }
  for (const raw of extraLinks || []) {
    const url = flipkartLink(raw);
    if (!url) {
      notes.push(`not a Flipkart link — skipped: ${String(raw).slice(0, 80)}`);
      continue;
    }
    const pid = pidOf(url);
    if (!isPhonePid(pid)) {
      skippedNotPhone += 1;
      notes.push(`not a phone — skipped: ${pid || url.slice(0, 80)}`);
      continue;
    }
    if (pids.has(pid)) continue;
    pids.add(pid);
    products.push({ key: `link:${pid || createHash("sha1").update(url).digest("hex").slice(0, 12)}`, url, pid, title: "" });
  }
  return { products, skippedNotPhone, notes };
}

const db = () => {
  const d = mongoose.connection.db;
  if (!d) throw new Error("not connected to Mongo");
  return d;
};

const oid = (v: unknown) => (v instanceof Types.ObjectId ? v : Types.ObjectId.isValid(String(v)) ? new Types.ObjectId(String(v)) : null);

export async function loadProducts(userId: Types.ObjectId, productIds: unknown[], extraLinks: unknown[]): Promise<ProductSelection> {
  const ids = (productIds || []).map(oid).filter((x): x is Types.ObjectId => Boolean(x));
  const rows = ids.length ? await db().collection("scrape_products").find({ userId, _id: { $in: ids } }, { projection: { name: 1, category: 1, sourceUrl: 1, lastUrl: 1 } }).toArray() : [];
  // Keep the ticked order.
  const order = new Map(ids.map((id, i) => [String(id), i]));
  rows.sort((a, b) => (order.get(String(a._id)) ?? 0) - (order.get(String(b._id)) ?? 0));
  const sel = selectProducts(rows as Doc[] as Array<{ _id: unknown }>, extraLinks);
  const missing = ids.length - rows.length;
  if (missing > 0) sel.notes.push(`${missing} ticked product(s) are no longer in the watchlist`);
  return sel;
}

/** Pure: one address per pincode, in the ticked order. */
export function selectPincodes(rows: Array<{ id?: unknown; pincode?: unknown; label?: unknown; city?: unknown }>, addressIds: number[]): { pincodes: PlanPincode[]; notes: string[] } {
  const notes: string[] = [];
  const byId = new Map(rows.map((r) => [Number(r.id), r]));
  const pincodes: PlanPincode[] = [];
  for (const id of addressIds) {
    const r = byId.get(Number(id));
    if (!r) {
      notes.push(`address ${id} is no longer in the address book`);
      continue;
    }
    const pin = String(r.pincode || "").replace(/\D/g, "");
    if (!/^[1-9]\d{5}$/.test(pin)) {
      notes.push(`address ${id} has no valid pincode — skipped`);
      continue;
    }
    if (pincodes.some((p) => p.pincode === pin)) {
      notes.push(`address ${id} repeats pincode ${pin} — the first ticked address is used`);
      continue;
    }
    pincodes.push({ pincode: pin, addressId: Number(r.id), label: String(r.label || ""), city: String(r.city || "") });
  }
  return { pincodes, notes };
}

export async function loadPincodes(userId: Types.ObjectId, addressIds: unknown[]): Promise<{ pincodes: PlanPincode[]; notes: string[] }> {
  const ids = (addressIds || []).map(Number).filter((n) => Number.isInteger(n));
  const rows = ids.length ? await db().collection("addresses").find({ userId, id: { $in: ids } }, { projection: { id: 1, pincode: 1, label: 1, city: 1 } }).toArray() : [];
  return selectPincodes(rows as Doc[], ids);
}

// ── accounts ───────────────────────────────────────────────────────────────

/** An order in the last 6 h makes an account busy for the check. */
export const RECENT_ORDER_MS = 6 * 60 * 60_000;

/** E-mails that must not be sampled: a queued/running checkout job (any machine), or an order attempt in the last 6 h. */
export async function busyEmails(userId: Types.ObjectId, now = new Date()): Promise<Set<string>> {
  const since = new Date(now.getTime() - RECENT_ORDER_MS);
  const emails = await db()
    .collection("tradeflowjobs")
    .distinct("email", { userId: String(userId), $or: [{ status: { $in: ["queued", "running"] } }, { startedAt: { $gte: since } }, { createdAt: { $gte: since } }] });
  return new Set(emails.map((e) => String(e).toLowerCase()));
}

/** Which of these e-mails hold an account lock right now (Redis; an unreachable Redis locks nothing here — the job checks again). */
export async function lockedEmails(emails: string[]): Promise<Set<string>> {
  if (!emails.length) return new Set();
  try {
    const keys = emails.map((e) => `account:lock:${e.toLowerCase()}`);
    const vals = await getRedis().mget(...keys);
    return new Set(emails.filter((_, i) => vals[i] != null).map((e) => e.toLowerCase()));
  } catch {
    return new Set();
  }
}

/**
 * Random logged-in accounts with a saved session, per domain — enough for the
 * plan (`want` per domain), busy and locked ones removed. Random-ordered.
 */
export async function sampleAccounts(userId: Types.ObjectId, want: number, opts: { busy?: Set<string>; locked?: (emails: string[]) => Promise<Set<string>> } = {}): Promise<Record<string, AccountRef[]>> {
  const match = { userId, platform: "flipkart", status: "logged_in", sessionSavedAt: { $ne: null } };
  const domains = (await PlatformId.distinct("domain", match)).map(String).filter(Boolean);
  const busy = opts.busy || (await busyEmails(userId));
  const out: Record<string, AccountRef[]> = {};
  for (const domain of domains) {
    const rows = await PlatformId.aggregate<{ _id: Types.ObjectId; email: string }>([{ $match: { ...match, domain } }, { $sample: { size: Math.max(1, want * 2 + 5) } }, { $project: { email: 1 } }]);
    const free = rows.filter((r) => !busy.has(String(r.email).toLowerCase()));
    const locked = await (opts.locked || lockedEmails)(free.map((r) => String(r.email)));
    out[domain] = free.filter((r) => !locked.has(String(r.email).toLowerCase())).map((r) => ({ accountId: String(r._id), email: String(r.email).toLowerCase(), domain }));
  }
  return out;
}
