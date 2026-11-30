import { test } from "node:test";
import assert from "node:assert/strict";
import { buildPlan, domainQuotas, selectPincodes, selectProducts, type AccountRef } from "../src/services/pincodeCheckPlanner.js";
import type { PlanPincode } from "../src/models/PincodeCheck.js";

/** A seeded random, so a plan is the same every run. */
function seeded(seed = 7) {
  let s = seed;
  return () => ((s = (s * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
}

const pins = (n: number): PlanPincode[] => Array.from({ length: n }, (_, i) => ({ pincode: String(110001 + i), addressId: i + 1, label: `L${i + 1}`, city: "Invented" }));
const accounts = (domain: string, n: number): AccountRef[] => Array.from({ length: n }, (_, i) => ({ accountId: `${domain}-${i}`, email: `a${i}@${domain}`, domain }));
const pool = (sizes: Record<string, number>) => Object.fromEntries(Object.entries(sizes).map(([d, n]) => [d, accounts(d, n)]));
const products = (n: number) => Array.from({ length: n }, (_, i) => `p${i}`);

test("sampling: accountsPerDomain from each domain, fewer when a domain is small", () => {
  const plan = buildPlan({ pincodes: pins(3), productKeys: products(2), accountsByDomain: pool({ "a.in": 40, "b.in": 40, "tiny.in": 2 }), accountsPerDomain: 15, minAccountsPerPincode: 3, maxProductsPerAccount: 50, random: seeded() });
  const byDomain = (d: string) => plan.assignments.filter((a) => a.domain === d).length;
  assert.deepEqual([byDomain("a.in"), byDomain("b.in"), byDomain("tiny.in")], [15, 15, 2]);
  assert.equal(plan.assignments.length, 32);
  assert.equal(new Set(plan.assignments.map((a) => a.accountId)).size, 32, "an account is used once");
});

test("one pincode per account, every product at it; pincodes balanced and spread across domains", () => {
  const plan = buildPlan({ pincodes: pins(7), productKeys: products(4), accountsByDomain: pool({ d1: 30, d2: 30, d3: 30, d4: 30, d5: 30, d6: 30, d7: 30 }), accountsPerDomain: 15, minAccountsPerPincode: 3, maxProductsPerAccount: 50, random: seeded(3) });
  assert.equal(plan.assignments.length, 105);
  const per = new Map<string, typeof plan.assignments>();
  for (const a of plan.assignments) per.set(a.pincode, [...(per.get(a.pincode) || []), a]);
  assert.equal(per.size, 7);
  for (const [, list] of per) {
    assert.equal(list.length, 15);
    assert.ok(new Set(list.map((a) => a.domain)).size >= 5, "a pincode's accounts come from many domains (7 pincodes, 7 domains: not one domain each)");
  }
  for (const a of plan.assignments) assert.deepEqual(a.productKeys, ["p0", "p1", "p2", "p3"]);
  assert.equal(plan.probes, 105 * 4);
});

test("at least minAccountsPerPincode per pincode: domains with spare accounts give more than accountsPerDomain", () => {
  const plan = buildPlan({ pincodes: pins(10), productKeys: products(1), accountsByDomain: pool({ big: 100, small: 2 }), accountsPerDomain: 5, minAccountsPerPincode: 3, maxProductsPerAccount: 50, random: seeded() });
  assert.equal(plan.assignments.length, 30);
  const counts = new Map<string, number>();
  for (const a of plan.assignments) counts.set(a.pincode, (counts.get(a.pincode) || 0) + 1);
  for (const n of counts.values()) assert.equal(n, 3);
  assert.equal(plan.assignments.filter((a) => a.domain === "small").length, 2);
  assert.deepEqual(plan.notes, []);
});

test("not enough accounts anywhere: as even as possible, and said", () => {
  const plan = buildPlan({ pincodes: pins(4), productKeys: products(1), accountsByDomain: pool({ only: 6 }), accountsPerDomain: 15, minAccountsPerPincode: 3, maxProductsPerAccount: 50, random: seeded() });
  assert.equal(plan.assignments.length, 6);
  const counts = [...new Set(plan.assignments.map((a) => a.pincode))].map((p) => plan.assignments.filter((a) => a.pincode === p).length).sort();
  assert.deepEqual(counts, [1, 1, 2, 2]);
  assert.match(plan.notes[0], /only 6 account\(s\) free for 4 pincode/);
});

test("manual accountsPerPincode: exactly that many per pincode, mixed domains", () => {
  const plan = buildPlan({ pincodes: pins(2), productKeys: products(2), accountsByDomain: pool({ x: 10, y: 10 }), accountsPerDomain: 15, minAccountsPerPincode: 3, accountsPerPincode: 2, maxProductsPerAccount: 50, random: seeded() });
  assert.equal(plan.assignments.length, 4);
  for (const p of ["110001", "110002"]) {
    const list = plan.assignments.filter((a) => a.pincode === p);
    assert.equal(list.length, 2);
    assert.deepEqual(new Set(list.map((a) => a.domain)), new Set(["x", "y"]));
  }
});

test("maxProductsPerAccount caps the probes; a pincode's accounts together cover every product", () => {
  const plan = buildPlan({ pincodes: pins(1), productKeys: products(10), accountsByDomain: pool({ x: 3, y: 3 }), accountsPerDomain: 2, minAccountsPerPincode: 3, maxProductsPerAccount: 4, random: seeded() });
  assert.equal(plan.assignments.length, 4);
  for (const a of plan.assignments) assert.equal(a.productKeys.length, 4);
  const covered = new Set(plan.assignments.flatMap((a) => a.productKeys));
  assert.equal(covered.size, 10);
  assert.equal(plan.probes, 16);
  assert.match(plan.notes.join(" "), /at most 4 per account/);
});

test("exclusions happen before the plan: the plan uses only the candidates it is given", () => {
  const plan = buildPlan({ pincodes: pins(1), productKeys: products(1), accountsByDomain: { x: [], y: accounts("y", 1) }, accountsPerDomain: 15, minAccountsPerPincode: 1, maxProductsPerAccount: 5, random: seeded() });
  assert.deepEqual(plan.assignments.map((a) => a.accountId), ["y-0"]);
  assert.deepEqual(plan.emails, { "y-0": "a0@y" });
});

test("nothing to check", () => {
  assert.deepEqual(buildPlan({ pincodes: [], productKeys: products(2), accountsByDomain: pool({ x: 3 }), accountsPerDomain: 1, minAccountsPerPincode: 1, maxProductsPerAccount: 1 }).notes, ["no pincodes to check"]);
  assert.deepEqual(buildPlan({ pincodes: pins(1), productKeys: [], accountsByDomain: pool({ x: 3 }), accountsPerDomain: 1, minAccountsPerPincode: 1, maxProductsPerAccount: 1 }).notes, ["no products to check"]);
});

test("domainQuotas", () => {
  assert.deepEqual(domainQuotas({ a: 10, b: 1 }, 3, 0, ["a", "b"]), { a: 3, b: 1 });
  assert.deepEqual(domainQuotas({ a: 10, b: 1 }, 3, 8, ["a", "b"]), { a: 7, b: 1 });
  assert.deepEqual(domainQuotas({ a: 2, b: 1 }, 3, 8, ["a", "b"]), { a: 2, b: 1 });
});

test("phones only: watchlist category 'phone', extra links with a MOB pid; the rest skipped and counted", () => {
  const sel = selectProducts(
    [
      { _id: "aaaaaaaaaaaaaaaaaaaaaaa1", name: "Invented Phone", category: "phone", sourceUrl: "https://www.flipkart.com/x/p/itm1?pid=MOBINVENTED00001&lid=LSTMOBINVENTED00001AAAAAA" },
      { _id: "aaaaaaaaaaaaaaaaaaaaaaa2", name: "Invented Laptop", category: "laptop", sourceUrl: "https://www.flipkart.com/x/p/itm2?pid=COMINVENTED00001" },
      { _id: "aaaaaaaaaaaaaaaaaaaaaaa3", name: "Invented Watch", category: "watch", lastUrl: "https://www.flipkart.com/x/p/itm3?pid=SMWINVENTED00001" },
      { _id: "aaaaaaaaaaaaaaaaaaaaaaa4", name: "Phone without link", category: "Phone", sourceUrl: "" },
      { _id: "aaaaaaaaaaaaaaaaaaaaaaa5", name: "Phone via lastUrl", category: "phone", sourceUrl: "", lastUrl: "https://www.flipkart.com/y/p/itm5?pid=MOBINVENTED00005" },
    ],
    [
      "https://www.flipkart.com/z/p/itm6?pid=MOBINVENTED00006&lid=LSTMOBINVENTED00006BBBBBB",
      "https://www.flipkart.com/z/p/itm7?pid=ACCINVENTED00007",
      "https://www.flipkart.com/z/p/itm1?pid=MOBINVENTED00001",
      "https://example.com/p?pid=MOBINVENTED00009",
      "https://www.flipkart.com/no-pid/p/itm8",
    ]
  );
  assert.deepEqual(sel.products.map((p) => [p.key, p.pid]), [
    ["aaaaaaaaaaaaaaaaaaaaaaa1", "MOBINVENTED00001"],
    ["aaaaaaaaaaaaaaaaaaaaaaa5", "MOBINVENTED00005"],
    ["link:MOBINVENTED00006", "MOBINVENTED00006"],
  ]);
  // laptop, watch, the ACC link and the link with no pid: 4 not phones. The duplicate MOB link is dropped quietly; example.com is not a Flipkart link.
  assert.equal(sel.skippedNotPhone, 4);
  assert.equal(sel.notes.filter((n) => n.startsWith("not a phone — skipped")).length, 4);
  assert.ok(sel.notes.some((n) => /no Flipkart link — skipped: Phone without link/.test(n)));
  assert.ok(sel.notes.some((n) => /not a Flipkart link/.test(n)));
});

test("pincodes: one address per pincode, the first ticked wins; bad pincodes skipped", () => {
  const out = selectPincodes(
    [
      { id: 1, pincode: "800001", label: "Patna", city: "Patna" },
      { id: 2, pincode: "800001", label: "Patna 2", city: "Patna" },
      { id: 3, pincode: "012345", label: "Bad", city: "X" },
      { id: 4, pincode: "600102", label: "Chennai", city: "Chennai" },
    ],
    [2, 1, 3, 4, 9]
  );
  assert.deepEqual(out.pincodes.map((p) => [p.pincode, p.addressId]), [["800001", 2], ["600102", 4]]);
  assert.equal(out.notes.length, 3);
});
