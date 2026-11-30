import mongoose, { Schema, type Types } from "mongoose";

/**
 * The pincode price check's collections (the build contract, dashboard
 * docs/pincode-price-check-plan.md section 10):
 *
 *   pincode_check_settings  the dashboard writes it; Trade Flow only reads it
 *   pincode_check_runs      Trade Flow writes it; the dashboard reads it and sets only telegram.*
 *   pincode_check_results   Trade Flow writes it; TTL 30 days on `at`
 *
 * No model here creates a collection or an index by being imported:
 * ensurePincodeCheckIndexes (services/pincodeCheckRuns.ts) builds the runs'
 * and the results' indexes when the worker starts the check.
 */

export type PincodeCheckMode = "nightly" | "hourly";

export interface IPincodeCheckSettings {
  userId: Types.ObjectId;
  enabled?: boolean;
  mode?: PincodeCheckMode;
  nightlyAt?: string;
  stopAt?: string;
  hourlyMaxMinutes?: number;
  productIds?: Types.ObjectId[];
  extraLinks?: string[];
  addressIds?: number[];
  accountsPerDomain?: number;
  minAccountsPerPincode?: number;
  parallel?: number;
  maxProductsPerAccount?: number;
  telegramEnabled?: boolean;
  version?: number;
  changedBy?: string;
  changedAt?: Date | null;
}

const SettingsSchema = new Schema<IPincodeCheckSettings>({ userId: { type: Schema.Types.ObjectId, required: true } }, { strict: false, collection: "pincode_check_settings", autoCreate: false, autoIndex: false });
export const PincodeCheckSettings = mongoose.model<IPincodeCheckSettings>("PincodeCheckSettings", SettingsSchema);

export const RUN_STATUSES = ["queued", "running", "paused", "finished", "stopped", "failed"] as const;
export type PincodeRunStatus = (typeof RUN_STATUSES)[number];
export const OPEN_RUN_STATUSES: readonly PincodeRunStatus[] = ["queued", "running", "paused"];

export const PROBE_OUTCOMES = ["ok", "not_deliverable", "address_refused", "out_of_stock", "session_dead", "error"] as const;
export type PincodeProbeOutcome = (typeof PROBE_OUTCOMES)[number];

export interface PlanProduct {
  /** watchlist product: its scrape_products _id (hex); extra link: "link:<PID>". */
  key: string;
  url: string;
  pid: string;
  title: string;
}

export interface PlanPincode {
  pincode: string;
  addressId: number;
  label: string;
  city: string;
}

export interface RunCounts {
  planned: number;
  done: number;
  ok: number;
  notDeliverable: number;
  addressRefused: number;
  outOfStock: number;
  sessionDead: number;
  error: number;
  notChecked: number;
}

export const EMPTY_COUNTS: RunCounts = { planned: 0, done: 0, ok: 0, notDeliverable: 0, addressRefused: 0, outOfStock: 0, sessionDead: 0, error: 0, notChecked: 0 };

/** The counter of each outcome on the run. */
export const OUTCOME_COUNTER: Record<PincodeProbeOutcome, keyof RunCounts> = {
  ok: "ok",
  not_deliverable: "notDeliverable",
  address_refused: "addressRefused",
  out_of_stock: "outOfStock",
  session_dead: "sessionDead",
  error: "error",
};

/**
 * One account's share of a run (Trade Flow's own field, not in the contract):
 * the account (its platformids _id only — never an e-mail), the pincode it
 * checks, the products, and how far it got. `next` is the index of the next
 * product to probe; a worker that restarts carries on from it.
 */
export interface RunAssignment {
  accountId: string;
  domain: string;
  pincode: string;
  addressId: number;
  productKeys: string[];
  next: number;
  state: "pending" | "running" | "done";
  /** The probe in flight: written BEFORE Flipkart is called, so an account is always known. */
  current: { productKey: string; at: Date } | null;
  /** Why the account stopped early ("account busy", "session not usable", …). */
  note: string;
  startedAt: Date | null;
  finishedAt: Date | null;
}

export interface IPincodeCheckRun {
  _id: Types.ObjectId;
  userId: Types.ObjectId;
  trigger: "schedule" | "manual";
  by: string;
  systemId: string;
  host: string;
  status: PincodeRunStatus;
  createdAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
  deadlineAt: Date | null;
  stopReason: string;
  plan: { products: PlanProduct[]; pincodes: PlanPincode[]; accounts: number; probes: number; skippedNotPhone: number; notes: string[] };
  counts: RunCounts;
  error: string;
  telegram?: { postedAt?: Date | null; messageId?: unknown; error?: string };
  // ── Trade Flow's own ──
  /** The workspace id while the run is open, unset once it closes: a unique sparse index makes one open run per workspace. */
  openKey?: string;
  /** What the run was planned with (settings at its creation, the manual subset applied). */
  options: { accountsPerDomain: number; minAccountsPerPincode: number; parallel: number; maxProductsPerAccount: number; accountsPerPincode: number | null; mode: PincodeCheckMode };
  assignments: RunAssignment[];
  stopRequestedAt: Date | null;
  stopRequestedBy: string;
  /** The schedule claim this run was started under (the lease follows it). */
  schedule: { name: string; token: string; slotAt: Date | null } | null;
  /** Why a queued run is waiting, or a paused one paused ("an order batch is running on this machine"). */
  waitingFor: string;
  heartbeatAt: Date | null;
  updatedAt: Date;
}

const RunSchema = new Schema<IPincodeCheckRun>(
  {
    userId: { type: Schema.Types.ObjectId, required: true },
    trigger: { type: String, enum: ["schedule", "manual"], required: true },
    by: { type: String, default: "" },
    systemId: { type: String, default: "" },
    host: { type: String, default: "" },
    status: { type: String, enum: RUN_STATUSES, default: "queued" },
    startedAt: { type: Date, default: null },
    finishedAt: { type: Date, default: null },
    deadlineAt: { type: Date, default: null },
    stopReason: { type: String, default: "" },
    plan: { type: Schema.Types.Mixed, default: () => ({ products: [], pincodes: [], accounts: 0, probes: 0, skippedNotPhone: 0, notes: [] }) },
    counts: { type: Schema.Types.Mixed, default: () => ({ ...EMPTY_COUNTS }) },
    error: { type: String, default: "" },
    telegram: { type: Schema.Types.Mixed, default: () => ({ postedAt: null, messageId: null, error: "" }) },
    openKey: { type: String },
    options: { type: Schema.Types.Mixed, default: () => ({}) },
    assignments: { type: Schema.Types.Mixed, default: () => [] },
    stopRequestedAt: { type: Date, default: null },
    stopRequestedBy: { type: String, default: "" },
    schedule: { type: Schema.Types.Mixed, default: null },
    waitingFor: { type: String, default: "" },
    heartbeatAt: { type: Date, default: null },
  },
  { timestamps: true, strict: false, minimize: false, collection: "pincode_check_runs", autoCreate: false, autoIndex: false }
);
RunSchema.index({ userId: 1, createdAt: -1 });
RunSchema.index({ systemId: 1, status: 1 });
RunSchema.index({ openKey: 1 }, { unique: true, sparse: true });
export const PincodeCheckRun = mongoose.model<IPincodeCheckRun>("PincodeCheckRun", RunSchema);

export interface IPincodeCheckResult {
  runId: Types.ObjectId;
  userId: Types.ObjectId;
  productKey: string;
  productUrl: string;
  pid: string;
  title: string;
  pincode: string;
  addressId: number;
  addressLabel: string;
  accountId: Types.ObjectId;
  domain: string;
  outcome: PincodeProbeOutcome;
  reason: string;
  payable: number | null;
  sellingPrice: number | null;
  fees: Array<{ label: string; amount: number }>;
  discount: number | null;
  codAvailable: boolean | null;
  codFee: number | null;
  deliveryDays: number | null;
  deliveryText: string;
  seller: string;
  ms: number;
  at: Date;
  // ── Trade Flow's own (extra, outside the contract) ──
  codReason?: string;
  checkoutTotal?: number | null;
  cartCleaned?: boolean | null;
}

/** 30 days, the contract's history. */
export const RESULT_TTL_SEC = 30 * 24 * 3600;

const ResultSchema = new Schema<IPincodeCheckResult>(
  {
    runId: { type: Schema.Types.ObjectId, required: true },
    userId: { type: Schema.Types.ObjectId, required: true },
    productKey: { type: String, required: true },
    productUrl: { type: String, default: "" },
    pid: { type: String, default: "" },
    title: { type: String, default: "" },
    pincode: { type: String, required: true },
    addressId: { type: Number, default: null },
    addressLabel: { type: String, default: "" },
    accountId: { type: Schema.Types.ObjectId, required: true },
    domain: { type: String, default: "" },
    outcome: { type: String, enum: PROBE_OUTCOMES, required: true },
    reason: { type: String, default: "" },
    payable: { type: Number, default: null },
    sellingPrice: { type: Number, default: null },
    fees: { type: [{ label: String, amount: Number, _id: false }], default: [] },
    discount: { type: Number, default: null },
    codAvailable: { type: Boolean, default: null },
    codFee: { type: Number, default: null },
    deliveryDays: { type: Number, default: null },
    deliveryText: { type: String, default: "" },
    seller: { type: String, default: "" },
    ms: { type: Number, default: 0 },
    at: { type: Date, required: true },
    codReason: { type: String, default: "" },
    checkoutTotal: { type: Number, default: null },
    cartCleaned: { type: Boolean, default: null },
  },
  { versionKey: false, collection: "pincode_check_results", autoCreate: false, autoIndex: false }
);
ResultSchema.index({ runId: 1 });
ResultSchema.index({ userId: 1, at: -1 });
ResultSchema.index({ runId: 1, productKey: 1, pincode: 1 });
ResultSchema.index({ at: 1 }, { expireAfterSeconds: RESULT_TTL_SEC });
export const PincodeCheckResult = mongoose.model<IPincodeCheckResult>("PincodeCheckResult", ResultSchema);
