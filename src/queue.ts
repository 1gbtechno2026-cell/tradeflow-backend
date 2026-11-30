import { Queue, Worker, type Job, type JobsOptions } from "bullmq";
import { config } from "./config.js";
import { JOB_CLASSES, jobClassFor, type JobClass } from "./services/jobClass.js";
import type { CheckoutJobData } from "./types.js";

/**
 * One queue per concurrency class (see jobClass.ts), named `checkout-<class>`.
 * A worker process subscribes to the classes it is configured for, each with
 * its own concurrency, so a shortage of handsets for `otp-phone` never holds
 * up `card` or `cod`, and each class can be scaled to its own cap.
 *
 * The original single queue, `checkout`, is still drained (as the "legacy"
 * name) so jobs queued before this split are not stranded.
 */
export const LEGACY_QUEUE = "checkout";

/** BullMQ forbids ":" in a queue name (it is its own key separator). */
export function queueNameFor(cls: JobClass): string {
  return `checkout-${cls}`;
}

function redisConnection() {
  const u = new URL(config.redisUrl);
  return {
    host: u.hostname,
    port: Number(u.port || 6376),
    password: u.password || undefined,
    maxRetriesPerRequest: null as null,
  };
}

/** Read-only handle on any queue by name, for depth metrics (services/queueMetrics.ts). */
const metricQueues = new Map<string, Queue>();
export function metricsQueue(name: string): Queue {
  let q = metricQueues.get(name);
  if (!q) {
    q = new Queue(name, { connection: redisConnection() });
    metricQueues.set(name, q);
  }
  return q;
}

const queues = new Map<string, Queue<CheckoutJobData>>();

function queueByName(name: string): Queue<CheckoutJobData> {
  let q = queues.get(name);
  if (!q) {
    q = new Queue<CheckoutJobData>(name, {
      connection: redisConnection(),
      defaultJobOptions: {
        attempts: 1,
        // Dropped the moment the job settles: every status, log line, failure
        // code and result lives on the CheckoutJob document in Mongo, not here.
        removeOnComplete: true,
        removeOnFail: true,
      } satisfies JobsOptions,
    });
    queues.set(name, q);
  }
  return q;
}

export function getCheckoutQueue(cls: JobClass): Queue<CheckoutJobData> {
  return queueByName(queueNameFor(cls));
}

/**
 * The HTTP checkout engine's queue. COD jobs submitted as "High Speed" go here
 * instead of checkout-cod: no Chrome per job, so its concurrency is tens per
 * process (HTTP_CHECKOUT_CONCURRENCY), not the RAM-bound 1–8 of the Chrome
 * queues. A job that the engine hands back ("fallback") still runs Chrome in
 * the same process, capped by HTTP_FALLBACK_CHROME_MAX (checkoutRunner.ts).
 */
export const HTTP_QUEUE = "checkout-http";

export function getHttpCheckoutQueue(): Queue<CheckoutJobData> {
  return queueByName(HTTP_QUEUE);
}

/** Which queue a checkout payload belongs on — class queue, or the HTTP one. */
export function checkoutQueueFor(data: CheckoutJobData): Queue<CheckoutJobData> {
  return data.executionVersion === "high_speed" && jobClassFor(data) === "cod" ? getHttpCheckoutQueue() : getCheckoutQueue(jobClassFor(data));
}

/** Waiting + delayed + active counts per class — the gauges the Orders tab shows. */
export async function queueDepths(): Promise<Record<string, { waiting: number; delayed: number; active: number }>> {
  const out: Record<string, { waiting: number; delayed: number; active: number }> = {};
  for (const cls of JOB_CLASSES) {
    const q = getCheckoutQueue(cls);
    const [waiting, delayed, active] = await Promise.all([q.getWaitingCount(), q.getDelayedCount(), q.getActiveCount()]);
    out[cls] = { waiting, delayed, active };
  }
  {
    const q = getHttpCheckoutQueue();
    const [waiting, delayed, active] = await Promise.all([q.getWaitingCount(), q.getDelayedCount(), q.getActiveCount()]);
    out.http = { waiting, delayed, active };
  }
  return out;
}

export function createCheckoutWorker(
  queueName: string,
  concurrency: number,
  processor: (data: CheckoutJobData) => Promise<void>
) {
  return new Worker<CheckoutJobData>(
    queueName,
    async (job) => {
      await processor(job.data);
    },
    {
      connection: redisConnection(),
      concurrency: Math.max(1, concurrency),
      lockDuration: 10 * 60 * 1000,
      stalledInterval: 60 * 1000,
      maxStalledCount: 2,
    }
  );
}

// ── Order cancellation ─────────────────────────────────────────────────────
// One job per (cancel request, account): every unit the request holds for that
// account is cancelled in one browser, one after another. Different accounts are
// separate jobs, so they run in parallel up to the worker's cancel concurrency.

export const CANCEL_QUEUE = "order-cancel";

export interface CancelJobData {
  requestId: string;
  email: string;
}

let cancelQueue: Queue<CancelJobData> | null = null;

export function getCancelQueue(): Queue<CancelJobData> {
  if (!cancelQueue) {
    cancelQueue = new Queue<CancelJobData>(CANCEL_QUEUE, {
      connection: redisConnection(),
      defaultJobOptions: { attempts: 1, removeOnComplete: true, removeOnFail: true } satisfies JobsOptions,
    });
  }
  return cancelQueue;
}

export function createCancelWorker(
  concurrency: number,
  processor: (job: Job<CancelJobData>, token: string | undefined) => Promise<void>
) {
  return new Worker<CancelJobData>(CANCEL_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: 10 * 60 * 1000,
    stalledInterval: 60 * 1000,
    maxStalledCount: 1,
  });
}

// ── Order reschedule ───────────────────────────────────────────────────────
// One job per (reschedule request, account): every unit the request holds for
// that account has its "Change Date" driven in one browser (services/orderReschedule.ts).

export const RESCHEDULE_QUEUE = "order-reschedule";

export interface RescheduleJobData {
  requestId: string;
  email: string;
}

let rescheduleQueue: Queue<RescheduleJobData> | null = null;

export function getRescheduleQueue(): Queue<RescheduleJobData> {
  if (!rescheduleQueue) {
    rescheduleQueue = new Queue<RescheduleJobData>(RESCHEDULE_QUEUE, {
      connection: redisConnection(),
      defaultJobOptions: { attempts: 1, removeOnComplete: true, removeOnFail: true } satisfies JobsOptions,
    });
  }
  return rescheduleQueue;
}

export function createRescheduleWorker(concurrency: number, processor: (job: Job<RescheduleJobData>, token: string | undefined) => Promise<void>) {
  return new Worker<RescheduleJobData>(RESCHEDULE_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: 10 * 60 * 1000,
    stalledInterval: 60 * 1000,
    maxStalledCount: 1,
  });
}

// ── Order sync ─────────────────────────────────────────────────────────────
// After a checkout ends, its order goes into Order Units without anyone running
// a fetch (services/orderSync.ts). One job per checkout job, keyed by its id, so
// a second enqueue of the same attempt is a no-op. Retries back off from 30s;
// the sweep (every SYNC_SWEEP_MS) re-queues anything the queue lost.

export const SYNC_QUEUE = "order-sync";

export interface SyncJobData {
  checkoutJobId: string;
}

let syncQueue: Queue<SyncJobData> | null = null;

export function getSyncQueue(): Queue<SyncJobData> {
  if (!syncQueue) {
    syncQueue = new Queue<SyncJobData>(SYNC_QUEUE, {
      connection: redisConnection(),
      defaultJobOptions: {
        attempts: 6,
        backoff: { type: "exponential", delay: 30_000 },
        removeOnComplete: true,
        // Kept a week for inspection; the outcome itself is on the CheckoutJob.
        removeOnFail: { age: 7 * 24 * 3600 },
      } satisfies JobsOptions,
    });
  }
  return syncQueue;
}

export function createSyncWorker(
  concurrency: number,
  processor: (job: Job<SyncJobData>, token: string | undefined) => Promise<void>
) {
  return new Worker<SyncJobData>(SYNC_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: 2 * 60 * 1000,
    stalledInterval: 60 * 1000,
    maxStalledCount: 2,
  });
}

// ── Order update ───────────────────────────────────────────────────────────
// "Update Order Units" (services/orderUpdateQueue.ts): one job per (update
// request, account), accounts in parallel up to the worker's update windows.
// The two schedules — every 6 h for all active units, every 2 h for units Out
// for delivery — are BullMQ job schedulers on this same queue (name "sweep").

export const UPDATE_QUEUE = "order-update";

export interface UpdateJobData {
  requestId: string;
  email: string;
  /** Scheduler ticks: "active" (6 h, every active unit) or "ofd" (2 h, Out for delivery). */
  sweep?: "active" | "ofd";
}

let updateQueue: Queue<UpdateJobData> | null = null;

export function getUpdateQueue(): Queue<UpdateJobData> {
  if (!updateQueue) {
    updateQueue = new Queue<UpdateJobData>(UPDATE_QUEUE, {
      connection: redisConnection(),
      defaultJobOptions: { attempts: 1, removeOnComplete: true, removeOnFail: true } satisfies JobsOptions,
    });
  }
  return updateQueue;
}

export function createUpdateWorker(
  concurrency: number,
  processor: (job: Job<UpdateJobData>, token: string | undefined) => Promise<void>
) {
  return new Worker<UpdateJobData>(UPDATE_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: 10 * 60 * 1000,
    stalledInterval: 60 * 1000,
    maxStalledCount: 1,
  });
}

// ── Order invoice ──────────────────────────────────────────────────────────
// Time-settled invoice capture (services/invoiceSweep.ts): a periodic "sweep"
// job captures delivered orders with no invoice and re-captures + settles those
// past the settle window. The sweep pools accounts internally, so this queue
// runs one job at a time (concurrency 1) — the dev single-lock.

export const INVOICE_QUEUE = "order-invoice";

export interface InvoiceJobData {
  /** "scheduled" (the cron) or "manual" (the Invoices button). */
  sweep?: "scheduled" | "manual";
  by?: string;
}

let invoiceQueue: Queue<InvoiceJobData> | null = null;

export function getInvoiceQueue(): Queue<InvoiceJobData> {
  if (!invoiceQueue) {
    invoiceQueue = new Queue<InvoiceJobData>(INVOICE_QUEUE, {
      connection: redisConnection(),
      defaultJobOptions: { attempts: 1, removeOnComplete: true, removeOnFail: true } satisfies JobsOptions,
    });
  }
  return invoiceQueue;
}

export function createInvoiceWorker(
  concurrency: number,
  processor: (job: Job<InvoiceJobData>, token: string | undefined) => Promise<void>
) {
  return new Worker<InvoiceJobData>(INVOICE_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: 30 * 60 * 1000,
    stalledInterval: 60 * 1000,
    maxStalledCount: 1,
  });
}

// ── Invoice batch ──────────────────────────────────────────────────────────
// "Download Order Invoices" as a batch (services/invoiceRequests.ts): one job
// per (invoice request, account); the account's orders are downloaded one
// after another over one session, accounts in parallel up to
// INVOICE_BATCH_CONCURRENCY (default 12).
//
// Its own queue, NOT a new job name on `order-invoice`: a worker started
// before this existed completes any job on that queue whose name is not
// "sweep" without doing anything, so a batch put there would vanish. On a
// queue such a worker does not listen to, the jobs wait and the API's
// watchdog fails the request with "restart the worker".

export const INVOICE_BATCH_QUEUE = "order-invoice-batch";

export interface InvoiceBatchJobData {
  requestId: string;
  /** PlatformId _id of the account whose orders this job downloads. */
  accountId: string;
}

/** Lock / stall timings of the two request queues; the checks shorten them to watch a resume. */
export interface RequestWorkerTimings {
  lockDuration?: number;
  stalledInterval?: number;
  maxStalledCount?: number;
}

const requestQueues = new Map<string, Queue>();

function requestQueue<T>(name: string): Queue<T> {
  let q = requestQueues.get(name);
  if (!q) {
    q = new Queue(name, {
      connection: redisConnection(),
      defaultJobOptions: { attempts: 1, removeOnComplete: true, removeOnFail: true } satisfies JobsOptions,
    });
    requestQueues.set(name, q);
  }
  return q as unknown as Queue<T>;
}

/** `name` is only ever passed by the checks (a throwaway queue); everything else uses the default. */
export function getInvoiceBatchQueue(name = INVOICE_BATCH_QUEUE): Queue<InvoiceBatchJobData> {
  return requestQueue<InvoiceBatchJobData>(name);
}

export function createInvoiceBatchWorker(
  concurrency: number,
  processor: (job: Job<InvoiceBatchJobData>, token: string | undefined) => Promise<void>,
  opts: RequestWorkerTimings & { queueName?: string } = {}
) {
  return new Worker<InvoiceBatchJobData>(opts.queueName || INVOICE_BATCH_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    // A job is one account's orders, a few seconds each: a short lock, renewed while
    // the process lives, hands an account back within about a minute of a worker dying.
    lockDuration: opts.lockDuration ?? 60 * 1000,
    stalledInterval: opts.stalledInterval ?? 30 * 1000,
    maxStalledCount: opts.maxStalledCount ?? 3,
  });
}

// ── Company coupons ────────────────────────────────────────────────────────
// "Apply Company Coupons" (services/couponRequests.ts): one job per (coupon
// request, account); every coupon link is opened with that account's saved
// session over plain HTTP. Its own queue for the same reason as the invoice
// batch. COUPON_CONCURRENCY accounts at once (default 4).

export const COUPON_QUEUE = "order-coupon-apply";

export interface CouponJobData {
  requestId: string;
  email: string;
}

export function getCouponQueue(name = COUPON_QUEUE): Queue<CouponJobData> {
  return requestQueue<CouponJobData>(name);
}

export function createCouponWorker(
  concurrency: number,
  processor: (job: Job<CouponJobData>, token: string | undefined) => Promise<void>,
  opts: RequestWorkerTimings & { queueName?: string } = {}
) {
  return new Worker<CouponJobData>(opts.queueName || COUPON_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    lockDuration: opts.lockDuration ?? 60 * 1000,
    stalledInterval: opts.stalledInterval ?? 30 * 1000,
    maxStalledCount: opts.maxStalledCount ?? 3,
  });
}

// ── Pincode price check ────────────────────────────────────────────────────
// One job per (pincode check run, account): the account checks every product
// of its plan at its one pincode (services/pincodeCheckExecutor.ts). Accounts
// in parallel up to the run's `parallel` setting. Its own queue: a worker
// started before it existed never takes these jobs.

export const PRICE_PROBE_QUEUE = "price_probe";

export interface PriceProbeJobData {
  runId: string;
  /** The account's index in the run's assignments. */
  idx: number;
}

/** `name` is only ever passed by the checks (a throwaway queue); everything else uses the default. */
export function getPriceProbeQueue(name = PRICE_PROBE_QUEUE): Queue<PriceProbeJobData> {
  return requestQueue<PriceProbeJobData>(name);
}

export function createPriceProbeWorker(
  concurrency: number,
  processor: (job: Job<PriceProbeJobData>, token: string | undefined) => Promise<void>,
  opts: RequestWorkerTimings & { queueName?: string } = {}
) {
  return new Worker<PriceProbeJobData>(opts.queueName || PRICE_PROBE_QUEUE, processor, {
    connection: redisConnection(),
    concurrency: Math.max(1, concurrency),
    // An account's job runs for minutes (every product at its pincode): a lock renewed while the process lives.
    lockDuration: opts.lockDuration ?? 2 * 60 * 1000,
    stalledInterval: opts.stalledInterval ?? 60 * 1000,
    maxStalledCount: opts.maxStalledCount ?? 3,
  });
}
