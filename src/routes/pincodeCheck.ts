import { Router, type Request, type Response } from "express";
import { Types } from "mongoose";
import { config } from "../config.js";
import { PincodeCheckRun } from "../models/PincodeCheck.js";
import { createRun, ensurePincodeCheckIndexes, requestStop, runView } from "../services/pincodeCheckRuns.js";

/**
 * The pincode price check's routes (the build contract), behind x-api-key
 * (index.ts), `userId` in the query or body:
 *
 *   POST /api/pincode-check/run             { userId, by, productIds?, extraLinks?, addressIds?, accountsPerPincode? } → { runId }
 *                                           a manual run (Run now), optionally a subset; the rest from the settings.
 *                                           409 { error, runId } while a run is queued, running or paused.
 *   POST /api/pincode-check/runs/:id/stop   { userId, by } → the run. Probes in flight finish; nothing new starts.
 *   GET  /api/pincode-check/runs/:id?userId= → the run, with live counts.
 *
 * The run is created here; this machine's worker (role `pincode`) starts it.
 * `workspace` is only ever given by the check script (an invented workspace).
 */
export function pincodeCheckRouter(opts: { workspace?: string } = {}): Router {
  const router = Router();
  const workspace = () => opts.workspace ?? config.userId;

  const userIdOf = (req: Request, res: Response): Types.ObjectId | null => {
    const raw = String((req.body as Record<string, unknown> | undefined)?.userId ?? req.query.userId ?? "").trim();
    if (!Types.ObjectId.isValid(raw)) {
      res.status(400).json({ error: "userId (the workspace id) is required" });
      return null;
    }
    if (workspace() && raw !== workspace()) {
      res.status(400).json({ error: "This Trade Flow serves another workspace" });
      return null;
    }
    return new Types.ObjectId(raw);
  };

  router.post("/run", async (req, res) => {
    const userId = userIdOf(req, res);
    if (!userId) return;
    const body = (req.body || {}) as Record<string, unknown>;
    for (const k of ["productIds", "extraLinks", "addressIds"]) {
      if (body[k] !== undefined && body[k] !== null && !Array.isArray(body[k])) {
        res.status(400).json({ error: `${k} must be a list` });
        return;
      }
    }
    await ensurePincodeCheckIndexes();
    const out = await createRun({
      userId,
      trigger: "manual",
      by: String(body.by || "").trim(),
      productIds: (body.productIds as unknown[] | null) ?? undefined,
      extraLinks: (body.extraLinks as unknown[] | null) ?? undefined,
      addressIds: (body.addressIds as unknown[] | null) ?? undefined,
      accountsPerPincode: body.accountsPerPincode,
    });
    if (!out.ok) {
      res.status(out.status).json(out.status === 409 ? { error: out.message, runId: out.runId } : { error: out.message });
      return;
    }
    res.status(201).json({ runId: String(out.run._id) });
  });

  router.post("/runs/:id/stop", async (req, res) => {
    const userId = userIdOf(req, res);
    if (!userId) return;
    const run = await requestStop(userId, String(req.params.id), String((req.body as Record<string, unknown> | undefined)?.by || "").trim());
    if (!run) {
      res.status(404).json({ error: "No such pincode check run" });
      return;
    }
    res.json(runView(run));
  });

  router.get("/runs/:id", async (req, res) => {
    const userId = userIdOf(req, res);
    if (!userId) return;
    const id = String(req.params.id);
    const run = Types.ObjectId.isValid(id) ? await PincodeCheckRun.findOne({ _id: id, userId }).lean() : null;
    if (!run) {
      res.status(404).json({ error: "No such pincode check run" });
      return;
    }
    res.json(runView(run));
  });

  return router;
}
