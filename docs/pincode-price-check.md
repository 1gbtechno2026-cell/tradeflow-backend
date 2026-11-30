# Pincode price check — the Trade Flow side

The plan, the owner's answers and the build contract are in the dashboard repo:
`docs/pincode-price-check-plan.md` (section 10 is binding). This file is what Trade Flow built against it, and what
Trade Flow decided where the contract left a choice open.

**It never places an order.** A probe is a mock checkout that stops at the payment page.

## The pieces

| Piece | File |
|---|---|
| The engine's steps up to the payment token, shared by orders and probes (no pay step in it) | `src/services/httpCheckoutSteps.ts` |
| The order engine: dry run, card hand-off, COD pay call — unchanged, now on the shared steps | `src/services/httpCheckout.ts` |
| One probe: steps 1–5, the payment page read, the item taken out again | `src/services/httpProbe.ts` (`runHttpProbe`) |
| The guard: the probe's session rejects any pay-API URL before it is sent | `src/services/noPayGuard.ts` |
| Reading COD and the price off the payment page | `src/services/payPageParser.ts` |
| Who checks what (phones only, the sample, the split) | `src/services/pincodeCheckPlanner.ts` |
| Settings, deadlines, create / stop / close a run, order-batch detection | `src/services/pincodeCheckRuns.ts` |
| The `price_probe` queue's account jobs and the coordinator | `src/services/pincodeCheckExecutor.ts` |
| The `pincode_check` schedule on the shared clock | `src/services/pincodeCheckSchedule.ts` |
| The routes | `src/routes/pincodeCheck.ts` |
| The collections | `src/models/PincodeCheck.ts` |

## Why a probe cannot pay

1. The pay call (`…/fkpay/api/v3/payments/pay`), the pre-pay hook and the card hand-off live only in
   `httpCheckout.ts`. The probe imports `httpCheckoutSteps.ts`, never `httpCheckout.ts`.
2. The probe's request context is wrapped in `guardNoPay`: a pay-API URL is rejected before anything is sent.
3. `test/pincodeCannotPay.test.ts` walks the import graph of the probe and of every pincode-check module (routes,
   planner, runs, executor, schedule): it fails if the graph reaches `httpCheckout.ts`, `checkoutRunner.ts`,
   `paymentPhase.ts` or the payment watcher, or if any module in it mentions the pay API, the pre-pay hook or the
   card hand-off. It also checks the guard at runtime and runs a whole probe against the fake Flipkart.
4. A `price_probe` job carries only `{ runId, idx }`; a job with any other field is refused.
5. `test/httpCheckoutGolden.test.ts` shows that the order paths make the same calls with the same bodies, give the
   same answers and write the same log lines as before the split (12 scenarios, recorded before the refactor).

## A run

1. **Created** (`queued`) by the schedule or by `POST /api/pincode-check/run`. Its products and pincodes are
   resolved then; its accounts are not.
2. **Started** by the worker's coordinator (role `pincode`, every 10 s) when no order batch runs on this machine:
   the accounts are sampled now, so the 6-hour rule sees the batch that just ended. One `price_probe` job per account.
   The worker's concurrency becomes the run's `parallel`.
3. **Paused** while an order batch runs on this machine; **running** again after. A waiting account job lets go of
   the account lock, and takes it again before its next probe.
4. **Closed** when every account is done: `finished`; `stopped` after a stop or the stop time; `failed` when no
   free account could be sampled. Every probe not done is counted in `counts.notChecked`.

An account job locks the account (`account:lock`; skipped when another flow holds it), reads its session, leases a
proxy, takes the pincode's address with a delivery phone from the Ordering Phone pool (rotated per run), and then
probes its products one by one. **Before each probe the run records the account id and the product**
(`assignments[i].current`). After a probe that put the item in the cart, the item is taken out and the cart read
again (`cartCleaned`). When the address was refused, the clean-up uses the pincode that last worked on that account.

## Trade Flow notes (what the contract left open)

**Products — phones only** (owner, 2026-11-30). A watchlist product is checked only when its `category` is `phone`;
an extra link only when its `pid` starts with `MOB`. Anything else is left out of the plan, counted in
`plan.skippedNotPhone` and named in `plan.notes` ("not a phone — skipped: …"). A pid ticked twice is checked once.

**Product key.** A watchlist product's key is its `scrape_products` `_id` (hex). An extra link's key is `link:<PID>`.

**Price fields.** On the real payment page the price summary is under `pageData.basePriceSummary`;
`pageData.priceSummaryDetails` only says whether the summary is expanded. The parser reads
`priceSummaryDetails` when it holds a summary, else `basePriceSummary` (it does not depend on the payment method),
else `finalPriceSummary`.
- `payable` is "Total Amount", without the COD fee.
- `sellingPrice` is the line Flipkart labels "Selling price (Incl. of all taxes)". On the research page that line was
  the MRP (₹64,999 against a payable ₹28,128, with an "MRP Discount" of ₹37,000), so do not show it as the price paid.
- `fees` are the children of the Fees group, with their labels. `discount` is the Discounts total, as a positive
  number.

**COD.**
- `codAvailable` is `true` when COD is among the options and both the option and its line say `applicable`.
  It is `false` when COD is absent or not applicable, and `null` only when the payment page could not be read.
- `codFee` is read from the "nominal fee of ₹…" sentence. Without the sentence it comes from the option's `COD_FEE`
  `feesInfo`, then from its Payment Handling Fee line. When none of these is there it is `null`, not 0.

**Extra result fields** (outside the contract):
- `codReason`: why COD is not available;
- `checkoutTotal`: the checkout summary's total;
- `cartCleaned`: `null` = nothing was added to the cart.

**No row for a probe that was not checked.** Only `counts.notChecked` records it. At close,
`done + notChecked = planned`, where `done` counts the probes that have a result row.

**Address refused.** When Flipkart refuses an address (for example `PINCODE_MAPPING_ERROR`: the pincode is not the
city's), the other products of that account are not tried. They are written as `address_refused` with
"(not tried again on this account)" and `ms` 0.

**Dead session.**
- The rest of the account's probes count as not checked.
- The session is reported through the one hand-off (`markSessionEligibleForRelogin`, flow `pincode_check`) as
  unconfirmed, because the probe is HTTP-only. Under the existing rules an unconfirmed report never demotes: it
  records `sessionCheck` and at most one alert a day.
- Rome 401/403, a login wall and no usable cookies count as dead. A 429 is an `error`.

**No Chrome fallback.** Whatever the steps cannot settle becomes an `error` with its reason. Reasons are masked:
no e-mail, and no 10–12-digit number.

**Deadlines.**
- Nightly: the next `stopAt` (IST) after the scheduled time.
- Hourly: the scheduled time plus `hourlyMaxMinutes`.
- Manual (Run now): 3 hours after the request.

**Manual `accountsPerPincode`.** The run takes exactly that many accounts per pincode, mixed across domains, and
ignores `accountsPerDomain`.

**The sample.** The run samples logged-in accounts (`status: logged_in`, `sessionSavedAt` set). It leaves out an
account that:
- has a `tradeflowjobs` row (any machine) that is queued or running, or that started or was created in the last 6 h;
- holds an account lock.

If `accountsPerDomain` × domains is below `minAccountsPerPincode` × pincodes, domains with spare accounts give more.
An account goes to the pincode with the fewest accounts. On a tie it goes to the pincode with the fewest accounts
from its own domain. When `maxProductsPerAccount` is below the product count, the accounts of a pincode start at
different products, so together they cover every product.

**"An order batch is running on this machine"** means a `tradeflowjobs` row of this machine (`systemId`) is either:
- `running` and touched in the last 30 min, or
- `queued` and touched in the last 6 h.

Batch rows alone are not used: some old ones stay `running` for days.

**One open run per workspace.** While a run is open it carries `openKey`, and a unique sparse index on that field
enforces one open run per workspace, across both Macs. A second run gets **409 `{ error, runId }`**.
`POST /run` answers **201** `{ runId }`.

**Which machine runs a run.** The run's `systemId` is the machine whose API or worker created it, and that machine's
worker runs it. The dashboard should call the Trade Flow of the machine that is to run the check.

**Routes.**
- `userId` must be this Trade Flow's workspace (`TRADE_FLOW_USER_ID`); otherwise the answer is 400.
- The run the routes return leaves out `assignments`, `openKey` and the schedule's claim token.
- It adds `progress { accountsDone, accountsRunning, accounts }`.

**Extra run fields** (outside the contract): `host`, `options` (what the run was planned with), `assignments`,
`stopRequestedAt` / `stopRequestedBy`, `schedule { name, token, slotAt }`, `waitingFor`, `heartbeatAt`,
`plan.skippedNotPhone`, `plan.notes`. `plan.accounts`, `plan.probes` and `counts.planned` stay 0 until the run starts.

**The probe.**
- It buys quantity 1, in "minimum" quantity mode.
- It leaves the GST box as it is.
- It has no SLA or amount limit.
- It uses one proxy lease per account job. If the proxy mode is `required` and no proxy is free, that account's
  probes are not checked.

**Telegram.** Trade Flow never calls Telegram. The dashboard posts runs that are `finished` or `stopped`.

## The schedule (`pincode_check`)

`pincode_check` runs on the shared clock and lease (`docs/schedules.md`), so only one Mac runs each time. It differs
from the other schedules in these ways:

- **Switch and times** come from `pincode_check_settings`, read at every look:
  - `enabled` is the switch;
  - `mode: nightly` runs daily at `nightlyAt` IST and may start up to 60 min late;
  - `mode: hourly` runs every hour at :00 and may start up to 15 min late.

  A change of mode or time moves the next time. With no settings document the check is off.
- **Its clock** is created by the worker (role `pincode`), not by the seed.
  - `GET /api/orders/schedules` lists the check once its clock exists.
  - `PUT /api/orders/schedules/pincode_check` with `on` answers 400 (`switched_elsewhere`), because it is switched
    in Price Scraper. `preferSystemId` works as for the other schedules.
- **A time** creates a queued run.
  - The time is skipped while a run is open, or when less than 5 min is left before the stop time.
  - While an order batch runs, the run waits and starts when the batch ends, still within its window.
  - The lease follows the run (`runRef.kind: "pincode_check"`) until it closes.
  - If another machine takes over, this machine's run is stopped ("superseded").
- **This machine may run it** unless `PINCODE_CHECK_SCHEDULE=0` is in the `.env`. If `WORKER_ROLES` is set, it must
  include `pincode`.

The four Settings schedules, their seed and their checks are unchanged.

## Checks

| Command | What it proves | Touches |
|---|---|---|
| `npm run test:pincode-unit` | the order engine unchanged (golden); the parser on a synthetic page (COD offered, `applicable:false`, absent, no fee sentence); the probe against a fake Flipkart (every outcome, the clean-up); cannot-pay (static import graph and runtime guard); the planner (per-domain sample, one pincode per account, min per pincode, caps, phones only); settings, deadlines, the job guard | nothing outside the process |
| `npm run test:pincode-check` | the sample and its exclusions, runs and 409, the executor with fake Flipkart-facing steps (finish, account recorded first, pause/resume, stop, stop time, queued behind a batch, dead session, address refused, account busy), batch detection, the schedule on throwaway lease collections, the routes, the results' indexes | real Mongo, rows of an invented workspace, removed at the end; creates the `pincode_check_runs` / `pincode_check_results` indexes, as the worker does |

Neither check calls Flipkart, Telegram or the dashboard, or uses Redis or a queue. The synthetic payment page in
`test/fixtures/payPage.synthetic.ts` has the real page's structure, with every value invented.

## Going live

1. Merge, then **restart the worker** (the owner, in the terminal it runs in). The API under `tsx watch` picks up the
   routes by itself. At start the worker:
   - builds the runs' and the results' indexes;
   - creates the `pincode_check` clock at the settings' time (01:00 by default);
   - listens on `price_probe`.
2. If the `.env` sets `WORKER_ROLES`, add `pincode` to it.
3. Switch the check on in the dashboard: Price Scraper → Pincode check. First do the owner test: Run now with
   2 products × 2 pincodes × 2 accounts.
