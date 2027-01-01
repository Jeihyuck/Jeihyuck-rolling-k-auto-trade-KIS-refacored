# ADR — US VCP proof source, separate from ordinary V4 opening timing

**Status: NO-START (validation evidence only).** No entry enablement, reservation,
order, account write, policy change, live credentials, or operating integration.
The generic Compact-Core V4 VCP exclusion remains correct and unchanged.

## Exact baseline

- Approved Compact-Core V4 `d232515e7375610fc4e94e9bcbdd788dbb818827`,
  original Dual-Agent `206e2604104f1d5dd9d1e824fb200cf9ad9238f2`.
- Source PR #198/#200 (completed daily independent proof and fresh broker
  accumulated-volume VCP trigger), #202 (optional PREP near-pivot review),
  V4 #522 (explicitly only generic PULLBACK/MOMENTUM/BREAKOUT timing; VCP
  intentionally excluded). This is separate from BREAKOUT signed-proof/VCP
  selector-conflict validation and is not a replacement for it.
- Validation commit `6dbb507436cfe2328f51e230a685332e66b8e480`,
  [actual run](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53150182048),
  job 164587381491, success. All 18 original #200 tests pass. New synthetic
  AMGN same-day original source replay uses actual DA `_get` with fake native
  responses, actual `get_us_price`, actual `USDataProvider`, and unmodified
  original generator with existing fixture policy flag explicitly enabled.
  8 cases, 6 actual intercepted GETs, one observed original BUY intent
  (last 101, accumulated volume 180000, pivot 100, completed daily vol20
  100000). Below trigger 100.20, above original 5% chase 106, low 140000,
  zero volume denied; missing daily evidence and budget zero each zero GET;
  actual cache age16 denied after one seed GET. No POST or order persistence.
- Same immutable positive fixture archive on actual approved V4 SQLite and
  PostgreSQL mandatory entry boundary. Independent native-shaped WS+35
  completed minutes, same synthetic symbol/date/last, same DA proof supplied
  as data (not independent authenticated evidence), existing synthetic V4
  candidate/risk/quantity fixture. The current US WS adapter cannot preserve
  accumulated volume even when raw WS tvol is nonzero. Native advisory is
  NOT_APPLICABLE; mandatory handoff returns US_NATIVE_ENTRY_NOT_READY,
  event CLAIMED, zero reservations, orders, acknowledgments and economics.
  This is a missing distinct source/consumer, not a reason to relax #522.
  The DA original generated size and V4 synthetic qty2 are not size parity.
  No active operating flag or authentic daily/native broker proof is claimed.

## Exact source observations

| Current source | Exact blob | Relevant lines/contract |
|---|---|---|
| DA `trader/us/candidate_pool_builder.py` | `389b615585b46dbb864d67e4826144258c816811` | 85 valid daily rows; 140–209 computes VCP from >=260 completed daily OHLCV using original Minervini feature, contraction, pivot and vol20. 505–512 opt-in PREP attaches proof. Returned proof contains derived booleans, pivot, avg, reason and diagnostics, not an authenticated canonical source body/physical scope commitment. |
| DA `trader/strategies/pb1_minervini_v2.py` | `3911950ccbbb8a46e7bfefdc37bbe2d1c4d13df3` | 12–32 original defaults, 64 features, 155–269 VCP pattern, 269 pivot, 343–367 live trigger. Original VCP policy pivot buffer0.3%, accumulated-volume >=1.5x vol20, max extension5%; do not conflate with ordinary BREAKOUT 0.8% policy. |
| DA `trader/us/pb1/us_entry_engine.py` | `44b895ad52d1ccb94e6ee065588cec9879ee43e9` | 440–487 origin/source, age and original Minervini trigger; 1451–1519 existing opt-in current VCP proof, cap1 by default, native provider then exact last/volume/source, independent risk/sizing later. |
| DA `trader/us/execution/kis_us_client.py` | `eb5e015fbeb40570a34afa7f9152f97280985a76` | 337–397 exact request/exchange/cache; `fetched_at=time.time()` sampled BEFORE `_get`, live _quote_age_sec=0 on return, cache stamps use stored request-start age. 1635 native GET and response validation. These timestamps are not exchange trade time or actual completed response return clock. |
| DA `trader/us/data_provider.py` | `ec198436df380983a2519def9ca1f1e05a800b4c` | 1272–1307 volume is from current REST output last/tvol, source quality and age; symbol forwarded from caller, not independently verified native field. Does not retain full immutable response, verified actual market session/trade/volume identity, receipt/credential/owner proof. |
| V4 `trader/compact_core_v4/native_quote_adapter.py` | `df8949c1cc0c2d082e5c012ac58fac103460e826` | 68 US returns last/bid/ask only. No US accumulated-volume provenance; WS placeholder is not REST volume. |
| V4 `trader/us/entry_timing/opportunity.py` | `c3ed8b699641274ab6d9c95cff1cadcd4ce4a0b2` | 316 ordinary timing rejects VCP as NOT_APPLICABLE/non_standard_or_vcp. |
| V4 `trader/compact_core_v4/buy_decision_handoff.py` | `df9bac1888c3470d413657f44f86a1fbdf30c546` | 196–232 actual ordinary native advisory gate requires READY and verified original source; line217 returns US_NATIVE_ENTRY_NOT_READY. Do not route VCP through bypass. |

The current DA fixture response is a synthetic `last/tvol` body, not an
authenticated KIS response. Existing original DA completed-daily metadata and
request source labels are genuine *code behavior*, not independent proof of
origin for a current operating candidate. A raw response can omit identity,
trade/session date, native exchange timestamp, and volume semantics; missing
information may not be reconstructed from a symbol argument, cache/request
clock, WS last, minute sums, or a caller-generated digest. The source
does not establish whether a real KIS endpoint supplies those fields.

## Requirements before any read-only qualified VCP proof

1. **Actual original daily producer.** Exact scoped original PREP winner, date,
   venue, symbol, account/epoch/owner, canonical complete prior-session daily
   OHLCV and independent source lineage, immutable proof body/digest and exact
   preliminary original VCP and trend functions. Verify normalized body,
   prev-session/date/calendar and duplicate/conflict policy; do not reconstruct
   from derived pivot or score columns. Candidate selection/actual independent
   risk policy and original VCP setup remain outside permission.
2. **Separate exact current native REST volume witness.** Original broker
   response identity, endpoint/TR/request scope and independently bound source
   symbol/venue/trading session, cumulative-volume semantics and last price,
   original native time/sequence where present, actual receipt time separately
   measured after response. Current credential/owner generation and nonreused
   response association. If exact origin/session/clock/volume is unavailable,
   VCP stays UNPROVEN. Do not fabricate native clocks or substitute WS volume.
   Cache may retain its original immutable receipt identity only within its
   original current-policy age/freshness constraints; no restamping.
3. **Read-only verifier only.** Bound original completed-daily source + native
   REST source + actual current candidate/owner in one immutable asserted
   scope, exact original policy and evaluator; preserve original 0.3%,1.5x,5%
   trigger and current configured age/budget. Validate source/receipt age
   and owner/current proof again after evaluation, no hidden extra GET and
   never hold protective arbitration/DB lock across source I/O. Missing,
   malformed, foreign, stale, duplicate conflict, current generation
   supersession and source failures return typed UNPROVEN. No authority is
   attached to a positive diagnostic or past archived proof.
4. **Existing independent order/risk/cash/quantity/strategy authority unchanged.**
   No integration with generic ordinary timing or reservation/dispatch gate
   without separately approved actual parity and operating producer. No
   change to historical positions/receipts or genuine original VCP semantics.
   No new order, quote, REST request or source owner to this ADR.

Current actual prototype cannot satisfy items 1–2 with the verified available
source, so stop here. Do not manufacture a synthetic richer response to
claim authentication. Future isolated proof would need actual source
evidence at these boundaries, explicit negatives, current owner/clock checks,
healthy-sibling protection continuity and real scoped equivalence. Formal
S11/S12/operating acceptance and strategy parity are not established.
