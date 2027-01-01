# KR active entry-policy compatibility: isolated proof ADR (NO-START)
Date: 2027-01-01. This is a validation-only architecture proposal. No runtime,
order gateway, strategy, scheduler, queue, schema, KIS transport, or operating
source changes. No permission to reserve or submit orders. Do not merge.

## Observed deficiency, not a strategy proposal
Exact approved V4 source d232515e7375610fc4e94e9bcbdd788dbb818827 and
DA 206e2604104f1d5dd9d1e824fb200cf9ad9238f2. Frozen DA inventory at
1e4a1193 marks #396 (US-aligned active entry opportunity/bounded price) and
#398 (adaptive V3) REVIEW_REQUIRED; #340 is earlier ENFORCE. Current #851
23f069b9394dca2d09f2a7a877154c0269263fd4 and held91a3 keep exactly
`kr_entry_advisory.py` blob ab4dbb35204facf746061d99afeff3ad8271e055
and `completed_bars.py` blob 24151aeab4d9db7a9727de079fca877c6113d127.
Approved and #851 `buy_decision_handoff.py` blob
df9bac1888c3470d413657f44f86a1fbdf30c546 calls that legacy evaluator at L140;
held91a3 has same call L146. This is not an already completed active policy.

Actual validation 87cb341d7a55d0e3b0ba3613738779615705f497,
run 53134926873, exact 2/2 jobs success, High static review PASS:
- Cohort A & B are distinct **new synthetic** same-date native-shaped source data,
  not historical or authenticated KIS. Each genuine local PostgreSQL 120×260
  completed daily source rows, original Minervini/rank/ATR and WatchlistBuilder,
  120→50→30, actual exact scored DB readback, original immutable HOT5/WARM5,
  original PB1 candidate core with actual short-daily feature fill, actual
  46 complete 1m native-shaped bars per locked symbol at Nov24 09:46.
- A: 4 natural BREAKOUT setups, no owner-trigger proof: 4 WAIT, 6 INVALID;
  zero V2/V3 actual geometry. The entire negative cohort remains retained.
- B: natural MOMENTUM4/PULLBACK3 setup true; BREAKOUT3 RS-denied. Actual DA
  launcher-default US_ALIGNED_V2 + Adaptive V3: 7/7 READY_SHADOW
  (strict reclaim3; adaptive RISE_AND_HOLD4); explicit V2-only rollback
  3/7 READY_SHADOW, 4 WAIT. Approved V4 V1: 0/7 READY (4 momentum UNKNOWN
  NO_VERIFIED_INTRADAY_VWAP, 3 pullback WAIT SUPPORT_REBOUND_NOT_CONFIRMED).
  Common legacy V1 exact DA/V4 all20 vectors equal. Actual synthetic native quote
  validator READY7/7; this proves fixture shape, not real authentication,
  current owner, account, risk, sizing, immutable original contract or submit.
  No fake/real order/receipt/cash mutation, no formal acceptance.
- Earlier direct mapped gate 14102e6 and actual runtime candidate core 4a86090
  both preserve initial negative cohort; initial89441 raw style NOT_APPLICABLE
  was a fixture bug, not a favorable baseline.

## Exact source boundaries
- DA script `scripts/wsl/kr-entry-timing-activation.sh` selects practice ENFORCE,
  US_ALIGNED_V2 and adaptive V3=1; V2 rollback=0. Real account and separate
  strategies keep existing policy; V1 rollback is explicit, never implicit.
- DA `trader/kr/opening_bar_contract.py`: L754 active_entry_policy,
  L762-809 _evaluate_us_aligned_reclaim verifies original setup, date, window,
  completed rows, existing conflict scope, opening reference + last15 (or
  independent eight); V3 consumes contiguous post[-30:] (independent8),
  ignores no relevant quarantined row, retains exact hard vetoes.
  L812 evaluate_proof_for_candidate owns style/policy branch and existing
  momentum breakout fallback. Its function bodies and _evaluate_us_aligned_reclaim
  are byte-identical between approved V4 and exact DA; `entry_opportunity_v2.py`
  blob 7e24b67885b08769cfb70c6af5eb3fef3da1810e and
  `entry_opportunity_v3.py` e23329e16037db9bf0d9509720e6340931d1716c are identical.
  Preserve actual original policy implementation, do not recode/copy thresholds.
- `trader/compact_core_v4/kr_entry_advisory.py` native_rows opening + last8
  only, evaluate_price_aware_entry legacy V1; actual V1 evaluator body is
  byte-identical between DA and approved V4. A code copy exists, but no active
  adapter invokes it. Simply switching to V2/V3 would under-prove dependencies.
- `opening_bar_contract.py` L507/681 original store/load retains canonical
  source/revision/clock, bars, source_conflicts, bounded conflict observations
  and resolution history, digest. File path scopes account but body does not
  contain account/epoch/owner. Most ordinary accepted rows do NOT retain the
  original per-row observed clock, raw native response identity/sequence;
  historical corrected rows cannot be reconstructed. Exact prior source
  rebuild tests 65c6dcb9 and forward-only capture11921a73 prove these limitations.
  Optional capture94e4c0dc HOLD (strict default timing) is observation-only,
  not an authenticated/source producer, cannot be auto-adopted or backfilled.
- `native_bar_adapter.py` requires verified_native_scope, local sequence and
  independently supplied observation clock. It is a conversion, not the
  trust root. Actual #851 owned producer accepts original records, not missing
  scope/revision/quarantine reconstruction. `BarWindow` snapshot is not a
  replacement for canonical conflict history, or proof of complete original
  page sequence. Old source events, gaps and differing immutable raw revisions
  remain conservative unavailable. No current admission if missing proof.
- `native_quote_adapter.py`, `shared_quotes.py` normalize exact current
  native market/symbol/clock/owner generation/two sides, but normalized
  QuoteSnapshot omits raw supplemental book-source identity and separate
  request/receipt/native clocks. Actual `entry_opportunity_v2.validate_live_quote`
  requires original identity, source/day/receipt age, fresh completed bar,
  exact native last/ask/bid and cap, spread, and original
  `trader/kr/executable_quote.py:valid_book_supplement` checks if separate
  REST orderbook supplied. No constructing these fields from normalized snapshot.
  Single-frame native quote evidence must remain exact raw source, no synthesis.

## Narrow validation prototype (not a product contract)
Use both exact A/B input envelopes from the immutable reviewed source run. An
isolated-only producer may *contemporaneously* record raw response ID/index,
source exchange timestamp, actual supplied synthetic observation clock and local
sequence, original row fields, then actual save/load canonical artifact from
that source. Keep full artifact byte/digest/scope and original conflict flags,
not a reconstructed 30-row subset. For actual external source future require
producer-issued authenticated physical account/epoch/runtime-owner proof,
including exact original scope, source transport identity, source and observed
clocks, local observation identity/sequence, raw response hash+native fields, and
accepted/corrected/rejected/quarantined/revision association. No unsupplied
clock, exchange sequence, volume, portfolio, ownership, trigger or policy
witness may be generated; source gap means unavailable and HOLD.

Validation adapter input is immutable (serialized canonical body + digest),
containing synthetic marker, exact market/env/account scope/epoch/trading day,
selected actual PREP member/style/setup result, independent frozen policy
(ENFORCE, approval, explicit legacy V1/V2-only/V2+V3 test variants),
fixed runtime/owner generation and entry window. Bind exact raw row identity
and original observation ID/sequence/clock to each accepted bar, full source
artifact digest and conflict metadata, exact raw quote identity + source clock +
received clock + normalized quote event and generation. Validate both source
and observation freshness, current same generation and same scope, no cross
symbol/date/account/source or stale/evicted row. An isolated local quote store
or immutable fixture owner binding can demonstrate comparison but must not be
reported as verified durable/live owner or authenticated account.

Run same original `evaluate_proof_for_candidate` implementation using the
original exact scoped artifact (on disposable source path) and same frozen
policy flags. No replace actual evaluator or invent a different risk formula;
for validation use a fixed single test process or isolated subprocess per
policy, no shared mutable environment racing runtime; exact source artifact
hash verified before and after actual evaluator read, no external callback
inside any current source/publication lock. Adapter's additional structural
proof is a prerequisite; failure returns typed unavailable (not permissive
fallback). Retain exact original independent8 and original conflict dependency
behavior in policy evaluation; initial prototype may **conservatively decline**
missing original full source/metadata/ambiguous correction history, but must
disclose this narrower qualified domain, never claim full parity or allow
unproven old history. Exact relevant quarantined minute must not become a
positive proof. Known irrelevant conflict may follow original policy only
when independent original source evidence and dependency windows proved.
Original V3/strict V2 note geometry has max30+30 relevant minutes; accept full
original artifact with bounded day rows and raw field/size checks, no unbounded
storage. Reject incomplete/excess/ambiguous input rather than truncating proof.
No shared source/cache update, new GET, order, queue, cash, risk or sizing.

Quote comparison uses exact frozen raw quote and actual V4 normalized event
equality, current exact store generation/freshness, actual original live quote
check and native cap; recheck source/owner/policy and latest quote identity at
return, not simply source timestamps that may collide. Any extra source-
supplement fields must already exist raw. Never infer missing account
provenance. Output is diagnostic state/proof with explicit `operating_authority
=false`, `order_authority=false`, `source_authenticated=false`; no
reservation compatible type, no caller imports from any product path.

## Validation acceptance (not operating acceptance)
Before considering any integration:
1. Exact original A/B source producer retained, all20 locked observations and
   all original setup/owner vetoes unchanged. B active7/7 geometry READY,
   strict rollback3/7; four adaptive vs strict distinct. Actual original raw
   quote validator and same cap/stop/target/reason equality. V1 common20/20
   and explicit V1 rollback retained. No favorable source filtering.
2. Missing per-row observation, wrong scope/account/symbol/date/generation,
   owner/policy mismatch, unsupported mode, non-current quote/source, native
   clock mismatch, price beyond cap, crossed/spread or stale book, malformed
   raw/digest/body, future/incomplete rows and current relevant quarantined
   same-minute original proof must be non-authorizing/unavailable or exact
   original WAIT/UNKNOWN. Actual same-source correction restore only if
   authentic original exact confirmations exist; no retrospective proof.
3. Actual isolated source restart/re-read must have exact immutable retained
   envelope and current owner; absent provenance after restart must be denied.
   In-process source supersession/latest quote with same clocks but new
   sequence/price must be denied. No extra network/SQL for isolated comparison
   and no order/receipt/cash/queue changes; measure actual diagnostic cost,
   not market speed or SLA.
4. Independent review of exact ADR and exact prototype, actual job logs,
   preserve failed prior source/strict performance/acceleration gates.
   Product/operating integration NO-START until an actual authenticated source
   producer exists with full original row/response/account/epoch/owner,
   immutable policy/runtime/strategy proof and quote evidence. Existing #851
   and capture candidate do not establish that. No authorization to introduce
   new BUY route, change approved strategy or quote/time/risk thresholds,
   convert diagnostic READY to reservation, or grant practice acceptance.
