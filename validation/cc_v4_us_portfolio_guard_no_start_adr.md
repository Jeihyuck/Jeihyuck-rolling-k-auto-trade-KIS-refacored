# ADR — Signed US portfolio profit guard, V4 source parity only

**NO-START.** Keep original default OFF. Do not activate an episode, create a
guard order, add a BUY/reentry block, mutate a historical receipt, or change
strategy, order/risk/cash policy or operating state.

## Exact evidence

Approved Compact-Core `d232515e7375610fc4e94e9bcbdd788dbb818827` and original
Dual-Agent `206e2604104f1d5dd9d1e824fb200cf9ad9238f2` both contain byte-identical
pure `trader/us/portfolio_profit_guard.py`, blob
`305b78e1c175a352c0f9bd4dc1ac6abc12b9b51d`. This is not equivalent to
authoritative active runtime parity.

Source #390 added signed US_STANDARD portfolio giveback and separate reentry
policy, exact native pre-HTTP proof and PG episode/intent/action lifecycle.
Original `portfolio_profit_guard_store.py` at DA206e blob
`1702cb60948f9f995754c9ea604ce6b7671ddf3f`:
- `persist_guard_observation_and_reserve` at 256 (original exact scoped episode,
  stage/immutable reference exposure and native observed progress);
- `assert_portfolio_guard_native_pre_http` at 543 (default ACTIVE=0, actual
  exact policy/action, fresh original native bid/physical quantity proof,
  independent lock/current state);
- `build_authorized_portfolio_guard_intents` at 686 (requires actual active
  signed scope and eligible proof, not a fallback ordinary exit);
- `portfolio_guard_close_health` at 1082 (off/close verification);
- `assert_portfolio_guard_reentry_budget` at 1193 (separate signed release,
  exact state/owner/current shared reservation and concurrent spend proof).
Original DA route also has distinct guard SELL native callback and reentry
pre-HTTP fence, not generic portfolio-wide BUY/SELL permission.

Actual validation-only `e7513eb19e7e563b292083e0fec90a022204af9c`,
[run 53153489775](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53153489775),
job 164597759198 success, independent High review PASS:
- Original unchanged tests70/70 (41 signed policy/math,
  9 original native pre-HTTP mock, 9 priority/reentry, 11 actual disposable
  PG episode/lifecycle). Native pre-HTTP mock and seeded original fills are
  separate original controlled tests, not an original integrated real KIS
  transaction. Original test-only signing key and evidence are synthetic.
- Exact same immutable synthetic signed policy/fills (buy1100, sell670,
  marks106/101/95×5), replays yield PnL100/75/45, HWM100 and stages0/1/2.
  Frozen original exposure1600, signed stage1 20% and stage2 35% (fixture
  policy values only), credit300 leads planned KO3/2 shares at reference100
  despite bid70; pending symbol excludes KO, no TQQQ, already-met target no
  new plan. 11 signature/scope/expiry/balance/cash/stale mark/net quantity/
  duplicate/source/foreign owner/reference proof denials. Same exact output
  and archive digest on approved V4 PG+SQLite. Synthetic mathematical
  snapshots are a pure comparison, not persisted original HWM history or a
  new episode.
- Separate actual isolated V4 ordinary runtime and SQL metadata inventory,
  default OFF: ordinary hard/soft/runner/verified-entry and arm methods
  remain, no signed guard route/method or guard episode/reentry tables in
  those isolated runtime metadata, zero actions/attempts/reservations/
  journal/ACK/receipts. No generic handoff called. No active entry-block or
  guard dispatch tested. The repo's existing original DA modules are not a
  V4 consumer.

## Missing authoritative integration (stop)

1. **Actual operator-signed current policy is absent.** A checked-in test key,
   test policy ID, policy digest alone or synthesized signature cannot grant
   any active mode or episode. Require separately authorized original
   immutable policy signature, purpose, actual account, trading and portfolio
   epoch, US_STANDARD sleeve, validity interval, named policy version,
   accounting mode, selection, stage fractions, caps and separately signed
   reentry release. Preserve existing default OFF and TQQQ/KODEX separation.
2. **Complete actual scoped accounting source** is not independently present
   in current V4 portfolio guard path. Require real original BUY/SELL
   identities, exact unique native cumulative fill economics, full account
   custody and cash/fee/tax/cash-event proof appropriate to the signed
   accounting mode (never substitute fee-less trading PnL for signed NET).
   Actual fresh native executable bid, source/receipt time and across-roster
   skew, exact current owner and verified scope. Unproven legacy or unsigned legacy accounting scope fails closed; preserve
   the original separately signed `LEGACY_ACCOUNTING_SCOPE` and matching
   verified-accounting/original-ledger path if ever independently qualified.
   Do not assign invented cycle/epoch to old records.
3. **Signed episode state and atomic arbitration** require separate exact
   state machine keyed scope/policy/episode. Bind frozen exposure, original
   lot reference prices and baseline provenance (first verified post-effective,
   never backdated unknown HWM), native confirmed reductions including ordinary
   protective fills, monotonic HWM max(prior,pnl) under exact policy/scope lock,
   and authorized stage that never decreases on rebound, exact pending and
   uncertain action handling and receipt reconciliation. Market price
   decline is not a SELL fill; no forced release, duplicate stage, hidden
   full liquidation or recovery via ordinary TP. Native quote, account,
   orderable custody and same canonical physical order authority must remain
   independent from strategy planning. No overlapping owner or hidden extra
   GET while existing protection or receipt path is waiting.
4. **Reentry is separate authority.** Signed new episode/release,
   independently proved cooldown/recovery/current scope and durable shared
   account reservation must be established before even considering signed
   reentry gate. Current V4 ordinary entry must not be newly blocked by an
   unproved portfolio guard, policy digest, test fixture or guessed state.
5. **No integration yet.** Actual original operating signed-policy approval
   and compatible native authenticated source are unavailable; current
   pure module and isolated ordinary runtime inventory are not enough.
   Implementation, operating activation, schema/episode migration,
   new BUY/SELL gates, backfill and strategy changes require separate
   explicit scope and complete isolated source/authority/recovery/
   performance proof, followed by separate approval. No product PR or
   acceptance credit from this evidence-only ADR.
