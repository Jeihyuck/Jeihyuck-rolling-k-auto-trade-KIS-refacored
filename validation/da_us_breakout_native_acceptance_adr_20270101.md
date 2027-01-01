# DA US BREAKOUT native acceptance: HOLD (validation ADR only)

Date: 2027-01-01. Scope: isolated development evidence, not an operating
change, product PR, approval, strategy recommendation, or order permission.

## Decision

Keep the DA BREAKOUT selector candidate **HOLD / NO-START**. The narrow
native timing correction and existing same-account protection/receipt
controls have been reproduced in disposable PostgreSQL, but the simultaneous
same-source **5 / 10 / 15 holdings + eight candidates** full native engine
acceptance artifact does not exist in the verified fixtures. Separate test
passes do not compose into an operating acceptance. Compact-Core V4 remains
a separate held scope with an old pending permit gap. Do not construct the
missing source retrospectively, force a final admission, adjust strategy
thresholds, or enable real/paper operating orders to obtain a test pass.

## Immutable tested source and results

- DA approved source: `206e2604104f1d5dd9d1e824fb200cf9ad9238f2`
  (observed current `dual-agent` head).
- Original shared opportunity blob
  `c3ed8b699641274ab6d9c95cff1cadcd4ce4a0b2`, original router blob
  `05997f00292c978b0b4d6770c4ff1d068ea8f05d`.
- Shared fresh correction isolated source
  `d632fd2ef2e31222db651f7776eba23ba6fd2606`; reviewed detached DA selector
  router blob `47f7447b39dfc226aa720f80a0d592493756436a`.
  No runtime source in this validation/ADR branch is changed.
- Native baseline validation
  `5fc128a05718a95bc6a122fa61c64f292e8a8159`,
  [run 53149398331](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53149398331):
  six tests each old/shared-corrected arm; old crossing $96.35 fake POST
  allowed, corrected original signed crossing denied, corrected fresh
  crossing ask denied, exact $96.26 fresh positive. **Strict final gate
  failed**: original signed BREAKOUT relabelled mutable VCP still ACKed
  with one fake POST and zero WS checks in both arms. Preserve prior
  failed setup `935e195daf8d79cd9c96e3860ac58821d1f61123`
  (actual original placeholder scope mismatch) and this failure.
- Narrow selector validation
  `703560d054d91b1b7de7338654aa9421df7a46da`,
  [run 53150078975](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53150078975):
  success, independent High static review. Six actual focused tests per
  arm over thirteen router conditions (plus original ACK/partial/full
  controls); original relevant regression suite 132 tests + 35 subtests
  per arm. Old archived, fresh moved, and otherwise-valid fresh BREAKOUT
  relabel conflicts no longer cross fake POST. Malformed present marker
  denied before I/O; its original PENDING status is retained, not claimed
  auto-terminal/repaired. Old archived signature/decision facts unchanged.
  Valid ordinary BREAKOUT, PULLBACK and the synthetic proofless VCP route
  retain one fake POST; no duplicate on durable repository/pool recreation.
  Same-function synthetic routes preserve SQL 47 / checkout 15 / fake POST 1,
  WS 1 ordinary and WS 0 proofless VCP. The sequential small timing sample is
  not an operating speed result.
- Broader validation
  `8666140b8753cea717002fca8f210ef3fdc76d81`,
  [run 53151016847](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53151016847):
  all three independent steps success; 31 tests per arm (1 concurrent
  controlled native BUY/protective SELL, 25 existing trend/TP cohort tests,
  5 existing protective SELL/rollback regressions). Same actual reviewed
  source pair, candidate router only differs between the two detached
  arms. No actual broker network access, no operating DB, no real orders.

The current candidate deliberately leaves two unrelated/absent-evidence
residuals visible: (1) deletion of an entire original timing proof followed
by VCP relabel is indistinguishable from the original producer's genuinely
proofless VCP at this boundary; (2) the coherent signed non-BREAKOUT family
relabel case remains a separate original inconsistency outside this narrow
scope. Neither is counted as solved. There is no trusted original live
archive or authenticated producer to reconstruct absent facts. A fake
ACK is not operational or real brokerage authorization.

## Exact broader fixture separation

| Original / validation fixture and evidence | Actually exercised | Missing / cannot be claimed |
|---|---|---|
| `tests/us/test_us_trend_exact_row_save.py`, blob `a941829ff9d5d79b6092b62737747777b7f44fab`, `inputs` L117–126, `replay` L152–179, `test_real_runner_5_10_15_holdings_and_eight_buy_candidates_same_inputs` L181–205 | Existing same-input 5/10/15 real PG risk/trend runner and eight synthetic slots (four held, four new); same decisions/readback. Existing optimization flags compare cursor 22→12, 42→22, 62→32, checkout 11→6, 21→11, 31→16. | Provider explicitly forbids quote/daily I/O. No full entry generator, native opening sources, frozen execution shortlist, order/reservation or actual POST. Existing trend speed figures are not selector correction gains. |
| `tests/us/test_us_20261231_tp_current_proof_pg.py`, blob `0abca53da982251b0c2bc37600533ef5e59f4d6e`, `isolated_db` L38–147, `native_route_batch` L173–251, 5/10/15 L258–281 | Existing actual native `_post` with synthetic preseeded TP, Stage4 and account callback: 30 retained pairs per load, fake POST 5/10/15 and proof 10/20/30 each. Existing TP proof SQL 145→115, 290→230, 435→345. | Minimal dedicated schema and explicit synthetic CREATED→SUBMITTED; no whole order router/claim acquisition, candidate sources, receipts or actual concurrent BUY. Existing TP speed is not selector correction gain. |
| `tests/us/test_us_postgres_integration_real.py`, blob `4ef20c6a80378e4b883e2089a9655c2099d45f42`, `test_pg_ten_holdings_unresolved_peer_does_not_suppress_other_exit_decisions` L3654–3980 and `test_oct20_actual_fill_claim_failure_rolls_back_pg_order_and_fill` L1913–1992 | Original actual PG exit resolver→SELL router and deterministic fake adapter for ten held, retained foreign/unresolved and missing-contract fences, and transaction failure rollback. | Separate sequential protective SELL fixture, not same simultaneous native candidate/holdings source and not actual native-client POST in the ten-holding adapter. |
| `validation/da_us_breakout_concurrent_native_protection.py`, blob `8849fe25b4323acc0570b2b190eb34a21ae387f4` | New controlled same synthetic account: original checked-in GD BUY shape through native fake client→partial/full actual claim/fill→verified original position/lifecycle→actual generated hard-stop SELL; AMGN normal safe original 34-bar synthetic native-shaped timing input paused at native WS callback. Actual sibling SELL and injected claim-update rollback, then partial/full receipt/replay complete before BUY release, fake 3/arm, exact economics and duplicate zero. Real Stage4 DB reader from existing fixture. | One holding plus one candidate, not 5/10/15+8 full engine or real KIS. Inherited native-client mock uses test TR code/empty headers, not proof of exact broker TR identity or authentication. No broad same-source claim. One controlled overlap wall sample each is not performance acceptance. |

Measured one-overlap native fixture result: SELL route 136.677→46.965 ms,
SELL+rollback+receipts 182.720→93.990 ms, BUY waiting route 224.859→137.908 ms.
No causal speed inference: n=1 per arm, controlled callback pause, synthetic
clock and source, host wall variation. All original adverse tests and raw
previous strict failures remain retained.

## Missing integration prerequisites (NO-START)

A genuine existing or explicitly authorized isolated integration artifact
must combine the following on one exact account/scope, trading day,
native-source version and immutable workload in **both** product arms:

1. A real PREP→effective locked shortlist producer, independently verified
   owner/day/epoch/portfolio/source and eight actual candidate slots under
   the original entry/ADD/cap/risk policy. The trend test's candidate
   placeholders are *not* this artifact. Do not reuse or relabel the single
   original AMGN synthetic native-row array across eight different symbols
   and present it as actual source provenance.
2. Exact symbol-specific original native completed opening bars and quote
   evidence (source and observation clocks kept distinct), generation/current
   owner, required raw executable quote fields, trusted setup/pivot and
   original signed timing facts through the unmodified full generator,
   scope-binding and actual native pre-HTTP callback. Missing historical
   raw proof is unavailable, not generated on replay.
3. Independently verified positive holdings for each 5/10/15 cohort with
   original durable entry contract, actual current custody, risk thresholds,
   source/owner and existing account/cash protection; true risk capacity
   may deny candidate admission. Do not force a favorable all-BUY cohort,
   relax limits, bypass Stage4, or introduce fake verified policy.
4. Same simultaneous arrival order/workload, actual BUY evaluation and
   protective SELL arbitration, actual native client callback/fake transport
   and concurrent authoritative receipt application/restart with exact
   rollback/idempotency. Distinct physical broker/account access and no
   simultaneous competing owner; actual complete source/economics/claim/ACK
   state for accepted and denied decisions and no extra I/O/duplicate.
   An original fake broker callback or normalized receipt is not external
   KIS authentication.
5. Strict paired whole-workload and protective/entry boundary measurements
   (mean/p50/p95/max, complete failures and no favorable omissions), unchanged
   existing gates and independent review of exact source/product tree.
   Report isolated and operating evidence separately. If the missing
   source/combined fixture cannot be created without fabricating provenance
   or forcing strategy policy, retain HOLD.

No additional rerun of the passed separate artifacts is warranted merely to
produce a green aggregate. No product branch, PR, merge, implementation
activation, production-schema/database action, or operation is authorized
by this ADR.

## Release-control observation (read-only, 2027-01-01)

GitHub repository metadata returned `allow_auto_merge=false` and default
branch `dual-agent`. Current branch endpoint returned exact approved head
`206e2604104f1d5dd9d1e824fb200cf9ad9238f2`, `protected=false`,
`protection.enabled=false`, and required check enforcement off. Direct
branch-protection endpoint returned HTTP403 to the managed integration;
visible repository ruleset 11642623 was disabled. Therefore built-in auto
merge is off but it is **not technically impossible for an authorized
external actor to push or merge**. No security configuration is changed.

All 96 exact DA206e workflow YAML files were read. Operational KR/US
trade/prep/close/dispatcher/reset/watchdog jobs are manual dispatch only,
and the KR manual watchdog targets existing `dual-agent`; US watchdog is
monitor-only. No workflow auto-merge command, git push, contents:write, or
pull_request_target found. The existing workflow_run US Agent Auto-Repair
is plan-only and dry-run. This validation branch has no operational trigger
and the existing validation workflows use push-only exact branch names
plus contents:read. External WSL/Windows or provider schedules are not
verified remotely. Any future approved Draft must still be handled
without automatic merge/deploy, and user approval requirements must remain.
No merge, dispatch, operating deployment, real order, or permission
mutation was made.
