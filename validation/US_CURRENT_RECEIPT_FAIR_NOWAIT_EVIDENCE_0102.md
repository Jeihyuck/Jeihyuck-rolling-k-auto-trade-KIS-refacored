# Isolated current ordinary US oversized receipt recovery – finalizer NOWAIT candidate HOLD

Reference approved compact-core d232515e7375610fc4e94e9bcbdd788dbb818827. No production, KIS connectivity, operating DB orders, strategy changes, merge or deployment. Native-shaped source and local fake callbacks only. Baseline 87da43e8650ecff16600f0d2d12646e711b09852 remains actual 6/6 [53167803877](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53167803877): default32 deadlock of >32 retained current receipts, exact configured128 control can recover after rejecting conflict; ordinary siblings and historical data retained.

Prior fair source b9a5744139abb33813b0c9dbb6bac58c9ae8a039, [53168930615](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53168930615), independent High static PASS; 27/27 focused native-shaped PG. 40 target first2 and 3 siblings first6, >128 retained debt, explicit cap remains old. Normal paired mean/P95 milliseconds base→b9: n5 570.775→590.858/587.456→625.644 FAIL; n10 1032.227→1034.432/1062.680→1068.675 FAIL; n15 944.839→918.957/994.792→959.552 PASS. Separate 150ms controlled receipt lock demonstrated actual receipt-holder→writer→healthy protection block: base→b9 mean 35.414→209.721 /28.850→211.155 /20.688→202.586; P95 41.017→210.918 /30.606→212.281 /21.431→208.916. All priority FAIL. Stock completed job164646330967 SQLite758 (730+28 skips), PostgreSQL758 (739+19 skips), wire5 all OK (SQLite180.739s, PG327.826s). Prior evidence90c04d572a630a11c3ee3bd08c6e5e0fd9dc0110 preserved.

## Exact alternate finalizer-only candidate

cad763f1b491a8c5f6d97700402cafcb044ab801 [53169815133](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53169815133), independent High static PASS. Four runtime modules vs approved base. Scope exact private current US practice SELL/US_STANDARD/default fair long reviewed chain; actual PG positive economic apply in same transaction; only existing final receipt row FOR UPDATE NOWAIT for non-replay; original writer+custody acquisition and original exact body/state CAS untouched. No prelock or writer release, no partial commit, no added authority. True PENDING split replay, direct/explicit128, SQLite, other markets/owners, zero economic delta retain old waiting path; b9 default fair scheduler also affects BUY/dedicated >2 (actual long BUY/TQQQ not qualified; held). Not a universal lock-budget guarantee.

Actual focused 39/39 across12/12 jobs, n5/10/15:
- Healthy oversized first target2/sibling6 then completion40, configured cap128 first target8/sibling0, late receipt behind cursor wraps, current runtime/pool/WS generation restart; full readback and historical6 unchanged. Exact adverse cumulative ambiguity/mixed history and >128 max deny, siblings progress. 3/4 ordinary chains retain exact economics.
- Actual receipt holder and existing writer transaction NOWAIT55P03 each load. Exactly one new lock SQL same native apply root transaction; immediate refusal not an actual PG wait edge. Full target application/evidence/claim/attempt/reservation/ACK/dispatch/custody/cash/receipt snapshot unchanged; six healthy sibling receipts; retry target qty40, evidence/custody exact, duplicate0.
- Separate custody-lock, true split-PENDING q1 replay and explicit128 row lock each retain original wait/55P03 and full rollback. Full target row snapshot remains exact, sibling6, retry40. Injected finalizer body contradiction inside the same original transaction also full rollback incl injection and later exact retry.
- Three-arm 6 permutations n5/10/15 at identical actual sixth sibling receipt boundary, injected holder150ms, actual native sibling quote→claim→reserve→arm→fake. All 54 cases complete same final economics/no duplicate; fair b9 actual target receipt PG wait and protection writer edge all18. New receipt NOWAIT SQL all18, no target receipt wait; some remaining healthy writer overlap (5 1/6,10 0/6,15 3/6), speculative apply+rollback still consumes writer. Neither assert nor infer all observed new delay is physical KIS.

| Holdings | Normal old mean/P95 | NOWAIT mean/P95 | Strict |
|---|---:|---:|---|
|5|389.310 / 407.817|382.289 / 398.491|PASS|
|10|1038.249 / 1062.400|1032.399 / 1052.989|PASS|
|15|999.612 / 1022.055|1017.068 / 1037.787|FAIL|

| Holdings | Priority base mean/P95 | fair b9 mean/P95 | NOWAIT mean/P95 | Strict vs base |
|---|---:|---:|---:|---|
|5|36.909 / 45.429|184.418 / 186.660|40.591 / 45.189|FAIL mean|
|10|33.635 / 35.283|183.222 / 185.468|38.609 / 40.736|FAIL both|
|15|46.704 / 48.450|193.894 / 195.074|53.199 / 54.579|FAIL both|

Normal 5 measured + fixed warmup paired; priority all6 paired; no selected sample discarded. Faster than b9 is NOT enough. Mean +~10–15% relative approved base priority even after removing known final receipt-row blocker. Whole/priority fail, HOLD, no product PR, no rerun/micro-tuning. Broad stock job164649154303 exact completed SUCCESS at 17:10:24 UTC: SQLite758 (730+28 skips, 204.123s), PostgreSQL758 (739+19 skips, 379.127s), wire5 (0.660s). Overall run has 15 successful jobs / 4 failed strict performance jobs (n15 normal + all3 priority); no hidden failures or waiver. Existing canonical writer and economic constraints unchanged. More generally safe recovery arbitration requires durable priority and complete active economic/source proof without lock inversion; no unsafe precheck, no release of writer during economic work or native callback, no authority expansion. Stage A held/Stage B NO-START unchanged.
