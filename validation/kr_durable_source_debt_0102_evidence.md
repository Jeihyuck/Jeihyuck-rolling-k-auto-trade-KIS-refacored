# Validation-only KR durable source correction marker and native BUY gates — HOLD / NO-START product

Date: 2027-01-02. Exact held #851 base `23f069b9394dca2d09f2a7a877154c0269263fd4`; prior overlap evidence `6c8493162bb7f8d7e3dc0285217474e429e897ee`; baseline original source gap `69d0c10b2e32ccc8838c972a9d4f35cf1385a713`, Actions run [53238805927](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53238805927), 10/10 success, evidence `1b280ffba2e589a532d2a218645b76d7989e4d56`. Current product/held runtime unmodified; six validation artifact modules and isolated test only. Candidate source `d0a48951070614214e33845b475b01d2ee3f2683`; workflow `a10f1208dab78933ace8ead14f5929af4b2ea7d1`; Actions [53241388898](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53241388898) **30/30 SUCCESS**, 24 selected dynamic-source cases + six exact unchanged existing held #851 default cases, each separate PostgreSQL16 service. Independent High static PASS validation-only. Prior source candidates `15f7a82e0a3a2f5f7958be64e32f42cfc1a9b412`, `b1264eff554aa7619146ac5274c3fb445865f35d` held before CI due concrete lower-path bypass, source/evidence commitment, CURRENT/local publication, full omitted-page capture and pre-reserve link rehash loopholes. Final exact review closed these in isolated protocol, no product scope.

## Baseline vs candidate

Original exact held #851 baseline: genuine original DA fake HTTP parser/capture 17 GET/17 unique original IDs, target completed old 25→24 at actual source interval6.219802979s, replayed capture into held V4 callback; all 9 correction-known reserve/arm/final 5/10/15+8 passed actual original fake BUY2 despite local _valid_entry blocked, no target ACK/fill; independent hard SELL10 gross940. Candidate dynamic actual held V4 original KisAPI minute parser inside owned callback only after committed READING, exact dummy configured account and owner, same geometry (38 initial native minutes per candidate; source captures fresh overlap or target correction), actual response UUID/immutable fake raw/body/index and host UTC + independent continuous projected KST per fixture phase. Baseline captured source vs dynamic candidate differ; semantic adverse comparison only, **not paired wall-clock performance**. No real KIS, credentials, actual orders, authenticated source, production DB/schema, PR, merge or deploy. Actual dynamic source requests 597 across24 cases, target71, selected local fake BUY4 (three positive and final_busy only), sibling fake SELL24, all actual external orders0. Each sibling hard10 gross940 with actual native-shaped partial/full and duplicate APPLIED; each positive BUY2 gross49 partial/full replay. Positive target current BUY sent, later real fake-source correction BLOCKED, original historical ACK/receipt still accepted; no current source recheck on historical settlement.

## Exact mechanism and controls

- Validation modules `validation/kr_source_debt_candidate/trader/compact_core_v4/`: `native_minute_source_debt_diagnostic.py` begin L247 row-only NOWAIT pre-read commit, commit_local L288 after original staged local state, cash_request/consume L302/L310 exact one-use current connection+txn request, complete L352 immutable link and source CAS, _witness L390 exact private immutable original link, local committed plan and active read barrier, hold_claim/hold_attempt L429/L434 fresh SHARE NOWAIT under existing writer. Source marker READING before actual fake GET, no GET if failed/uncertain precommit or busy, immutable current-ticket full set including omitted whole known contradiction (BLOCKED), empty/old replay/unknown (UNPROVEN) and exact old active nonce; future restart selected mode refuses prior history. Source-side max128 fixture captures, per-symbol local event proof≤390. No source row lock across fake GET. Source final SHARE held across existing writer-held fake submit, no physical atomicity/real authentication claim.
- `owned_native_minute_entry.py` _apply_overlap L200 / step L290; `native_minute_overlap_diagnostic.py` plan L146; durable CURRENT cannot qualify old event before successful local stage commit. Postcomplete simulated unknown response with durable CURRENT and actual paused callback denies old event; then UNPROVEN. Exact source link rehash prior to reserve denied; after reserve coherent rehash of link+both marker columns denied against unchanged native original evidence. Mode table in existing gateway's disposable metadata prevents modified-default and direct generic lower ordinary PB1 reserve/arm bypass, including actual pre-mode unmarked cash reservation; dual marker+base stripped still selected and default deny. Old unmodified/mixed binary unsupported; no claim universal activation race prevention.
- `buy_cash_gate.py` reserve_initial_buy L167; `buy_decision_handoff.py` reserve_then_complete L244: existing lane→writer lock order, one exact lower request, typed rollback after original cash reserve if source correction/new busy proof, no cash/attempt/outcome/DONE leak. Native evidence domain hash commits exact original evidence base + source witness; original frozen proof/ACK dict unchanged. `buy_preio_fence.py` _source_debt_current L219, arm L234 and dispatch_fake L261: existing guards and journal first; SHARE NOWAIT after writer. Arm deny retains CREATED, no journal; final permit spent retains POSSIBLE_SEND/UNRESOLVED, no pretend no-send/retry. Known source correction before reserve/arm/final all target fake0 at 5/10/15. Final source marker lock busy while actual fake callback holds original writer+SHARE, no new GET, later actual coherent source retry. Prior committed source old state current retained if actual precommit failure and no source acquisition; source row explicitly locked to prove late typed economic rollback. Precommit, unknown commit, complete unknown, stale ticket, lower-mode, restart, omission and exact replay actual controls all pass.

## Exact actual result log rows

|Held|Mode|Final marker|All/target GET|Fake target BUY|Sibling fake boundary ms|Adverse fresh quote wall ms|Case phase wall ms|Job|
|--:|---|---|---:|--:|--:|--:|--:|---:|
|5|arm|BLOCKED|24/3|0|111.938|435.701|576.172|164877254613|
|5|complete_unknown|UNPROVEN|24/3|0|134.304|n/a|500.092|164877254750|
|5|controls|CURRENT|24/3|0|126.553|n/a|692.125|164877254703|
|5|empty|UNPROVEN|23/2|0|114.217|n/a|351.618|164877254890|
|5|final|BLOCKED|24/3|0|73.023|392.817|493.997|164877254733|
|5|final_busy|CURRENT|31/3|1|180.474|n/a|1326.530|164877254692|
|5|lower_existing|CURRENT|16/2|0|123.655|n/a|344.490|164877254763|
|5|old_replay|UNPROVEN|23/2|0|250.685|n/a|696.371|164877254754|
|5|omitted_page|BLOCKED|25/4|0|159.030|n/a|436.953|164877254444|
|5|positive|BLOCKED|32/4|1|125.253|n/a|1109.454|164877254742|
|5|precommit|CURRENT|23/2|0|175.390|n/a|506.399|164877254434|
|5|reserve|BLOCKED|24/3|0|168.607|178.793|653.964|164877254738|
|5|reserve_post|BLOCKED|24/3|0|105.746|360.220|631.518|164877254705|
|5|unknown|READING|23/2|0|211.350|n/a|431.406|164877254711|
|10|arm|BLOCKED|24/3|0|105.823|452.035|736.904|164877254762|
|10|controls|CURRENT|24/3|0|130.431|n/a|718.457|164877254966|
|10|final|BLOCKED|24/3|0|163.772|530.377|763.118|164877254681|
|10|positive|BLOCKED|32/4|1|128.661|n/a|1000.106|164877254708|
|10|reserve|BLOCKED|24/3|0|136.042|176.525|638.769|164877254472|
|15|arm|BLOCKED|24/3|0|107.948|656.284|891.175|164877254649|
|15|controls|CURRENT|25/3|0|126.712|n/a|760.986|164877254825|
|15|final|BLOCKED|24/3|0|137.387|512.054|776.387|164877254809|
|15|positive|BLOCKED|32/4|1|112.495|n/a|970.146|164877254724|
|15|reserve|BLOCKED|24/3|0|145.458|175.817|639.728|164877254655|

All case-specific raw marker fields including marker phase vectors saved in adjacent JSON. Scope: source mark timestamps, local fake source HTTP/retry, PostgreSQL local callback, and original native-shaped synthetic market clock. Not real exchange latency, actual broker fees, operating speed or whole Tick. `phase_wall_ms` includes heterogeneous adverse controls, sibling/receipt/restart, and is not a matched performance gate.

## Actual diagnostic timing (ms)

|Metric|n|Mean|P50|P95 nearest rank|Max|
|---|--:|--:|--:|--:|--:|
|source_initial_marker_occupancy|192|32.258|23.173|109.456|139.076|
|source_normal_marker_occupancy|194|17.110|16.463|26.914|62.600|
|source_begin_return|406|10.691|5.396|39.035|91.534|
|source_complete_return|389|7.402|5.871|19.631|47.491|
|sibling|24|139.790|128.661|211.350|250.685|
|adverse_quote_wall|10|387.062|392.817|656.284|656.284|
|phase_wall|24|693.619|653.964|1109.454|1326.530|

Successful initial marker READING→complete return includes intentional initial target-first peer wait. Normal subsequent successful marker occupancy excludes deliberate paused target at three controls, excludes failed/unknown completion, includes coherent peer pages in correction-labelled pass; not transport/server SLA. Deliberate paused target occupancy 5/10/15 = 5:193.933, 10:210.142, 15:189.350 ms; sibling fake protection proceeded before fake source release. Candidate marker begin success timing includes transaction/connection and local capture, completion timing includes original plan DB work and actual return. Marker NOWAIT row contention demonstrated, not table-level DDL/checkout hard deadline; source-only transaction uses bounded 75/25ms statement/lock settings, does not extend existing tighter settings, source proof in existing economic writer has no new whole-statement bound. All 10 explicitly time-checked adverse gates quote wall ≤ 656.284 ms (original source age1s plus3s exact native budget); no operating clock/auth proof.

## HOLD / NO-START

1. Authentic source/owned driver dependency (#851 and other held prerequisites) not established, old unmodified/mixed release binary could bypass mode, no production schema/activation governance. No product registration.
2. A normal source read may temporarily mark READING while old exact source event remains locally valid. Actual 3 controls proved old current entry denied before reserve during paused GET, original source returns coherent CURRENT with same witness after completion, no target fake/reservation, sibling protection unaffected. Original held pending_head L348+ returns ENTRY_ACTIVE_CLAIM_REVIEW_REQUIRED for CLAIMED and no automatic continuation/retirement; prototype does not change ownership or infer safe no-send. Intentional source failure blocks current symbol sticky; active old claim can block new peers. **Liveness not ready**; need separately validated bounded exact same-claim continuation or pristine no-economic CAS requeue, not generic finish or retry of possibly sent.
3. No matched whole 5/10/15+8 performance nonregression vs dynamic original unguarded workload; candidate normal source occupancy measured actual local fake only. No live KIS, auth, no actual operating authority, no Tick speed claim. Preserve all previous held candidates and original source gap evidence.
