# Current US lower exact risk rollover scaling — 2027-01-02 KST
Validation only; approved compact d232515e7375610fc4e94e9bcbdd788dbb818827 product unchanged. Exact 17e398ce4a5e693c5d4056efb53adbfde26d2377 [53193782484]: original6 RiskRefreshTests PASS, all 36 separately identified clean/profile cases (12/load) PASS, then each controlled overlap stopped on fixture replay assertion after sibling economics. Current cash change correctly causes original stale BEFORE journal replay. No clean result rerun/discard. Corrected f6f8a95edd3ba9c81a18f38f0b21cf0f1e8057a5 [53193928550] corrected overlap/corrupt-only 3/3, six cases PASS. Independent High D source and correction static PASS.
- Lower original synthetic complete ownership/account inputs, n=5/10/15 preexisting holdings, eight candidate symbols including k=1/2/8 actually reserve/arm/one FakeTransport each, all sent before any new cash revision, exact normalized native-shaped ACK and partial1/full3 receipts, duplicate0, $57 debit+$1 fee and independently supplied synthetic terminal cash snapshot per order; exact custody3/3 after actual refresh. No terminal row manufacturing. Actual risk rollover examines n+k positive holding bindings and k charged same-digest terminal attempts.
- Each clean path exact risk rollover current status, same old immutable claim/receipt/ACK/economic/custody/cash/action/attempt rows, new budget + journal1, exact replay ALREADY_APPLIED. Actual corruption of last terminal attempt authoritative flag denies, no journal/mutation, restore then exact positive.
- Corrected overlap actual real PG pg_blocking_pids shows sibling protective lower reservation waiting writer while rollover holds it, then original rollover commits, separate sibling reserve, replay while cash current ALREADY_APPLIED, original fake SELL1+ACK/partial/full gross930 and duplicate0. Afterwards actual cash uncertain/revision changed, replay stale (journal and budget unchanged). Deliberately controlled wait not ordinary latency.
- Plain three reps per n/k; instrumented separate one per n/k. Writer time is actual writer acquisition to SQLAlchemy commit event (before DBAPI commit), lower bound on writer duration. Original source all 4 per-attempt terminal SELECTs plus optional cancellation, N ownership reads; no claim live source or current prepared orchestration (no actual automatic entry-risk refresh caller found).

| initial holdings n | actual newly settled k | plain mean/P95 ms | profile ms | SQL count | positive binding SELECTs | profile SQL callback ms | writer→commit-event ms |
|---|---|---|---|---|---|---|---|
|5|1|12.903/14.190|12.957|22|6|4.209|11.783|
|5|2|13.739/14.896|15.773|27|7|5.821|14.694|
|5|8|26.180/28.935|28.744|57|13|12.186|27.627|
|10|1|16.481/16.975|18.203|27|11|7.338|17.079|
|10|2|18.618/18.890|20.462|32|12|8.839|19.334|
|10|8|31.610/32.988|34.252|62|18|16.696|33.048|
|15|1|15.208/15.595|16.506|32|16|6.303|15.525|
|15|2|16.985/17.404|16.792|37|17|7.062|15.769|
|15|8|25.775/26.971|26.879|67|23|12.561|25.939|

Controlled rollover wall 5/10/15:101.032/63.466/98.582ms incl injected monitor wait; real writer edge + sibling full economics each. Corrupt restore actual final accepted wall24.932/21.480/31.479ms (not timed denied branch alone). No throughput/SLA or live WS/authenticated KIS/operating account claim.
Potential bounded PG exact ownership/terminal projection design independently High conditional PASS on exact caller-owned writer+cash and PK/source/status semantics, original fallback; not implemented or product-ready, lower-only current role. All historical slot claims retained; no index/migration or operating DB changes. No merge/deploy/real order/formal practice credit.

### Current prepared consumer source audit / NO-START
Exact approved d232 package directory enumerated 122 Python files and retrieved all122 exact blob hashes. Reference scan for IsolatedEntryRiskRefresh / EntryRiskRefreshProof / entry_risk_refresh / projected_risk / parse_projected_exposure / risk_refreshes found only four files:
- buy_cash_gate.py f1a7b53a0889cb5e9564c8fee24b0cc92a613deb line158 table.
- entry_risk_refresh.py dd6deea5b273870baf2db5abf6beb5eea12ed1c2 lines20/46/52/89 pure lower entry.
- us_entry_policy.py 0b586647e007b9eff2462268c21b9db7fc2eef3f lines15/30/119 passes caller-provided projected risk to parser; snapshot+holdings digest and slot identity depend on current inputs.
- us_projected_exposure.py d6a27da3a299d7bde96ce9dc93936c98169d7d84 line80 parser validates caller complete, matching timestamp and supplied witness/exposure/caps; no source producer/authentication.
No runtime consumer in this package (not a proof of no arbitrary external caller). Exact original PreparedLifecycle (test blob a61a5f48010c98e1485a021ae50fd119c27a7543 lines294–419) demonstrates terminal ordinary BUY native-shaped WS→actual fake/ACK/partial/full→cash/custody→runtime reopen/new held roster→actual fresh complete balance and canonical HOLD for each new holding. It never invokes risk refresh, and original policy fixture (blob 1ce20f6dfe9814ac727ec515f16082d0c0a25e0e line37 onward) supplies a static synthetic projected_risk empty exposures/caps and verified flags/witness, not authenticated fresh projection/available-slot producer. Re-stamping this fixture or reconstructing exposure from archived fills would not establish an authorized original same-source transition. NO-START on batching/integration; exact lower evidence retained, no new consumer/strategy/order authority.