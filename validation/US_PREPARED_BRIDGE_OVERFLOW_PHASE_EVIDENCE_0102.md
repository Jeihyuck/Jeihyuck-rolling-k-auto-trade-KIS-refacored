# Exact known-loss marker-boundary test and local/fresh DB phase attribution

Exact test-only d2e228e7cac990793d35e449be1f021ecac3dc8c, product unchanged from a9bbb0e3e855f4be02c1056a6c47a1f90e89fce9; [actual run53166729974](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53166729974) 6/6 successful jobs. Independent High static PASS. Prior first strict whole5 failure and 36 focused passes preserved; this is not a whole gate waiver or approval.

## Actual marker boundary
3 loads ×2 paired control modes. On actual bridge cap overflow after accepted fresh hard-stop native quote qty10, deterministic reentrant true original fake wire subscription reject/re-ACK occurs between bridge accepted/current check and private local debt marker. Same actual owner, original event now noncurrent after revoke, marker still added; both old retained queue inputs explicitly fenced; genuine later native HOLD under same owner. BUY0, urgent SELL1 qty10/gross930/APPLIED2, cash uncertain true all3. Matched no-drop same-generation actual re-ACK + fresh HOLD remains BUY1/SELL1, APPLIED4, cash uncertain true all3 (overflow0, no degraded). This tests exact interleaving, not all physical concurrent publication-to-marker or post-final guard-to-transport orderings. No new authority or old loss assessed.

## Phase-only randomized balanced profiling
Each independent hosted Ubuntu job has own disposable PG16, exact detached d232 vs candidate in same job. Original stock running separately (different runner/PG; host scheduling variability may remain). 12 pairs/load randomized balanced (2 prespecified warmups, 10 retained). Each fresh same-input original prepared 5/10/15 ordinary holdings +8 candidates and all native source/advisory/BUY/SELL/receipt economics. Under exact writer, 10 fresh original full `current()` proof reads per fixture, each actual original proof `live(rt)` local predicate 100 times: raw wall/thread-CPU 1,000 calls per fixture; not cached authority or new order, diagnostic only. Exact SQL and whole economics equal per matched fixture. Table P95 is nearest rank of 10 per-fixture means (not market event P95).

|n|Local final wall mean µs old→candidate|Local CPU mean µs|Local wall fixture-mean P95 µs|Fresh full DB proof mean ms|Fresh DB P95 ms|
|---:|---:|---:|---:|---:|---:|
|5|18.906→17.108|19.060→17.263|19.624→21.296|6.133→6.292|6.308→7.223|
|10|26.405→21.759|26.604→21.933|27.816→21.936|5.382→5.278|5.837→5.686|
|15|38.181→31.054|38.399→31.273|38.989→31.390|6.105→6.107|6.451→6.495|

Local wall paired wins9/10,10/10,10/10; local mean -9.5%/-17.6%/-18.7%. Actual full DB CPU mean4.611→4.716 /4.146→4.064 /4.715→4.705ms. No evidence that local known-loss atomic check increases mean invocation cost. Full DB proof costs mixed, cannot attribute prior whole5 +11.01ms or P95+22.79ms exclusively to local source. Do not claim no whole regress or live market speed; strict earlier5 failed, higher reliability whole gate still absent. No additional micro-optimization or source promotion based on this phase. Actual focused+stock and performance status separate.
