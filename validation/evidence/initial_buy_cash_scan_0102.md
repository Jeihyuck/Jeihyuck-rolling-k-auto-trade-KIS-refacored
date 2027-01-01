# US ordinary initial BUY reservation diagnostic — 2027-01-02 KST
Validation only, exact approved compact d232515e7375610fc4e94e9bcbdd788dbb818827. No product source changes.
- Original ecd0e1b85908a7d2ff3f77b04b1055bf88df6ef4 push 53192662746 failed workflow syntax before jobs; source labels also had overlapping identifiers cash/cash_reservation. No favorable measurements discarded.
- Corrected control-only d93ece7b46800a2b6c37af585d77203c1ed77eaf [53192707882] all 11 original cash tests plus actual stacked six failure-precedence denials, restore and exact replay passed; no dispatch. Inherited invalid workflow zero jobs on this head separate.
- Corrected native-profile-only 3b258e77e13c19b1a3f0d418f28da7c12fcadde4 [53192742032] 3/3 actual jobs, 24/24 lifecycle cases (5/10/15 holdings + original 8 candidate synthetic native quote/policy evaluations). D independent High exact controls and instrumentation static PASS. Original managed #527 unchanged (no projection candidate).
- Empty full lifecycle: 1 BUY native fake +1 independent SELL fake, actual normalized native ACK + partial/full economic application, every duplicate exact. Charged peer: 2 BUY+1 SELL, same complete source/slot/risk policy; orphan/malformed peer subsequent pre-I/O denial, BUY fake0, healthy SELL1 and verified economics. Initial reserve precedes adverse post-reserve corruption.
- Inner actual reserve runs original same writer/cash/custody root transaction; ordered writer/cash/custody row locks3/reserve, exact no extra checkout, 1 reserve and 1 slot INSERT; original action/attempt writes, no authority expansion. SQL callbacks include observer overhead; whole is controlled native fixture wall, not live Tick.

| old load | empty inner mean/P95 ms | empty outer handoff mean | empty whole mean/P95 | peer inner mean/P95 | peer outer handoff | peer whole mean/P95 |
|---|---|---|---|---|---|---|
|5|17.309/17.829|33.123|420.612/450.230|47.915/90.407|73.191|524.897/591.282|
|10|18.087/20.021|33.923|541.791/609.929|25.594/26.626|54.732|602.912/629.133|
|15|21.601/23.105|43.783|736.925/771.901|33.679/33.912|72.041|861.170/874.006|

Empty SELECT15, locks3, DML5, reserve SELECT4, grouped slot1; peer two reserves SELECT29, locks6, DML9, reserve SELECT7, grouped slot2. Four buy-reservation reads contain untracked, global exact attempt, same-symbol pending, sum all account outstanding (including old epochs); second omits untracked when existing budget. Example observed four actual callbacks only 0.89–1.11ms, second three 0.49–0.79ms. The 5-peer tail includes one ~90ms observed inner outlier; regex table-label instrumentation contributes CPU. No material expected whole gain from fusing one/two reads, no speculative code or PR. Exact failure order and no authority preserved. No KIS/network/operating DB, merge/deploy/real order or formal acceptance.
