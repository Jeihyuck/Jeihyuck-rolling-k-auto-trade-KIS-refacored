# KR same-owner native cumulative volume continuity baseline
**Actual isolated source gap, no product or order authority.** Current approved `d232515e7375610fc4e94e9bcbdd788dbb818827` unchanged. Exact baseline `53c975387ca1eed0daaf2302ca8835329d805ba6`, [run53229625805](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53229625805) actual4/4 SUCCESS and independent High static PASS. 33 PG (11 cases per 5/10/15 fixture holds plus 8 candidate native completed opening paths) and original native ingress/volume12 controls, no skips.

## Proven source gap
`trader/compact_core_v4/native_ws_ingress.py:149–172` uses actual native KR [13] cumulative and [6] VWAP; accepted immutable native quote same local gate generation, date and symbol. `SharedQuoteStore` current source ordering is not cumulative continuity. `trader/compact_core_v4/kr_ws_volume.py:30–45` reads current quote then calls original `build_kr_volume_proof`; exact shared DA206e/V4d232 policy blob c2c284b9, original `trader/kr/volume_proof.py:219–228` explicitly FAILED cumulative_volume_decreased when supplied verified previous. Current `buy_decision_handoff.py:65–98` optional default previous_cumulative=None; no native owner-local prior source retained in the proof consumer. Actual prior accepted 13000, one second later accepted 12345 same date/symbol/owner/ACK and native clock. The old event remains generation-current sequence range, not latest or fresh status. Default original volume VERIFIED and target reserve linked, but supplying exact actual retained prior13000 gives original FAILED and reserve0. This is original policy continuity not an assertion a lower broker cumulative must always be wrong; a reset/correction may be legitimate, no evidence of actual KIS source/auth.

Target only cash reservation/attempt on positive cases. No target arm, fake transport, receipt, application/evidence or real order. Same 7 peer advisories PENDING, independent actual current protected sibling086280 fake SELL10 lost ACK then original typed ACK and cumulative4/10 gross940, duplicate drain replay once, existing target rows unchanged. 5/10/15 fixture holding/8 actual native bar input cohort; extra healthy held/candidate quotes admitted, not claim all assessed or candidate policy/actual market scheduler. Synthetic verified setup/trigger/daily/cash/ownership and local native WS parser ACK, no external authenticated source. Reopen runtime/engine same retained local gate, not a true process or source restart. New local generation retired old gate and current new source only, not durable owner registry proof. Foreign-symbol = same owner other symbol, not foreign account. Later volume13500 current control is original default behavior not proven correction or sticky recovery policy.

|Holdings|Mode|Prior raw volume|Latest raw volume|Explicit prior|Target reserve|Reserve ms|Sibling boundary ms|
|---:|---|---:|---:|---:|---:|---:|---:|
|5|decrease-default|13000|12345|none|1|19.942|62.286|
|5|decrease-explicit|13000|12345|13000|0|0.207|357.287|
|5|increase-default|12000|12345|none|1|20.563|45.876|
|5|increase-explicit|12000|12345|12000|1|21.213|45.130|
|5|repeat-explicit|12345|12345|12345|1|20.301|44.759|
|5|invalid-prior|unknown|12345|none|1|20.177|45.757|
|5|prior-date|unknown|12345|none|1|20.526|49.942|
|5|foreign-symbol|13000|12345|none|1|19.694|44.401|
|5|new-generation|13000|12345|none|1|20.014|43.898|
|5|regression-recovery|13000|13500|none|1|20.338|44.828|
|5|reopen|13000|12345|none|1|29.587|51.610|
|10|decrease-default|13000|12345|none|1|17.874|56.915|
|10|decrease-explicit|13000|12345|13000|0|0.191|41.090|
|10|increase-default|12000|12345|none|1|17.217|37.147|
|10|increase-explicit|12000|12345|12000|1|17.130|36.016|
|10|repeat-explicit|12345|12345|12345|1|19.977|36.234|
|10|invalid-prior|unknown|12345|none|1|17.045|40.440|
|10|prior-date|unknown|12345|none|1|17.092|40.515|
|10|foreign-symbol|13000|12345|none|1|16.790|36.602|
|10|new-generation|13000|12345|none|1|20.389|39.854|
|10|regression-recovery|13000|13500|none|1|18.358|39.267|
|10|reopen|13000|12345|none|1|25.687|37.979|
|15|decrease-default|13000|12345|none|1|26.563|78.127|
|15|decrease-explicit|13000|12345|13000|0|0.267|61.780|
|15|increase-default|12000|12345|none|1|26.313|58.383|
|15|increase-explicit|12000|12345|12000|1|26.766|61.527|
|15|repeat-explicit|12345|12345|12345|1|26.384|56.723|
|15|invalid-prior|unknown|12345|none|1|26.405|56.429|
|15|prior-date|unknown|12345|none|1|25.072|54.584|
|15|foreign-symbol|13000|12345|none|1|25.556|69.988|
|15|new-generation|13000|12345|none|1|27.267|55.333|
|15|regression-recovery|13000|13500|none|1|29.741|58.887|
|15|reopen|13000|12345|none|1|39.132|59.800|

Wall timings single actual fixture per cell, no benchmark acceptance, all modes include native opening and held/candidate ingress, sibling boundary from claim to fake only. No deliberate fill on target. Example sibling5 explicit outlier357ms preserved, not causal latency claim.

## Next design gate
Only known same owner/generation/date/symbol accepted source regression should make the corresponding volume proof unverified, with exact atomic current quote/proven prior continuity, price-only protective SELL and receipts unaffected. Preserve original caller previous and original conditions; no inference after new owner/date/restart, ambiguous correction remains unproven. Current minute advisory and retained native BUY timing hash do not independently expose exact native quote source binding to every arm/dispatch; reserve-only correction cannot claim send safety. Need independent design and actual full source/ownership+same-load before any code promotion. No product/PR/merge/deploy/operating DB or orders.
