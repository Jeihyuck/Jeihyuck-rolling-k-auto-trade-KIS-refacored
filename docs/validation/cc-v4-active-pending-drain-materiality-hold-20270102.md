# Actual first-time native US PENDING receipt drain residency — HOLD
2027-01-02 KST. Approved exact `d232515e7375610fc4e94e9bcbdd788dbb818827`; validation only `5b5ffca4cbc5e552d24f52e3ed1a6cb5e8da9843`; [run53218898852](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53218898852) **3/3 SUCCESS**, jobs 164804607385, 164804607588, 164804607671. Independent High static PASS. No product/source/schema/authority change. Distinct from #825/#826 exact APPLIED terminal replay DRAFTs, #827 merged receive and #877 terminal KR BUY proof, prior claim/update and settlement insert profiles.

## Actual source
Approved `us_receipt_runtime.py` drain L103–130 opens exact physical receipt row/read, verifies body SHA/scope, then linked proof separately reads original outcome/reservation/journal; module-local original BUY/SELL inbox drain rereads exact receipt before `settle_atomic`. Existing locked application, claim, owner, custody, cash and receipt finalizer unchanged. Trace actual wrapper/link/lower preflight/module-local atomic function, nested inclusive timings subtracted to avoid double count, thread CPU, exact SQL/checkout; writer completion→SQLAlchemy commit event is lower-bound not actual server commit return.

18 actual native-shaped isolated lifecycle cases, each n=5/10/15 initially held+8 original prepared candidate advisories and selected current BUY2, actual n−2 initial SELL then current BUY→partial/full→cash/custody/roster→remaining sibling SELL10 partial/full, raw original native-shaped ACK/receipt and duplicate/no economics. One extra BUY duplicate after runtime/pool reopen. Three retained plain and three profiled per n, fixed alternating order. **360 first-time native PENDING drain calls total =180 profile+180 plain**; profiled189 APPLIED replays separate. Plain still contains inherited cash comparison instrumentation and both redirect output; not bare market tick. Depth deep leaves two originally held before later BUY; no concurrent priority/writer claim, sibling quote-to-fake stops before ACK/fill. Exact stock source and economic hash equal in six cases per load; no real KIS or actual trading-floor speed/activation.

## Actual mean milliseconds across profiled samples
| Initial holds | First SELL+BUY per sample | First drains total | Three preflight phases | Share drain | Share whole | Atomic writer held→commit event total | Plain→profile whole | Plain→profile sibling fake |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 8+2 | 132.335 | 24.719 | 18.67% | 1.90% | 78.891 | 1296.190→1298.277 | 27.664→27.015 |
| 10 | 18+2 | 360.968 | 62.417 | 17.29% | 1.65% | 219.279 | 3756.731→3789.043 | 39.151→126.200 |
| 15 | 28+2 | 390.280 | 69.995 | 17.93% | 1.52% | 233.640 | 4566.532→4606.919 | 27.973→28.861 |

| Initial holds | Route/status | Calls | Wrapper ms / SQL/checkouts | Link ms / SQL/checkouts | Lower preflight ms / SQL/checkouts | Atomic ms / SQL/checkouts |
|---:|---|---:|---:|---:|---:|---:|
| 5 | first:SELL | 8 | 5.883 / 8/8 | 8.950 / 8/8 | 4.843 / 8/8 | 83.283 / 192/8 |
| 5 | first:BUY | 2 | 1.648 / 2/2 | 2.060 / 2/2 | 1.334 / 2/2 | 24.333 / 54/2 |
| 5 | replay:SELL | 8 | 5.114 / 8/8 | 7.435 / 8/8 | 4.459 / 8/8 | 0.000 / 0/0 |
| 5 | replay:BUY | 3 | 2.898 / 3/3 | 4.144 / 3/3 | 1.979 / 3/3 | 0.000 / 0/0 |
| 10 | first:SELL | 18 | 18.104 / 18/18 | 23.744 / 18/18 | 14.467 / 18/18 | 266.167 / 432/18 |
| 10 | first:BUY | 2 | 1.963 / 2/2 | 2.523 / 2/2 | 1.615 / 2/2 | 32.384 / 54/2 |
| 10 | replay:SELL | 18 | 16.121 / 18/18 | 24.098 / 18/18 | 14.151 / 18/18 | 0.000 / 0/0 |
| 10 | replay:BUY | 3 | 3.876 / 3/3 | 5.711 / 3/3 | 2.643 / 3/3 | 0.000 / 0/0 |
| 15 | first:SELL | 28 | 21.841 / 28/28 | 27.636 / 28/28 | 16.482 / 28/28 | 300.218 / 672/28 |
| 15 | first:BUY | 2 | 1.326 / 2/2 | 1.729 / 2/2 | 0.982 / 2/2 | 20.067 / 54/2 |
| 15 | replay:SELL | 28 | 18.352 / 28/28 | 26.785 / 28/28 | 15.871 / 28/28 | 0.000 / 0/0 |
| 15 | replay:BUY | 3 | 2.902 / 3/3 | 3.944 / 3/3 | 1.769 / 3/3 | 0.000 / 0/0 |

First PENDING 3 separate preflight reads/checkout before atomic, exact 24 atomic SQL per SELL or27 per BUY. Ordinary APPLIED duplicate reads exactly three but not economic; no candidate for terminal path already held separately. Whole profile trace variation retained especially n10 sibling126.200ms vs plain39.151, not caused or improved by code (no modified runtime). Entire preflight outside writer, 17–19% first drain but 1.52–1.90% whole; even deleting it all would be small and unsafe, reducing a checkout only smaller. Atomic total79–234ms writer at sampled lifecycle, not independent system queue wait; current producer/transport ownership remains held.

## Decision
HOLD/no source candidate. Combining wrapper connections could preserve two fresh statements and old lower reread, but cannot justify actual whole/priority improvement from these measurements. Do not reuse validation rows across writer acquisition or callback/DML; exact first-time fill proof and replay semantics unchanged. No rerun, no result caching, no PR, deployment, merge or operating action.
