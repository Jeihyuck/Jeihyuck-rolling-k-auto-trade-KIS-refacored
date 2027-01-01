# KR #777 current final-skip diagnostic parity — isolated evidence only

Source: Dual-Agent exact 206e2604104f1d5dd9d1e824fb200cf9ad9238f2, merged #777 e9e245bdbc05dab3bd53f4f8683dd55cd4b4579d. Approved Compact-Core d232515e7375610fc4e94e9bcbdd788dbb818827. Validation b5691544b643d8dfb5eeeaf9f36617c1bc65a96a, [actual run 53156751090](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53156751090), job164607963631 success. Independent High source review pass.

Original five DA tests execute actual ACTIVE practice parity router/final audit with synthetic evidence: known unresolved above and below TP, genuine below threshold, missing quote and separate funnel. V4 exact original isolated KR runtime fixture: native-shaped current TP1 qty2, fake lost ACK, runtime/pool reopen. Actual pending rows preserved.

| Input | Current durable NO_ORDER reason (PG and SQLite) |
| --- | --- |
| known unresolved, high109 | KR_NATIVE_UNRESOLVED_SELL |
| known unresolved, low101 | KR_NATIVE_UNRESOLVED_SELL |
| knowingly optimistic unresolved=False, high109 | KR_NATIVE_STAGE_TERMINAL_UNPROVEN |
| knowingly optimistic unresolved=False, low101 | KR_NATIVE_PROTECTION_NOT_TRIGGERED |
| healthy low101 | KR_NATIVE_PROTECTION_NOT_TRIGGERED |
| absent quote-owner provenance | KR_NATIVE_PROTECTION_UNPROVEN |

All 12 cases retain the exact reason in durable NO_ORDER after reopen, qty0, no authority, no new target reservation/dispatch, immutable prior action/attempt/reservation/journal/ACK/receipt/custody/economics/outcome rows. Separate actual existing healthy hard-stop10 fake ACK observed once and duplicate permit rejected; not original native ACK bind/fill or concurrent real worker. Direct typed quote fixture, no authenticated live WS/KIS.

Source locus: `kr_pb1_native_proposal.propose_pb1_protection` checks supplied unresolved flag before policy thresholds; `kr_session_runtime.reserve_pb1_protection` retains proposal.status in `finish_kr_protection_no_order`. The current precise known BLOCK reason is not overwritten by generic HOLD. A deliberately wrong false flag below threshold is **not** an authoritative healthy observation: current d232 generic NOT_TRIGGERED is ambiguous although order/economic safety remains. This is not proof of an operating caller defect, no PG read required in the normal low path solely for this report.

Actual stacked Draft #84367a1a3c094711f593991592b198c383dc060df7b independently owns native KR loop. #8453b34b90aaae2e6a674f4abe4c1109ba1cd338229 explicitly records generic NOT_TRIGGERED ambiguity and only seals a canonical native first-TP threshold HOLD after exact no-pending action/receipt/reservation/outcome and current custody/owner/source proof; generic/unverified remains no canonical positive coverage. Both held/unmerged; no #842/#838 prerequisite waiver. **No independent product candidate, new DB work, ownership integration, authority, merge, deployment or formal acceptance.** The future trusted producer/worker must distinguish known unresolved from unavailable/false caller input; evaluate actual same source before considering diagnostic promotion.
