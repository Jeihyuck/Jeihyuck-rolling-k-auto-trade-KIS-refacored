# Original KR hard-stop residual after orderable-limited full settlement — actual 3/3

2027-01-02 UTC; exact held original #851 `23f069b9394dca2d09f2a7a877154c0269263fd4`, original runtime unchanged. Prior actual 30/30 hard-poll evidence `3a22cccfeebeaeb319c20cbe3143ccd11b3dfb00`. Exact inherited fixture `dd19a042d4052413c27aa5f4f28ddf7c58e473f6`; residual fixture `0f5ceef3329e52872259b10636f9e20ad0b44df5`; independent High exact static GO; [actual run 53289532852](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53289532852) 3/3 disposable PG16 isolated cases; each 5/10/15 held and actual eight original fake native minute sources, 16 distinct parser IDs. No live auth/order or operating data.

**Actual reproducible original semantic blockage, all three loads:**

1. Original current complete native-shaped source holding10/orderable3, old qty10 native proposal denied KR_NATIVE_CUSTODY_CHANGED, newly independently derived current proof native hard qty3 actually fake-dispatched; original raw native ACK, partial1/full3 and duplicate APPLIED. Gross282. Original action `SELL:HARD_STOP:FULL_EXIT` (no action instance) target3, cumulative3, remaining0, SATISFIED, active attempt absent; exact authoritative old terminal filled3. Actual local custody holding7/orderable3/uncertain true after fill (not current broker orderability).
2. Distinct genuinely later original complete synthetic account source holding7/orderable7 matches actual local ledger residual7. Original custody refresh valid with new revision/snapshot/current source token+digest, local quantity7/orderable7/uncertain false. Fresh actual native quote and tick, independently reconstructed original scoped HoldingProof and position qty7/orderable7, same exact original lifecycle/contract.
3. Recorded actual ORIGINAL runtime proposal, not a fabricated authority: `KR_NATIVE_PROTECTION_PROPOSED`, holding7/orderable7/qty7, same exact original FULL_EXIT semantic action key, instance None. Recorded actual ORIGINAL execution claim acquire requested7: **acquired false, reason action_not_retryable** (old SATISFIED target3). Original runtime returns **SEMANTIC_CLAIM_BLOCKED**; durable new advisory NO_ORDER with exact same reason. No new action/attempt/reservation/journal/ACK/receipt/fake; prior action target/cumulative/remaining and terminal economics unchanged, actual conflict counter +1 only. Fresh current target remains physical holding7 and current orderable7 (no fake residual order).
4. Independent healthy sibling on same current native source actual hard SELL10 gross940 with native ACK/partial/full/replay. Across cases 6 applications (3× target3, 3× sibling10), 12 unique receipt/economic evidence rows, no duplicate economics and no residual fake. Native source chronology synthetic fixture; no operating failure inference or authenticated KIS truth.

This is an actual local architecture/policy parity gap: initial physical orderable-limited request3 became the semantic full-exit target3 rather than intended residual exposure10. Do not automatically expand/retry or mutate old SATISFIED action; any prospective version distinguishing initial full logical target and physical requested quantity, or separate legacy remediation, requires independent source/authority design and approval. No product, migration, deployment, or order change. Descriptive whole/priority timing only, no speed comparison.

|Held|First action target/filled/remaining|Residual fresh actual holding/orderable|Original proposed qty|Actual acquire reason|Residual fake|Final target holding|Sibling postfake ms|Whole ms|
|---:|---|---|---:|---|---:|---:|---:|---:|
|5|3/3/0|7/7|7|action_not_retryable|0|7|63.58|1438.50|
|10|3/3/0|7/7|7|action_not_retryable|0|7|95.42|1535.23|
|15|3/3/0|7/7|7|action_not_retryable|0|7|90.70|2064.71|

```json
[
  {
    "actual_claim": {
      "acquired": false,
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "reason": "action_not_retryable",
      "requested": 7
    },
    "actual_orders": 0,
    "actual_proposal": {
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "holding": 7,
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "orderable": 7,
      "qty": 7,
      "status": "KR_NATIVE_PROTECTION_PROPOSED"
    },
    "candidates": 8,
    "economics": [
      [
        "SELL",
        3,
        "282.00000000"
      ],
      [
        "SELL",
        10,
        "940.00000000"
      ]
    ],
    "final_conflict_delta": 1,
    "final_target_holding": 7,
    "first_action": [
      "SATISFIED",
      3,
      3,
      0,
      null
    ],
    "first_fake": 1,
    "first_local": [
      7,
      3,
      true
    ],
    "first_terminal": [
      3,
      3,
      true
    ],
    "holds": 5,
    "prior_action_state": "SATISFIED",
    "prior_cumulative": 3,
    "prior_remaining": 0,
    "prior_target": 3,
    "production": false,
    "residual_current": [
      7,
      7,
      false
    ],
    "residual_fake": 0,
    "residual_status": "SEMANTIC_CLAIM_BLOCKED",
    "sibling_fake": 1,
    "sibling_postfake_ms": 63.58016899999086,
    "source_auth": false,
    "source_observations": [
      {
        "observed": "2026-12-24T09:38:02+09:00",
        "physical_rows": 5,
        "rows": "17e26ff0634714afeb83c44f0263d41f69f4e8070967fa6730f82d7cab46a7b3",
        "shape": "orderable3"
      },
      {
        "observed": "2026-12-24T09:38:05+09:00",
        "physical_rows": 5,
        "rows": "3fee631d21849a5268d9ffc57b8dcf6cd3c12a3ee0d71f56ade927ef97fa8637",
        "shape": "residual7"
      }
    ],
    "whole_ms": 1438.5044630000011
  },
  {
    "actual_claim": {
      "acquired": false,
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "reason": "action_not_retryable",
      "requested": 7
    },
    "actual_orders": 0,
    "actual_proposal": {
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "holding": 7,
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "orderable": 7,
      "qty": 7,
      "status": "KR_NATIVE_PROTECTION_PROPOSED"
    },
    "candidates": 8,
    "economics": [
      [
        "SELL",
        3,
        "282.00000000"
      ],
      [
        "SELL",
        10,
        "940.00000000"
      ]
    ],
    "final_conflict_delta": 1,
    "final_target_holding": 7,
    "first_action": [
      "SATISFIED",
      3,
      3,
      0,
      null
    ],
    "first_fake": 1,
    "first_local": [
      7,
      3,
      true
    ],
    "first_terminal": [
      3,
      3,
      true
    ],
    "holds": 10,
    "prior_action_state": "SATISFIED",
    "prior_cumulative": 3,
    "prior_remaining": 0,
    "prior_target": 3,
    "production": false,
    "residual_current": [
      7,
      7,
      false
    ],
    "residual_fake": 0,
    "residual_status": "SEMANTIC_CLAIM_BLOCKED",
    "sibling_fake": 1,
    "sibling_postfake_ms": 95.41771300000335,
    "source_auth": false,
    "source_observations": [
      {
        "observed": "2026-12-24T09:38:02+09:00",
        "physical_rows": 10,
        "rows": "ab2cd95986df5012f83263d8ca8453dec36408686c25232c5808f1e7765376e9",
        "shape": "orderable3"
      },
      {
        "observed": "2026-12-24T09:38:05+09:00",
        "physical_rows": 10,
        "rows": "58b6a7e45ba6697ff0a7561e6b4d759b7e844b67b47e9a7ae40f264b2ff547ca",
        "shape": "residual7"
      }
    ],
    "whole_ms": 1535.2278560000059
  },
  {
    "actual_claim": {
      "acquired": false,
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "reason": "action_not_retryable",
      "requested": 7
    },
    "actual_orders": 0,
    "actual_proposal": {
      "action": "SELL:HARD_STOP:FULL_EXIT",
      "holding": 7,
      "instance": null,
      "key": "0d2bd070a098b14a327e92c90ffcb63ee78d8cca27ea129fe5a9d403818c2ee0",
      "orderable": 7,
      "qty": 7,
      "status": "KR_NATIVE_PROTECTION_PROPOSED"
    },
    "candidates": 8,
    "economics": [
      [
        "SELL",
        3,
        "282.00000000"
      ],
      [
        "SELL",
        10,
        "940.00000000"
      ]
    ],
    "final_conflict_delta": 1,
    "final_target_holding": 7,
    "first_action": [
      "SATISFIED",
      3,
      3,
      0,
      null
    ],
    "first_fake": 1,
    "first_local": [
      7,
      3,
      true
    ],
    "first_terminal": [
      3,
      3,
      true
    ],
    "holds": 15,
    "prior_action_state": "SATISFIED",
    "prior_cumulative": 3,
    "prior_remaining": 0,
    "prior_target": 3,
    "production": false,
    "residual_current": [
      7,
      7,
      false
    ],
    "residual_fake": 0,
    "residual_status": "SEMANTIC_CLAIM_BLOCKED",
    "sibling_fake": 1,
    "sibling_postfake_ms": 90.69834999999671,
    "source_auth": false,
    "source_observations": [
      {
        "observed": "2026-12-24T09:38:02+09:00",
        "physical_rows": 15,
        "rows": "c215289636a88d64368d72902078f35d5986e351b0775941de2a14e2b83249f7",
        "shape": "orderable3"
      },
      {
        "observed": "2026-12-24T09:38:05+09:00",
        "physical_rows": 15,
        "rows": "ae41820e6d9373385e97fb13542fa1b5f7174489fba99e86e18e02fc35e72292",
        "shape": "residual7"
      }
    ],
    "whole_ms": 2064.709585000003
  }
]
```
