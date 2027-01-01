# #484 retained KR original ACK mutable-source baseline (validation only)

Approved compact-core d232515e7375610fc4e94e9bcbdd788dbb818827 unchanged. Exact baseline 26836ac02c503e1cf702aa861e6841cd37d326b7, Actions 53181651538: direct 164686518879 PASS 4, historical 164686518340 PASS 9; original-controls 164686518717 FAILED fixture expected8 but exact original class has9. Separate workflow-only 4b1b29fb210da595bcdae34d7106ca21ea807c6e Actions53181749593, job164686819737 PASS all9 original tests. Neither result superseded or erased.

All tests actual approved native-shaped PB1 SELL qty2 retained original intent and fake lost ACK, current close runtime/pool restart. Six false ACK-only bindings under deterministic local mutation seams: partial→full after real expected book SHA; exact target amendment changed to other order after expected amendment SHA; direct and historical response ODNO or status mutation after identity/status check, at digest boundary. Valid original direct/full historical accepted. Pre-hash changed book/amendment and partial/amendment/status denied. Accepted original broker ID321 but mismatched retained proof/receipt SHA or book/amendment identity. Durable attempt ACKED authoritative; no economic application, fill evidence, receipt, cash, custody, reservation, dispatch journal mutation or additional fake request. Baseline did not assert exact action fields; candidate must. Historical persisted ACK proof includes selected row, not whole book/amendment SHA. Independent High diagnostic source review PASS. No observed production mutation, no actual KIS auth, no HMM/Nano recovery, no merge/deployment/operations. This is distinct from separately held raw native settlement-book mutation candidate.

Actual log-derived per-case markers:
```json
[
  {
    "mode": "direct-normal",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "direct-pre-status",
    "accepted": false,
    "status": null,
    "deny": "KR_RETAINED_ORIGINAL_ACK_UNPROVEN",
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": false,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "direct-response-number",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": false,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "direct-response-status",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": false,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "historical-full",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "partial-control",
    "accepted": false,
    "status": null,
    "deny": "KR_RETAINED_ORIGINAL_ACK_UNPROVEN",
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "partial-before-sha",
    "accepted": false,
    "status": null,
    "deny": "KR_RETAINED_ORIGINAL_ACK_UNPROVEN",
    "original_book_match": false,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "partial-after-sha",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": false,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "amend-control",
    "accepted": false,
    "status": null,
    "deny": "KR_RETAINED_ORIGINAL_ACK_UNPROVEN",
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "amend-before-sha",
    "accepted": false,
    "status": null,
    "deny": "KR_RETAINED_ORIGINAL_ACK_UNPROVEN",
    "original_book_match": true,
    "original_amendment_match": false,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "amend-after-sha",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": false,
    "original_receipt_match": true,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "historical-response-number",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": false,
    "econ": true,
    "additional_fake": 0
  },
  {
    "mode": "historical-response-status",
    "accepted": true,
    "status": "ACK_BOUND_NO_DISPATCH",
    "deny": null,
    "original_book_match": true,
    "original_amendment_match": true,
    "original_receipt_match": false,
    "econ": true,
    "additional_fake": 0
  }
]
```
