# Held #851 KR correction during in-flight native entry — actual baseline 2027-01-02

Exact approved V4 d232515e7375610fc4e94e9bcbdd788dbb818827 unchanged; held #851 original runtime 23f069b9394dca2d09f2a7a877154c0269263fd4. Previous coherent source overlap diagnostic evidence6c8493162bb7f8d7e3dc0285217474e429e897ee was validation-only. New baseline artifacts06d7407c04e91b1cf5beab3edbb31fdd07a531d5 D High static PASS; actual69d0c10b2e32ccc8838c972a9d4f35cf1385a713 run53238805927 **10/10 SUCCESS**. Original DA206e actual fake session native17 GET/17 genuine original request UUID, 8 source symbols initial native rows + exact target corrected old minute close25→24; real source interval6.219802979s with one continuous synthetic KST clock anchored monotonic; capture immutable raw body/actual request params/row original parser clock, source SHA256022a35b3ba92b1595c8eb38cd34ebabded81e269040d7e962f2298edc061dfb0. Numeric synthetic practice account exact local fixture scope constructed fresh before DB seed. Actual V4 source callback replays captured original native records (does not itself issue actual fake GET), original owned #851 native ENTRY callback and native quote/strategy reserve/arm/final gateway unchanged, 8 frozen candidate advisories. Worker due virtual cadence phase explicit; captured original source clocks not restamped. Actual correction local source blocked BEFORE in-flight ENTRY callback resumed; current native quote original deadline maintained, actual quote→fake wall ≤2s in all9. Native callback target still fake BUY2, FAKE_ACK_LOST/UNRESOLVED, deliberately no target ACK or fill. Distinct pre-boundary actual states: reserve absent; arm CREATED/reserved2; final UNRESOLVED/POSSIBLE_SEND. Actual healthy 5/10/15 native HOLD and independent sibling hard SELL10 fake before target resume, seller ACK+raw partial4/full10 gross940 and 2 APPLIED receipts/replay after target fake, exact custody/cash/app/evidence. No operating/live source/auth, production DB, real order, product or PR. This demonstrates local #851 source _valid_entry checked before callback does not reach current reserve/arm/final fences; not a current operating incident or proof of actual broker sale. D design accepted validation-only durable correction protocol next; source/auth/mixed owner activation gate unresolved.

```json
[
  {
    "id": 164869299067,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "reserve",
    "fake_target_buy": 1,
    "healthy_hold": 5,
    "holds": 5,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 127.63649699999746,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 91.63379500000701,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": null,
      "journal": null,
      "reserved": null
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299095,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "reserve",
    "fake_target_buy": 1,
    "healthy_hold": 10,
    "holds": 10,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 236.03687400000695,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 136.4911020000079,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": null,
      "journal": null,
      "reserved": null
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299103,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "arm",
    "fake_target_buy": 1,
    "healthy_hold": 10,
    "holds": 10,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 362.68821000000173,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 113.67598900000075,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "CREATED",
        null
      ],
      "journal": null,
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299118,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "arm",
    "fake_target_buy": 1,
    "healthy_hold": 15,
    "holds": 15,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 370.0051059999936,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 106.60943199999906,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "CREATED",
        null
      ],
      "journal": null,
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299131,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "reserve",
    "fake_target_buy": 1,
    "healthy_hold": 15,
    "holds": 15,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 261.36218700003155,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 168.88276500003485,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": null,
      "journal": null,
      "reserved": null
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299134,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "final",
    "fake_target_buy": 1,
    "healthy_hold": 10,
    "holds": 10,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 383.65916600000105,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 106.2186099999991,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "POSSIBLE_SEND",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299148,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "final",
    "fake_target_buy": 1,
    "healthy_hold": 15,
    "holds": 15,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 326.53014499999244,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 96.10243399998808,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "POSSIBLE_SEND",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299158,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "arm",
    "fake_target_buy": 1,
    "healthy_hold": 5,
    "holds": 5,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 317.7365219999899,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 83.18980800001441,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "CREATED",
        null
      ],
      "journal": null,
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  },
  {
    "id": 164869299169,
    "active_candidates": 8,
    "actual_correction": true,
    "actual_source_interval_sec": 6.219802979,
    "boundary": "final",
    "fake_target_buy": 1,
    "healthy_hold": 5,
    "holds": 5,
    "local_source_blocked_before_resume": true,
    "no_target_ack_or_fill": true,
    "prior_quote_deadline_unchanged": true,
    "quote_wall_age_ms": 467.8126080000027,
    "receipts": 2,
    "replay": true,
    "sibling_fake_sell": 1,
    "sibling_gross": 940,
    "sibling_ms": 166.25214399999777,
    "source_auth": false,
    "target_state_after": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "FAKE_ACK_LOST",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "target_state_before": {
      "attempt": [
        "UNRESOLVED",
        null
      ],
      "journal": "POSSIBLE_SEND",
      "reserved": [
        2,
        0,
        false
      ]
    },
    "virtual_worker_cadence": true
  }
]
```
