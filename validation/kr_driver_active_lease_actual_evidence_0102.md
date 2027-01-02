# Isolated selected active-driver lease marker — actual 27/27, validation only

2027-01-02 UTC. Original held #851: `23f069b9394dca2d09f2a7a877154c0269263fd4`. Prior baseline [run 53284980320](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53284980320) 1/1 reproduced a legitimate pre-activation REPEATABLE READ snapshot allowing original generic retire despite marker ACTIVE, then fresh acquisition rejected. Initial diagnostic `2a3d71a74c3c02fda0ec8b2c4b76ca75738f3530` preserved. Corrected source `2c0c23724ded4aa4e10ed160a7e420fef6d16dc6`; actual fixture `b05fca0527f8142392de8d6486ee8f99e0d0a86d`; workflow `6a83ad529e4feea06c4aa3cdde185717c34db1a5`; [actual run 53285521401](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53285521401) **27/27 independent isolated PG16 services, no skip**, independent High exact static GO before CI. No operating branch changes.

- Correction: existing credential→owner locks first; same-value exact credential-token and owner-term UPDATEs, each affected row1, advance both registry MVCC tuple versions without semantic identity/cooldown change before ACTIVE insertion. In three loads actual original old RR generic retire and four raw release operations each serialize-fail 40001, both xmin changed and semantic rows unchanged. Actual three RC waiting releases after marker commit rejected 23514. Normal old generic retire and 7 direct semantic changes/deletes denied while ACTIVE (three loads). No broad event mutation trigger.
- Selected driver start activation known before original workers launched; exact Thread identities and successful launches; stop requires actual original join and exact same physical fixture closed; receiver self-stop cannot release active worker lease. Pending/ambiguous activation, unknown launch, unproven close/contention persistence, rollback after marker/owner DML retain old ownership; local terminal commit-unknown does not claim STOPPED despite actual durable terminal. No retry/TTL recovery.
- 22 independently acquired term2 fixtures actual healthy fake SELL qty10 / gross940, native ACK/partial/full/replay, no adverse old order. Normal 5/10/15 each real original fake native GET parser 16 calls, old source callback1, no old reserve/dispatch. Actual tests use synthetic account/market/clock/fake transport, not KIS authentication or real orders. Separate run 53285670572 default-only stock29 pending at this evidence commit.
- Residuals: unmarked old source bypass reproduced; coherent raw marker terminal mutation accepted in rollback demonstrates DB consistency not authority, privileged SQL/DDL and uncooperating scope not fenced. Marker only exact selected fixture with no mixed activation or real process/source auth. Actual all joins/close are in process only. No product, migration, deployment, order, or operating readiness. Timings descriptive isolated fixture; no same-input paired speed claim. No external network.

|Case|Held|Marker|Old local stop|SourceGET|New qty10 fake|New reserve→fake ms|Fixture elapsed ms|
|---|---:|---|---|---:|---:|---:|---:|
|activation_after_commit_unknown|5|ACTIVE|START_UNPROVEN|0|0|—|20.07|
|activation_rollback|5|absent|START_UNPROVEN|0|0|—|30.09|
|close_exception|5|RETIRED|STOPPED|4|1|69.94|682.15|
|close_unknown|5|RETIRED|STOPPED|4|1|35.68|542.36|
|close_unknown|10|RETIRED|STOPPED|4|1|47.84|873.05|
|close_unknown|15|RETIRED|STOPPED|4|1|61.25|1237.84|
|contention|5|RETIRED|STOPPED|4|1|39.51|615.63|
|external_retire_active|5|RETIRED|STOPPED|4|1|55.09|648.34|
|external_retire_active|10|RETIRED|STOPPED|4|1|63.26|956.31|
|external_retire_active|15|RETIRED|STOPPED|4|1|44.38|1124.61|
|launch_unknown|5|ACTIVE|STOP_UNPROVEN|0|0|—|65.13|
|legacy_unmarked|5|absent|STOP_UNPROVEN|16|1|145.95|952.33|
|normal|5|RETIRED|STOPPED|16|1|58.39|919.24|
|normal|10|RETIRED|STOPPED|16|1|59.73|1082.79|
|normal|15|RETIRED|STOPPED|16|1|43.05|1302.19|
|receiver_self_stop|5|RETIRED|STOPPED|4|1|55.87|669.35|
|rr_stale|5|RETIRED|STOPPED|4|1|58.39|750.28|
|rr_stale|10|RETIRED|STOPPED|4|1|58.00|956.95|
|rr_stale|15|RETIRED|STOPPED|4|1|64.89|1265.95|
|simultaneous_stop|5|RETIRED|STOPPED|4|1|61.20|569.33|
|start_pending|5|RETIRED|STOPPED|0|1|59.65|282.76|
|stop_pending|5|RETIRED|STOPPED|4|1|34.80|570.80|
|stop_pending|10|RETIRED|STOPPED|4|1|47.14|909.89|
|stop_pending|15|RETIRED|STOPPED|4|1|45.30|1082.27|
|terminal_after_commit_unknown|5|RETIRED|STOP_UNPROVEN|4|1|55.16|665.04|
|terminal_marker_rollback|5|ACTIVE|STOP_UNPROVEN|4|0|—|451.14|
|terminal_owner_rollback|5|ACTIVE|STOP_UNPROVEN|4|0|—|478.73|

## Exact redacted marker records

```json
[
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "activation_after_commit_unknown",
    "edges": {
      "marker_durable_active": true,
      "no_threads_on_activation_unproven": true,
      "old_exact_retire_23514": true
    },
    "elapsed_ms": 20.06669200000033,
    "final_credential_token_matches_old": true,
    "final_registry_active": true,
    "final_registry_term": 1,
    "holds": 5,
    "marker_state": "ACTIVE",
    "new_healthy_fake": null,
    "new_healthy_gross": null,
    "new_healthy_reserve_to_fake_ms": null,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "START_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 0
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "activation_rollback",
    "edges": {
      "marker_durable_active": false,
      "no_threads_on_activation_unproven": true
    },
    "elapsed_ms": 30.091339999984257,
    "final_credential_token_matches_old": true,
    "final_registry_active": true,
    "final_registry_term": 1,
    "holds": 5,
    "marker_state": null,
    "new_healthy_fake": null,
    "new_healthy_gross": null,
    "new_healthy_reserve_to_fake_ms": null,
    "old_callbacks": 0,
    "old_physical_closed": false,
    "old_stop": "START_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 0
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "close_exception",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "unproven_close_keeps_owner": true
    },
    "elapsed_ms": 682.1460099999967,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 69.93597000000307,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "close_unknown",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "unproven_close_keeps_owner": true
    },
    "elapsed_ms": 542.3595429999892,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 35.67572699999744,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "close_unknown",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "unproven_close_keeps_owner": true
    },
    "elapsed_ms": 873.0502499999915,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 10,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 47.84383699998784,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "close_unknown",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "unproven_close_keeps_owner": true
    },
    "elapsed_ms": 1237.8354500000341,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 15,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 61.246378000021195,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "contention",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "contention_persist_failure_keeps_owner": true,
      "original_credential_cooldown_preserved": true
    },
    "elapsed_ms": 615.6268400000044,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 39.50941899999805,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "external_retire_active",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "direct_release_denials": [
        "owner-release",
        "owner-identity",
        "owner-delete",
        "credential-release",
        "credential-delete",
        "marker-identity",
        "marker-delete"
      ],
      "old_exact_retire_23514": true,
      "raw_coherent_terminal_consistency_not_auth": true
    },
    "elapsed_ms": 648.3445670000094,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 55.09133399999655,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "external_retire_active",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "direct_release_denials": [
        "owner-release",
        "owner-identity",
        "owner-delete",
        "credential-release",
        "credential-delete",
        "marker-identity",
        "marker-delete"
      ],
      "old_exact_retire_23514": true,
      "raw_coherent_terminal_consistency_not_auth": true
    },
    "elapsed_ms": 956.3121620000032,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 10,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 63.263483000000065,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "external_retire_active",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "direct_release_denials": [
        "owner-release",
        "owner-identity",
        "owner-delete",
        "credential-release",
        "credential-delete",
        "marker-identity",
        "marker-delete"
      ],
      "old_exact_retire_23514": true,
      "raw_coherent_terminal_consistency_not_auth": true
    },
    "elapsed_ms": 1124.6116679999432,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 15,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 44.37806900000396,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "launch_unknown",
    "edges": {
      "old_exact_retire_23514": true,
      "unknown_launch_retains_marker": true
    },
    "elapsed_ms": 65.13104100000078,
    "final_credential_token_matches_old": true,
    "final_registry_active": true,
    "final_registry_term": 1,
    "holds": 5,
    "marker_state": "ACTIVE",
    "new_healthy_fake": null,
    "new_healthy_gross": null,
    "new_healthy_reserve_to_fake_ms": null,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOP_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 0
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "legacy_unmarked",
    "edges": {
      "legacy_unmarked_stale_source_bypass_remains": true
    },
    "elapsed_ms": 952.3319749999928,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": null,
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 145.95015000000444,
    "old_callbacks": 1,
    "old_physical_closed": true,
    "old_stop": "STOP_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 16
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "normal",
    "edges": {
      "actual_all_threads_joined_physical_closed": true
    },
    "elapsed_ms": 919.2401990000008,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 58.39348300000324,
    "old_callbacks": 1,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 16
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "normal",
    "edges": {
      "actual_all_threads_joined_physical_closed": true
    },
    "elapsed_ms": 1082.7910550000013,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 10,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 59.73378899999204,
    "old_callbacks": 1,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 16
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "normal",
    "edges": {
      "actual_all_threads_joined_physical_closed": true
    },
    "elapsed_ms": 1302.18613400001,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 15,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 43.04720700000075,
    "old_callbacks": 1,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 16
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "receiver_self_stop",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true,
      "receiver_closed_before_driver_join": true
    },
    "elapsed_ms": 669.3477160000043,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 55.86609700000622,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "rr_stale",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_rr_serialization_denials": [
        "original-retire",
        "owner-update",
        "owner-delete",
        "credential-update",
        "credential-delete"
      ],
      "actual_source_join_pending": true,
      "both_registry_tuple_versions_advanced_identity_unchanged": true,
      "old_exact_retire_23514": true
    },
    "elapsed_ms": 750.277381999993,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 58.3920159999991,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "rr_stale",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_rr_serialization_denials": [
        "original-retire",
        "owner-update",
        "owner-delete",
        "credential-update",
        "credential-delete"
      ],
      "actual_source_join_pending": true,
      "both_registry_tuple_versions_advanced_identity_unchanged": true,
      "old_exact_retire_23514": true
    },
    "elapsed_ms": 956.9492939999975,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 10,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 58.00315699998748,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "rr_stale",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_rr_serialization_denials": [
        "original-retire",
        "owner-update",
        "owner-delete",
        "credential-update",
        "credential-delete"
      ],
      "actual_source_join_pending": true,
      "both_registry_tuple_versions_advanced_identity_unchanged": true,
      "old_exact_retire_23514": true
    },
    "elapsed_ms": 1265.9477449999913,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 15,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 64.88832600000194,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "simultaneous_stop",
    "edges": {
      "actual_concurrent_stop_fenced": true
    },
    "elapsed_ms": 569.3261179999922,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 61.201460999996016,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "start_pending",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_rc_registry_waiters_denied_after_commit": [
        "retire",
        "owner",
        "credential"
      ],
      "actual_stop_during_marker_commit": true
    },
    "elapsed_ms": 282.7593120000529,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 59.65261999995164,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 0
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "stop_pending",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true
    },
    "elapsed_ms": 570.7954179999888,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 34.79593899999145,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "stop_pending",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true
    },
    "elapsed_ms": 909.8867419999976,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 10,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 47.14246399998956,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "stop_pending",
    "edges": {
      "actual_all_threads_joined_physical_closed": true,
      "actual_source_join_pending": true
    },
    "elapsed_ms": 1082.2715410000114,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 15,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 45.303965999977436,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOPPED",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "terminal_after_commit_unknown",
    "edges": {
      "actual_source_join_pending": true,
      "terminal_commit_durable_local_ack_unknown": true
    },
    "elapsed_ms": 665.0392900000952,
    "final_credential_token_matches_old": false,
    "final_registry_active": false,
    "final_registry_term": 2,
    "holds": 5,
    "marker_state": "RETIRED",
    "new_healthy_fake": 1,
    "new_healthy_gross": 940,
    "new_healthy_reserve_to_fake_ms": 55.16449799984002,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOP_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "terminal_marker_rollback",
    "edges": {
      "actual_source_join_pending": true,
      "terminal_fault_all_rows_rolled_back": "marker"
    },
    "elapsed_ms": 451.14057699998966,
    "final_credential_token_matches_old": true,
    "final_registry_active": true,
    "final_registry_term": 1,
    "holds": 5,
    "marker_state": "ACTIVE",
    "new_healthy_fake": null,
    "new_healthy_gross": null,
    "new_healthy_reserve_to_fake_ms": null,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOP_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  },
  {
    "actual_orders": 0,
    "candidates": 8,
    "case": "terminal_owner_rollback",
    "edges": {
      "actual_source_join_pending": true,
      "terminal_fault_all_rows_rolled_back": "owner"
    },
    "elapsed_ms": 478.73447900001054,
    "final_credential_token_matches_old": true,
    "final_registry_active": true,
    "final_registry_term": 1,
    "holds": 5,
    "marker_state": "ACTIVE",
    "new_healthy_fake": null,
    "new_healthy_gross": null,
    "new_healthy_reserve_to_fake_ms": null,
    "old_callbacks": 0,
    "old_physical_closed": true,
    "old_stop": "STOP_UNPROVEN",
    "old_threads_alive": 0,
    "production": false,
    "source_auth": false,
    "source_gets": 4
  }
]
```
