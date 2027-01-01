# Approved #527 US managed BUY pre-I/O current risk read baseline — validation only

Exact3b3330f325f60991b40d65c04da1120cee41df3c from approved d232 unchanged; Actions53191200060 all4 SUCCESS. Native jobs 24 isolated full prepared lifecycle fixtures 5/10/15 holdings +8 actual native-shaped frozen candidate evaluations: empty one BUY reserved/arm/fake + SELL and actual ACK/partial/full receipts; peer actual two candidate reserves under same original slot/exposure capacity (same synthetic sector/score/ATR source), both arm/fake before fill, actual two BUY + SELL economics; orphan/malformed active charge blocks BUY, healthy independent SELL actual receipts. Eight original RiskPreIOTests unchanged +8 sentinel native lower controls (missing budget, missing claim, neither managed, malformed null group/notional and over capacity deny; original foreign account/other digest ghost ignored). D independent High static PASS. No authentic market score/account data, live KIS, real order, source or policy changes.

Original check_risk_before_fake_send under actual same connection active transaction after identified writer and cash FOR UPDATE. Six fresh read-only SQL per successful managed BUY arm/final: slot budget, current globally anchored claim, full account custody, account pending/conflict receipt, invalid/orphan active BUY charge, grouped peers. Empty12/peer24 total SELECT, orphan/malformed5 target arm before grouped. Actual risk mean n5/10/15 empty9.56/8.29/10.83ms, peer15.95/15.02/20.60; approximately15–20% arm+send and 2–3% full native fixture. Peer per-call total about3.99/3.75/5.15ms, SQL callback wall1.40/1.38/2.07ms (remaining includes Python query construction, processing and proof). Whole includes original source/holds and actual economic operations, not live Tick or operating latency. Charged peer slot identity candidate-specific evidence excluded by existing common capacity digest; no invented external policy.

Design proposal pending independent review/approval: PG valid managed ordinary one fresh coherent typed UNION ALL with independent budget/current claim/rows/guard sentinel/grouped tags; preserve empty/missing/orphan/null/invalid/ordering semantics and old fallback for generic/invalid/SQLite, no cached rows/authority or policy. Existing #832 coverage, #837 final candidate quote, #839 recovery separate. No PR/operations.

Actual raw per-case profiling summaries:
```json
[
  {
    "n": 15,
    "result": {
      "empty": {
        "risk": {
          "mean": 10.834878333333332,
          "p95": 11.647925999999998,
          "raw": [
            10.556044,
            10.300665,
            11.647925999999998
          ]
        },
        "cpu": {
          "mean": 8.083962333333334,
          "p95": 8.880276,
          "raw": [
            7.806861,
            7.56475,
            8.880276
          ]
        },
        "arm_send": {
          "mean": 74.94034466666668,
          "p95": 104.024664,
          "raw": [
            60.673291000000006,
            60.123079000000004,
            104.024664
          ]
        },
        "whole": {
          "mean": 786.5047696666667,
          "p95": 821.073618,
          "raw": [
            821.073618,
            735.683382,
            802.757309
          ]
        },
        "risk_sql": [
          12,
          12,
          12
        ],
        "risk_calls": [
          2,
          2,
          2
        ],
        "buy_fake": 1,
        "all_samples": [
          {
            "n": 15,
            "mode": "empty",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.268832
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.237394
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.302065
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.27789
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.452436
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.304099
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.048718,
                "cpu_ms": 4.670601
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.271348
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.25704
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.310661
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.29384
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.414074
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.29982
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.507326,
                "cpu_ms": 3.13626
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 36.276831,
                "cpu_ms": 26.731367
              },
              {
                "phase": "send_a",
                "wall_ms": 24.39646,
                "cpu_ms": 17.474725
              }
            ],
            "whole_sql": {
              "checkout": 121,
              "sql": 597,
              "lock": 219,
              "dml": 117
            },
            "whole_ms": 821.073618,
            "auth": false
          },
          {
            "n": 15,
            "mode": "empty",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.242113
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.23551
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.32618
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.2834
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.461592
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.33179
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.940646,
                "cpu_ms": 4.564715
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.264425
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245008
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.326868
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.295822
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.397192
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.326189
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.360019,
                "cpu_ms": 3.000035
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 35.327736,
                "cpu_ms": 25.900787
              },
              {
                "phase": "send_a",
                "wall_ms": 24.795343,
                "cpu_ms": 17.493361
              }
            ],
            "whole_sql": {
              "checkout": 121,
              "sql": 597,
              "lock": 219,
              "dml": 117
            },
            "whole_ms": 735.683382,
            "auth": false
          },
          {
            "n": 15,
            "mode": "empty",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.268051
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.233247
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.300372
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.275775
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.474667
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.312154
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 7.307782,
                "cpu_ms": 5.915286
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.256169
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.25693
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.319277
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.279513
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.431526
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.299139
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.340144,
                "cpu_ms": 2.96499
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 79.889165,
                "cpu_ms": 70.082874
              },
              {
                "phase": "send_a",
                "wall_ms": 24.135499,
                "cpu_ms": 17.331037
              }
            ],
            "whole_sql": {
              "checkout": 121,
              "sql": 597,
              "lock": 219,
              "dml": 117
            },
            "whole_ms": 802.757309,
            "auth": false
          }
        ]
      },
      "peer": {
        "risk": {
          "mean": 20.60156866666667,
          "p95": 21.824822,
          "raw": [
            21.824822,
            19.028836000000002,
            20.951048
          ]
        },
        "cpu": {
          "mean": 14.125157,
          "p95": 15.522983,
          "raw": [
            13.262349,
            13.590139,
            15.522983
          ]
        },
        "arm_send": {
          "mean": 115.371687,
          "p95": 116.209187,
          "raw": [
            116.209187,
            113.920946,
            115.984928
          ]
        },
        "whole": {
          "mean": 922.003951,
          "p95": 954.564349,
          "raw": [
            954.564349,
            907.071541,
            904.375963
          ]
        },
        "risk_sql": [
          24,
          24,
          24
        ],
        "risk_calls": [
          4,
          4,
          4
        ],
        "buy_fake": 2,
        "all_samples": [
          {
            "n": 15,
            "mode": "peer",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.2622
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.257702
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.310571
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.311984
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.479877
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.341859
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.170836,
                "cpu_ms": 4.643573
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.272459
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.261369
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.302075
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.301173
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.432358
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.34247
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.38561,
                "cpu_ms": 2.932118
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.257301
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 3.022119
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.298969
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.285934
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.416458
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.293618
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 7.023681,
                "cpu_ms": 2.885914
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.279853
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247853
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.307475
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.318315
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.423662
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.316712
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.244695,
                "cpu_ms": 2.800744
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 35.788488,
                "cpu_ms": 26.0073
              },
              {
                "phase": "arm_b",
                "wall_ms": 30.314113,
                "cpu_ms": 20.90069
              },
              {
                "phase": "send_a",
                "wall_ms": 26.574822,
                "cpu_ms": 16.857404
              },
              {
                "phase": "send_b",
                "wall_ms": 23.531764,
                "cpu_ms": 16.438602
              }
            ],
            "whole_sql": {
              "checkout": 147,
              "sql": 785,
              "lock": 280,
              "dml": 151
            },
            "whole_ms": 954.564349,
            "auth": false
          },
          {
            "n": 15,
            "mode": "peer",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.280114
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.271037
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.314719
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.264815
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.503451
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.315239
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.347978,
                "cpu_ms": 4.8421
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.269103
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.228037
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.287279
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.290894
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.415066
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.29946
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.263873,
                "cpu_ms": 2.937178
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245049
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.226794
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.302486
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.277269
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.39079
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.300963
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.119301,
                "cpu_ms": 2.827616
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.238656
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247533
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.273611
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.29395
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.396451
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.331049
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.297684,
                "cpu_ms": 2.983245
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 36.384335,
                "cpu_ms": 26.364479
              },
              {
                "phase": "arm_b",
                "wall_ms": 30.516267,
                "cpu_ms": 21.179823
              },
              {
                "phase": "send_a",
                "wall_ms": 23.309999,
                "cpu_ms": 16.496752
              },
              {
                "phase": "send_b",
                "wall_ms": 23.710345,
                "cpu_ms": 16.788396
              }
            ],
            "whole_sql": {
              "checkout": 147,
              "sql": 785,
              "lock": 280,
              "dml": 151
            },
            "whole_ms": 907.071541,
            "auth": false
          },
          {
            "n": 15,
            "mode": "peer",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.243976
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.250829
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.318405
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.27301
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.483263
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.331991
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.210625,
                "cpu_ms": 4.763153
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.272881
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.223268
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.307826
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.285203
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.37448
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.327723
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.178284,
                "cpu_ms": 4.827575
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.243695
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.258022
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.290823
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.26746
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.394687
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.307365
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.239933,
                "cpu_ms": 2.928804
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.239398
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247001
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.303346
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.264835
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.395729
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.324306
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.322206,
                "cpu_ms": 3.003451
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 35.363608,
                "cpu_ms": 26.148054
              },
              {
                "phase": "arm_b",
                "wall_ms": 32.663529,
                "cpu_ms": 23.476734
              },
              {
                "phase": "send_a",
                "wall_ms": 24.165815,
                "cpu_ms": 17.311031
              },
              {
                "phase": "send_b",
                "wall_ms": 23.791976,
                "cpu_ms": 17.006059
              }
            ],
            "whole_sql": {
              "checkout": 147,
              "sql": 785,
              "lock": 280,
              "dml": 151
            },
            "whole_ms": 904.375963,
            "auth": false
          }
        ]
      },
      "orphan": {
        "risk": {
          "mean": 4.787615,
          "p95": 4.787615,
          "raw": [
            4.787615
          ]
        },
        "cpu": {
          "mean": 3.618531,
          "p95": 3.618531,
          "raw": [
            3.618531
          ]
        },
        "arm_send": {
          "mean": 13.216225,
          "p95": 13.216225,
          "raw": [
            13.216225
          ]
        },
        "whole": {
          "mean": 659.892299,
          "p95": 659.892299,
          "raw": [
            659.892299
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 15,
            "mode": "orphan",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245749
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.283941
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.281516
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.267711
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.451214
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 4.787615,
                "cpu_ms": 3.618531
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 13.216225,
                "cpu_ms": 9.244102
              }
            ],
            "whole_sql": {
              "checkout": 103,
              "sql": 490,
              "lock": 173,
              "dml": 98
            },
            "whole_ms": 659.892299,
            "auth": false
          }
        ]
      },
      "malformed": {
        "risk": {
          "mean": 5.062584,
          "p95": 5.062584,
          "raw": [
            5.062584
          ]
        },
        "cpu": {
          "mean": 3.933167,
          "p95": 3.933167,
          "raw": [
            3.933167
          ]
        },
        "arm_send": {
          "mean": 13.644035,
          "p95": 13.644035,
          "raw": [
            13.644035
          ]
        },
        "whole": {
          "mean": 667.942251,
          "p95": 667.942251,
          "raw": [
            667.942251
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 15,
            "mode": "malformed",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.234177
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.224129
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.298568
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.274814
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.474367
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 5.062584,
                "cpu_ms": 3.933167
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 13.644035,
                "cpu_ms": 9.904458
              }
            ],
            "whole_sql": {
              "checkout": 103,
              "sql": 490,
              "lock": 173,
              "dml": 98
            },
            "whole_ms": 667.942251,
            "auth": false
          }
        ]
      }
    }
  },
  {
    "n": 10,
    "result": {
      "empty": {
        "risk": {
          "mean": 8.290810333333333,
          "p95": 9.115636,
          "raw": [
            7.68699,
            8.069804999999999,
            9.115636
          ]
        },
        "cpu": {
          "mean": 6.224594000000001,
          "p95": 7.043931000000001,
          "raw": [
            5.7153220000000005,
            5.914529,
            7.043931000000001
          ]
        },
        "arm_send": {
          "mean": 43.364846666666665,
          "p95": 44.56185,
          "raw": [
            41.331796999999995,
            44.56185,
            44.200893
          ]
        },
        "whole": {
          "mean": 584.0304033333333,
          "p95": 657.361061,
          "raw": [
            581.910109,
            512.82004,
            657.361061
          ]
        },
        "risk_sql": [
          12,
          12,
          12
        ],
        "risk_calls": [
          2,
          2,
          2
        ],
        "buy_fake": 1,
        "all_samples": [
          {
            "n": 10,
            "mode": "empty",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.180917
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.171463
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.197651
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.200376
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.385529
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.267616
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.601324,
                "cpu_ms": 3.552776
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.175309
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.155319
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.198373
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.187657
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.288115
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.217181
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.085666,
                "cpu_ms": 2.162546
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 25.0998,
                "cpu_ms": 18.359051
              },
              {
                "phase": "send_a",
                "wall_ms": 16.231997,
                "cpu_ms": 11.534359
              }
            ],
            "whole_sql": {
              "checkout": 101,
              "sql": 512,
              "lock": 184,
              "dml": 102
            },
            "whole_ms": 581.910109,
            "auth": false
          },
          {
            "n": 10,
            "mode": "empty",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.198653
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.183061
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.224071
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.235257
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.403315
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247535
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.841148,
                "cpu_ms": 3.703801
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.201037
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.178644
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.211402
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.21623
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.307614
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.233555
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.228657,
                "cpu_ms": 2.210728
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 25.971882,
                "cpu_ms": 19.126941
              },
              {
                "phase": "send_a",
                "wall_ms": 18.589968,
                "cpu_ms": 13.535897
              }
            ],
            "whole_sql": {
              "checkout": 101,
              "sql": 512,
              "lock": 184,
              "dml": 102
            },
            "whole_ms": 512.82004,
            "auth": false
          },
          {
            "n": 10,
            "mode": "empty",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.207507
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.163792
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.197802
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.186996
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.392499
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.255327
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.812002,
                "cpu_ms": 4.736516
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.195309
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.17612
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.214081
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.207216
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.305671
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.23661
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.303634,
                "cpu_ms": 2.307415
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 27.35994,
                "cpu_ms": 19.847053
              },
              {
                "phase": "send_a",
                "wall_ms": 16.840953,
                "cpu_ms": 11.859281
              }
            ],
            "whole_sql": {
              "checkout": 101,
              "sql": 512,
              "lock": 184,
              "dml": 102
            },
            "whole_ms": 657.361061,
            "auth": false
          }
        ]
      },
      "peer": {
        "risk": {
          "mean": 15.017351333333332,
          "p95": 16.845062,
          "raw": [
            16.845062,
            14.306236,
            13.900756
          ]
        },
        "cpu": {
          "mean": 10.872932666666667,
          "p95": 12.414234,
          "raw": [
            12.414234,
            10.235481,
            9.969083
          ]
        },
        "arm_send": {
          "mean": 85.270504,
          "p95": 94.26484500000001,
          "raw": [
            94.26484500000001,
            80.943275,
            80.603392
          ]
        },
        "whole": {
          "mean": 647.405412,
          "p95": 679.639419,
          "raw": [
            679.639419,
            619.294339,
            643.282478
          ]
        },
        "risk_sql": [
          24,
          24,
          24
        ],
        "risk_calls": [
          4,
          4,
          4
        ],
        "buy_fake": 2,
        "all_samples": [
          {
            "n": 10,
            "mode": "peer",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.190792
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.190661
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.227927
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.268727
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.414572
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.269798
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.397225,
                "cpu_ms": 5.220859
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.205383
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.179074
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.235709
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.212253
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.321114
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.251682
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.581779,
                "cpu_ms": 2.518998
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.215338
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.180696
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.217061
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.217531
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.319992
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.263298
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.408002,
                "cpu_ms": 2.34363
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.23005
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.194818
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.235408
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.227015
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.335144
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.272031
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.458056,
                "cpu_ms": 2.330747
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 28.016718,
                "cpu_ms": 20.888987
              },
              {
                "phase": "arm_b",
                "wall_ms": 21.966885,
                "cpu_ms": 15.228498
              },
              {
                "phase": "send_a",
                "wall_ms": 26.549521,
                "cpu_ms": 12.513191
              },
              {
                "phase": "send_b",
                "wall_ms": 17.731721,
                "cpu_ms": 11.999715
              }
            ],
            "whole_sql": {
              "checkout": 127,
              "sql": 700,
              "lock": 245,
              "dml": 136
            },
            "whole_ms": 679.639419,
            "auth": false
          },
          {
            "n": 10,
            "mode": "peer",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.177502
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.154398
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.19656
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.191042
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.377738
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245292
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.429,
                "cpu_ms": 3.40014
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.17558
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.158354
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.199654
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.191974
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.299943
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.242057
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.156971,
                "cpu_ms": 2.181086
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.185655
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.174197
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.20988
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.214517
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.341655
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.256508
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.3651,
                "cpu_ms": 2.33831
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.192004
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.176721
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.221016
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.222569
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.316788
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.253294
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.355165,
                "cpu_ms": 2.315945
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 25.208404,
                "cpu_ms": 18.66058
              },
              {
                "phase": "arm_b",
                "wall_ms": 21.12924,
                "cpu_ms": 14.764271
              },
              {
                "phase": "send_a",
                "wall_ms": 17.624576,
                "cpu_ms": 12.532219
              },
              {
                "phase": "send_b",
                "wall_ms": 16.981055,
                "cpu_ms": 11.902119
              }
            ],
            "whole_sql": {
              "checkout": 127,
              "sql": 700,
              "lock": 245,
              "dml": 136
            },
            "whole_ms": 619.294339,
            "auth": false
          },
          {
            "n": 10,
            "mode": "peer",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.177192
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.181478
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.220005
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.202769
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.395965
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245833
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.625119,
                "cpu_ms": 3.556541
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.177122
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.149291
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.200917
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.185394
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.29801
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.260274
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.087229,
                "cpu_ms": 2.148628
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.167237
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.18292
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.194286
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.211903
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.281386
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.239654
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.041551,
                "cpu_ms": 2.09604
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.18258
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.151694
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.222288
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.218192
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.298811
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247826
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.146857,
                "cpu_ms": 2.167874
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 25.551951,
                "cpu_ms": 18.985641
              },
              {
                "phase": "arm_b",
                "wall_ms": 20.56705,
                "cpu_ms": 14.449955
              },
              {
                "phase": "send_a",
                "wall_ms": 18.438577,
                "cpu_ms": 13.57412
              },
              {
                "phase": "send_b",
                "wall_ms": 16.045814,
                "cpu_ms": 11.353565
              }
            ],
            "whole_sql": {
              "checkout": 127,
              "sql": 700,
              "lock": 245,
              "dml": 136
            },
            "whole_ms": 643.282478,
            "auth": false
          }
        ]
      },
      "orphan": {
        "risk": {
          "mean": 3.790843,
          "p95": 3.790843,
          "raw": [
            3.790843
          ]
        },
        "cpu": {
          "mean": 2.860787,
          "p95": 2.860787,
          "raw": [
            2.860787
          ]
        },
        "arm_send": {
          "mean": 10.751651,
          "p95": 10.751651,
          "raw": [
            10.751651
          ]
        },
        "whole": {
          "mean": 583.533419,
          "p95": 583.533419,
          "raw": [
            583.533419
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 10,
            "mode": "orphan",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.209029
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.194998
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.239068
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.205594
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.385739
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 3.790843,
                "cpu_ms": 2.860787
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 10.751651,
                "cpu_ms": 7.603656
              }
            ],
            "whole_sql": {
              "checkout": 83,
              "sql": 405,
              "lock": 138,
              "dml": 83
            },
            "whole_ms": 583.533419,
            "auth": false
          }
        ]
      },
      "malformed": {
        "risk": {
          "mean": 3.590982,
          "p95": 3.590982,
          "raw": [
            3.590982
          ]
        },
        "cpu": {
          "mean": 2.724565,
          "p95": 2.724565,
          "raw": [
            2.724565
          ]
        },
        "arm_send": {
          "mean": 10.827418,
          "p95": 10.827418,
          "raw": [
            10.827418
          ]
        },
        "whole": {
          "mean": 433.146357,
          "p95": 433.146357,
          "raw": [
            433.146357
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 10,
            "mode": "malformed",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.180667
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.165314
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.212794
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.214837
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.387943
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 3.590982,
                "cpu_ms": 2.724565
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 10.827418,
                "cpu_ms": 7.904982
              }
            ],
            "whole_sql": {
              "checkout": 83,
              "sql": 405,
              "lock": 138,
              "dml": 83
            },
            "whole_ms": 433.146357,
            "auth": false
          }
        ]
      }
    }
  },
  {
    "n": 5,
    "result": {
      "empty": {
        "risk": {
          "mean": 9.558474666666665,
          "p95": 9.878447999999999,
          "raw": [
            9.466676,
            9.878447999999999,
            9.3303
          ]
        },
        "cpu": {
          "mean": 7.022955666666666,
          "p95": 7.086048,
          "raw": [
            6.911147,
            7.086048,
            7.071672
          ]
        },
        "arm_send": {
          "mean": 47.839477,
          "p95": 48.936841,
          "raw": [
            48.936841,
            48.864408,
            45.717182
          ]
        },
        "whole": {
          "mean": 477.349249,
          "p95": 526.482088,
          "raw": [
            526.482088,
            456.196887,
            449.368772
          ]
        },
        "risk_sql": [
          12,
          12,
          12
        ],
        "risk_calls": [
          2,
          2,
          2
        ],
        "buy_fake": 1,
        "all_samples": [
          {
            "n": 5,
            "mode": "empty",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.235309
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.210129
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.280041
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.262281
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.492214
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.301794
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.804361,
                "cpu_ms": 4.429567
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.220192
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.201383
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.230076
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.255871
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.36706
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.277135
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.662315,
                "cpu_ms": 2.48158
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 30.738262,
                "cpu_ms": 22.030317
              },
              {
                "phase": "send_a",
                "wall_ms": 18.198579,
                "cpu_ms": 12.572064
              }
            ],
            "whole_sql": {
              "checkout": 81,
              "sql": 427,
              "lock": 149,
              "dml": 87
            },
            "whole_ms": 526.482088,
            "auth": false
          },
          {
            "n": 5,
            "mode": "empty",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.248221
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.238792
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.324883
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.336493
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.480987
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.351314
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.977974,
                "cpu_ms": 4.470279
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.217649
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.194995
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.254966
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.31824
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.388448
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.304084
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.900474,
                "cpu_ms": 2.615769
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 30.456183,
                "cpu_ms": 22.014833
              },
              {
                "phase": "send_a",
                "wall_ms": 18.408225,
                "cpu_ms": 12.660348
              }
            ],
            "whole_sql": {
              "checkout": 81,
              "sql": 427,
              "lock": 149,
              "dml": 87
            },
            "whole_ms": 456.196887,
            "auth": false
          },
          {
            "n": 5,
            "mode": "empty",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 1,
            "real_buy_fake": 1,
            "sell_fake": 1,
            "acks": 2,
            "receipts": 4,
            "duplicate": 0,
            "charged_peer": false,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.191126
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.189602
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.213684
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.223417
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.37385
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247809
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.26941,
                "cpu_ms": 4.228112
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.257862
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.216153
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.223925
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.24905
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.363674
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.307745
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 4.06089,
                "cpu_ms": 2.84356
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 27.375285,
                "cpu_ms": 20.702749
              },
              {
                "phase": "send_a",
                "wall_ms": 18.341897,
                "cpu_ms": 12.881214
              }
            ],
            "whole_sql": {
              "checkout": 81,
              "sql": 427,
              "lock": 149,
              "dml": 87
            },
            "whole_ms": 449.368772,
            "auth": false
          }
        ]
      },
      "peer": {
        "risk": {
          "mean": 15.950892666666666,
          "p95": 17.794507,
          "raw": [
            14.927827,
            17.794507,
            15.130344
          ]
        },
        "cpu": {
          "mean": 11.78766,
          "p95": 12.813076,
          "raw": [
            11.15949,
            12.813076,
            11.390414
          ]
        },
        "arm_send": {
          "mean": 85.843832,
          "p95": 92.780378,
          "raw": [
            82.72304700000001,
            92.780378,
            82.028071
          ]
        },
        "whole": {
          "mean": 596.6409543333333,
          "p95": 617.499115,
          "raw": [
            617.499115,
            587.535857,
            584.887891
          ]
        },
        "risk_sql": [
          24,
          24,
          24
        ],
        "risk_calls": [
          4,
          4,
          4
        ],
        "buy_fake": 2,
        "all_samples": [
          {
            "n": 5,
            "mode": "peer",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.179964
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.160304
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.201806
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.226145
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.38783
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.253963
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.230421,
                "cpu_ms": 4.19458
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.158389
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.152718
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.182158
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.197154
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.310548
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.252552
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.154867,
                "cpu_ms": 2.238923
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.186997
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.128688
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.17759
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.172889
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.322855
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.258348
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.151329,
                "cpu_ms": 2.236122
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.148204
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.130342
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.159909
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.169866
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.33763
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.321241
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.39121,
                "cpu_ms": 2.489865
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 26.696091,
                "cpu_ms": 20.175082
              },
              {
                "phase": "arm_b",
                "wall_ms": 22.11048,
                "cpu_ms": 15.817748
              },
              {
                "phase": "send_a",
                "wall_ms": 16.90546,
                "cpu_ms": 11.819249
              },
              {
                "phase": "send_b",
                "wall_ms": 17.011016,
                "cpu_ms": 11.921884
              }
            ],
            "whole_sql": {
              "checkout": 107,
              "sql": 615,
              "lock": 210,
              "dml": 121
            },
            "whole_ms": 617.499115,
            "auth": false
          },
          {
            "n": 5,
            "mode": "peer",
            "slot": 1,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.22155
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.239488
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.263987
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.274926
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.489274
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.356129
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 6.047092,
                "cpu_ms": 4.656054
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.218557
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.185788
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.233329
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.25712
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.371652
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.302476
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.893246,
                "cpu_ms": 2.693957
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.234602
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.183292
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.245348
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.274461
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.350628
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.294418
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.865303,
                "cpu_ms": 2.642096
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.225333
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.183769
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.219512
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.247866
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.36135
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.302869
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.988866,
                "cpu_ms": 2.820969
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 31.97303,
                "cpu_ms": 23.702649
              },
              {
                "phase": "arm_b",
                "wall_ms": 24.083197,
                "cpu_ms": 16.437187
              },
              {
                "phase": "send_a",
                "wall_ms": 18.655002,
                "cpu_ms": 12.989976
              },
              {
                "phase": "send_b",
                "wall_ms": 18.069149,
                "cpu_ms": 12.45781
              }
            ],
            "whole_sql": {
              "checkout": 107,
              "sql": 615,
              "lock": 210,
              "dml": 121
            },
            "whole_ms": 587.535857,
            "auth": false
          },
          {
            "n": 5,
            "mode": "peer",
            "slot": 2,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 2,
            "sell_fake": 1,
            "acks": 3,
            "receipts": 6,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": false,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.173389
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.195821
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.16771
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.198985
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.408
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.27939
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 5.21261,
                "cpu_ms": 4.196021
              },
              {
                "attempt": "b",
                "phase": "arm_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.189758
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.152941
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.148938
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.200414
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.324644
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.228561
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.291177,
                "cpu_ms": 2.351614
              },
              {
                "attempt": "a",
                "phase": "send_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.15029
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.130378
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.140775
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.208305
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.327391
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.231518
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.184539,
                "cpu_ms": 2.304699
              },
              {
                "attempt": "b",
                "phase": "send_b",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.193726
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.138177
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.167339
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.200537
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.304881
                  },
                  {
                    "label": "grouped_peers",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.205184
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": true,
                "wall_ms": 3.442018,
                "cpu_ms": 2.53808
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 28.86252,
                "cpu_ms": 22.110748
              },
              {
                "phase": "arm_b",
                "wall_ms": 21.111357,
                "cpu_ms": 15.067278
              },
              {
                "phase": "send_a",
                "wall_ms": 16.104589,
                "cpu_ms": 11.449849
              },
              {
                "phase": "send_b",
                "wall_ms": 15.949605,
                "cpu_ms": 11.355943
              }
            ],
            "whole_sql": {
              "checkout": 107,
              "sql": 615,
              "lock": 210,
              "dml": 121
            },
            "whole_ms": 584.887891,
            "auth": false
          }
        ]
      },
      "orphan": {
        "risk": {
          "mean": 3.993308,
          "p95": 3.993308,
          "raw": [
            3.993308
          ]
        },
        "cpu": {
          "mean": 3.153053,
          "p95": 3.153053,
          "raw": [
            3.153053
          ]
        },
        "arm_send": {
          "mean": 10.965794,
          "p95": 10.965794,
          "raw": [
            10.965794
          ]
        },
        "whole": {
          "mean": 418.9141,
          "p95": 418.9141,
          "raw": [
            418.9141
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 5,
            "mode": "orphan",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.199595
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.151563
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.201199
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.182865
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.419823
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 3.993308,
                "cpu_ms": 3.153053
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 10.965794,
                "cpu_ms": 8.192844
              }
            ],
            "whole_sql": {
              "checkout": 63,
              "sql": 320,
              "lock": 103,
              "dml": 68
            },
            "whole_ms": 418.9141,
            "auth": false
          }
        ]
      },
      "malformed": {
        "risk": {
          "mean": 4.918082,
          "p95": 4.918082,
          "raw": [
            4.918082
          ]
        },
        "cpu": {
          "mean": 3.681481,
          "p95": 3.681481,
          "raw": [
            3.681481
          ]
        },
        "arm_send": {
          "mean": 12.77798,
          "p95": 12.77798,
          "raw": [
            12.77798
          ]
        },
        "whole": {
          "mean": 391.108162,
          "p95": 391.108162,
          "raw": [
            391.108162
          ]
        },
        "risk_sql": [
          5
        ],
        "risk_calls": [
          1
        ],
        "buy_fake": 0,
        "all_samples": [
          {
            "n": 5,
            "mode": "malformed",
            "slot": 0,
            "candidates": 8,
            "real_buy_reserved": 2,
            "real_buy_fake": 0,
            "sell_fake": 1,
            "acks": 1,
            "receipts": 2,
            "duplicate": 0,
            "charged_peer": true,
            "adverse_charge": true,
            "economics_verified": true,
            "risk_calls": [
              {
                "attempt": "a",
                "phase": "arm_a",
                "sql": [
                  {
                    "label": "budget",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.265059
                  },
                  {
                    "label": "claim",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.22891
                  },
                  {
                    "label": "custody",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.304836
                  },
                  {
                    "label": "pending",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.294457
                  },
                  {
                    "label": "invalid_peer",
                    "lock": 0,
                    "dml": 0,
                    "ms": 0.537237
                  }
                ],
                "checkout": 0,
                "writer_cash_locked": true,
                "result": false,
                "wall_ms": 4.918082,
                "cpu_ms": 3.681481
              }
            ],
            "phase_stats": [
              {
                "phase": "arm_a",
                "wall_ms": 12.77798,
                "cpu_ms": 9.002542
              }
            ],
            "whole_sql": {
              "checkout": 63,
              "sql": 320,
              "lock": 103,
              "dml": 68
            },
            "whole_ms": 391.108162,
            "auth": false
          }
        ]
      }
    }
  }
]
```

Sentinel controls:
```json
[
  {
    "mode": "no-budget",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "no-claim",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "neither-managed",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "null-group",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "null-notional",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "over-cap",
    "permitted": false,
    "fake": 0,
    "auth": false
  },
  {
    "mode": "foreign-group",
    "permitted": true,
    "fake": 1,
    "auth": false
  },
  {
    "mode": "other-digest",
    "permitted": true,
    "fake": 1,
    "auth": false
  }
]
```