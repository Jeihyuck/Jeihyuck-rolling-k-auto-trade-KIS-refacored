# Current balance generation and per-symbol custody handoff baseline — validation only

Approved source d232515e7375610fc4e94e9bcbdd788dbb818827 unchanged. Initial c1554c520008c4337526ff8efc170be872f88f29 Actions53183633828: original seven controls SUCCESS, all six actual jobs did not execute runtime due to fixture missing print delimiter. Independent High review also found post-SELL exact expected CASH_UNPROVEN (before #832), corrected only fixture/pin; exact27ecf7ee2ca6267ac3b62a603144d2cee2ecb26b Actions53183843799 all seven jobs SUCCESS, all30 independent isolated actual fixtures + 7 unchanged original controls. No earlier result deleted. Independent High narrow source/fixture PASS.

Exact current IsolatedBalancePoll publishes source active lease, performs one synthetic complete native-shaped source callback without writer lock, then new durable token. Existing refresh_pb1_custody_from_account selects sorted ordinary symbols and independently acquires writer/custody/guard/UPDATE per symbol (#679 guard4→1 already present). Natural before/after data itself unchanged; same synthetic market clock. Three independent natural runs/load; first/last measured actual local monotonic after source callback return to per-symbol method return (upper bound on commit, no external native GET, not timing of authenticated market or whole Tick). Controlled pause after first committed method, no writer held by pause; controlled elapsed includes foreground work by construction, not natural latency. US exact complete old canonical HOLD and #832 prepared BUY require active_token NULL and matching current token, thus active or partial handoff denies new BUY, old-tail HOLD denies; fresh first HOLD passes and full tail retry then BUY2/SELL10 native-shaped ACK/receipts exactly. Old-tail US hard stop uses old unexpired local custody scope/quantity despite new identical original source generation: actual reserve→arm→one fake→partial/full, stale tail refresh rejects revision, no overwrite. Same quantity old proof is deliberate existing policy; no inference about mismatched/omitted current broker quantity. KR PB1 strict original account_balance_current under actual writer/custody locks denies old proof during active and partial source; early refreshed symbol native hard SELL + partial/full finishes before held tail refresh; all remaining n actual native SELL receipts progress. US one original selected simulated BUY + one SELL, eight candidates all original timing/policy paths exercised but seven remain pending; controlled SELL only BUY remains blocked by cash after fill. KR native n sells; no KR active entry candidate claim. Exact cash/custody/evidence/ACK/duplicate counts in logs. Neither synthetic native source nor native-shaped order proves actual operating authentication/session/speed.

Natural first/last and SQL metrics below; controlled stale SELL last method is a denied attempt, not a fresh proof. Current candidate not coded, no merge/operation/authority change. Independent known lock ordering: do not combine writer acquisition and current proof in one stale PG READ COMMITTED pre-wait snapshot. No account writer held across all symbols, no speculative generation relaxation.

```json
[
  {
    "market": "KR",
    "n": 5,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 6.4915623333333325,
        "p95": 6.872892999999998,
        "raw": [
          6.872892999999998,
          5.889639000000001,
          6.712154999999999
        ]
      },
      "source_return_to_last_ms": {
        "mean": 28.157598999999998,
        "p95": 37.611081,
        "raw": [
          37.611081,
          23.527220999999997,
          23.334495
        ]
      },
      "first_to_last_ms": {
        "mean": 21.666036666666667,
        "p95": 30.738188,
        "raw": [
          30.738188,
          17.637582,
          16.62234
        ]
      },
      "whole_ms": {
        "mean": 632.9012766666666,
        "p95": 654.662384,
        "raw": [
          654.662384,
          619.431618,
          624.609828
        ]
      }
    },
    "sql": {
      "checkout": 10,
      "sql": 29,
      "writer_lock": 7,
      "custody_lock": 5,
      "custody_update": 5,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 155.607435,
        "sold_before_release": true,
        "sell_fake": 5,
        "receipts": 10,
        "sql": {
          "checkout": 10,
          "sql": 29,
          "writer_lock": 7,
          "custody_lock": 5,
          "custody_update": 5,
          "poll_update": 2
        }
      }
    ]
  },
  {
    "market": "KR",
    "n": 10,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 7.053173666666667,
        "p95": 7.334325999999999,
        "raw": [
          6.760354000000001,
          7.334325999999999,
          7.064841000000001
        ]
      },
      "source_return_to_last_ms": {
        "mean": 47.574895999999995,
        "p95": 50.49575899999999,
        "raw": [
          47.065997,
          45.162932,
          50.49575899999999
        ]
      },
      "first_to_last_ms": {
        "mean": 40.52172233333333,
        "p95": 43.43091799999999,
        "raw": [
          40.305643,
          37.828606,
          43.43091799999999
        ]
      },
      "whole_ms": {
        "mean": 1257.7960846666667,
        "p95": 1277.280499,
        "raw": [
          1269.344109,
          1226.763646,
          1277.280499
        ]
      }
    },
    "sql": {
      "checkout": 15,
      "sql": 49,
      "writer_lock": 12,
      "custody_lock": 10,
      "custody_update": 10,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 186.64061999999998,
        "sold_before_release": true,
        "sell_fake": 10,
        "receipts": 20,
        "sql": {
          "checkout": 15,
          "sql": 49,
          "writer_lock": 12,
          "custody_lock": 10,
          "custody_update": 10,
          "poll_update": 2
        }
      }
    ]
  },
  {
    "market": "KR",
    "n": 15,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 4.7947093333333335,
        "p95": 4.974558,
        "raw": [
          4.499914,
          4.909656,
          4.974558
        ]
      },
      "source_return_to_last_ms": {
        "mean": 47.68705166666666,
        "p95": 50.290152,
        "raw": [
          44.394858,
          50.290152,
          48.376144999999994
        ]
      },
      "first_to_last_ms": {
        "mean": 42.89234233333333,
        "p95": 45.380496,
        "raw": [
          39.894944,
          45.380496,
          43.401587
        ]
      },
      "whole_ms": {
        "mean": 1170.4443796666667,
        "p95": 1279.190332,
        "raw": [
          1279.190332,
          1084.418742,
          1147.724065
        ]
      }
    },
    "sql": {
      "checkout": 20,
      "sql": 69,
      "writer_lock": 17,
      "custody_lock": 15,
      "custody_update": 15,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 144.278257,
        "sold_before_release": true,
        "sell_fake": 15,
        "receipts": 30,
        "sql": {
          "checkout": 20,
          "sql": 69,
          "writer_lock": 17,
          "custody_lock": 15,
          "custody_update": 15,
          "poll_update": 2
        }
      }
    ]
  },
  {
    "market": "US",
    "n": 5,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 6.644913666666666,
        "p95": 11.137132999999999,
        "raw": [
          4.719647999999999,
          4.07796,
          11.137132999999999
        ]
      },
      "source_return_to_last_ms": {
        "mean": 24.120783666666668,
        "p95": 31.01513,
        "raw": [
          31.01513,
          13.449106,
          27.898115
        ]
      },
      "first_to_last_ms": {
        "mean": 17.47587,
        "p95": 26.295482,
        "raw": [
          26.295482,
          9.371146000000001,
          16.760982
        ]
      },
      "whole_ms": {
        "mean": 256.2872306666667,
        "p95": 272.032938,
        "raw": [
          272.032938,
          247.754934,
          249.07382
        ]
      }
    },
    "sql": {
      "checkout": 9,
      "sql": 28,
      "writer_lock": 7,
      "custody_lock": 5,
      "custody_update": 5,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-hold",
        "first_to_last_ms": 51.26256000000001,
        "sold_before_release": false,
        "sell_fake": 1,
        "receipts": 4,
        "sql": {
          "checkout": 9,
          "sql": 28,
          "writer_lock": 7,
          "custody_lock": 5,
          "custody_update": 5,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 103.533376,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 9,
          "sql": 28,
          "writer_lock": 7,
          "custody_lock": 5,
          "custody_update": 5,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-stale-sell",
        "first_to_last_ms": 101.77720300000001,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 9,
          "sql": 26,
          "writer_lock": 7,
          "custody_lock": 5,
          "custody_update": 4,
          "poll_update": 2
        }
      }
    ]
  },
  {
    "market": "US",
    "n": 10,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 6.364274666666667,
        "p95": 6.875123,
        "raw": [
          6.212915000000001,
          6.875123,
          6.004786
        ]
      },
      "source_return_to_last_ms": {
        "mean": 43.759409,
        "p95": 45.174863,
        "raw": [
          43.67044,
          45.174863,
          42.432924
        ]
      },
      "first_to_last_ms": {
        "mean": 37.39513433333333,
        "p95": 38.29974,
        "raw": [
          37.457525000000004,
          38.29974,
          36.428138
        ]
      },
      "whole_ms": {
        "mean": 494.726863,
        "p95": 507.281477,
        "raw": [
          507.281477,
          496.065062,
          480.83405
        ]
      }
    },
    "sql": {
      "checkout": 14,
      "sql": 48,
      "writer_lock": 12,
      "custody_lock": 10,
      "custody_update": 10,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-hold",
        "first_to_last_ms": 100.974144,
        "sold_before_release": false,
        "sell_fake": 1,
        "receipts": 4,
        "sql": {
          "checkout": 14,
          "sql": 48,
          "writer_lock": 12,
          "custody_lock": 10,
          "custody_update": 10,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 212.088334,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 14,
          "sql": 48,
          "writer_lock": 12,
          "custody_lock": 10,
          "custody_update": 10,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-stale-sell",
        "first_to_last_ms": 162.42628100000002,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 14,
          "sql": 46,
          "writer_lock": 12,
          "custody_lock": 10,
          "custody_update": 9,
          "poll_update": 2
        }
      }
    ]
  },
  {
    "market": "US",
    "n": 15,
    "timing": {
      "source_return_to_first_ms": {
        "mean": 8.245936,
        "p95": 13.249928,
        "raw": [
          6.347877,
          5.140003,
          13.249928
        ]
      },
      "source_return_to_last_ms": {
        "mean": 64.701093,
        "p95": 81.015819,
        "raw": [
          56.85203799999999,
          56.235422,
          81.015819
        ]
      },
      "first_to_last_ms": {
        "mean": 56.455157,
        "p95": 67.765891,
        "raw": [
          50.504160999999996,
          51.095419,
          67.765891
        ]
      },
      "whole_ms": {
        "mean": 558.2155216666666,
        "p95": 574.055414,
        "raw": [
          562.070776,
          574.055414,
          538.520375
        ]
      }
    },
    "sql": {
      "checkout": 19,
      "sql": 68,
      "writer_lock": 17,
      "custody_lock": 15,
      "custody_update": 15,
      "poll_update": 2
    },
    "controlled": [
      {
        "mode": "controlled-hold",
        "first_to_last_ms": 168.681503,
        "sold_before_release": false,
        "sell_fake": 1,
        "receipts": 4,
        "sql": {
          "checkout": 19,
          "sql": 68,
          "writer_lock": 17,
          "custody_lock": 15,
          "custody_update": 15,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-sell",
        "first_to_last_ms": 150.03974399999998,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 19,
          "sql": 68,
          "writer_lock": 17,
          "custody_lock": 15,
          "custody_update": 15,
          "poll_update": 2
        }
      },
      {
        "mode": "controlled-stale-sell",
        "first_to_last_ms": 160.659222,
        "sold_before_release": true,
        "sell_fake": 1,
        "receipts": 2,
        "sql": {
          "checkout": 19,
          "sql": 66,
          "writer_lock": 17,
          "custody_lock": 15,
          "custody_update": 14,
          "poll_update": 2
        }
      }
    ]
  }
]
```
