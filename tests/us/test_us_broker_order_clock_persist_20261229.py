"""Regression for normalized KIS original ORDER clock on a cumulative fill."""
import unittest
from copy import deepcopy
from unittest.mock import patch

from trader.us.db import repos
from trader.us.execution.broker_clock_provenance import (
    normalized_kis_order_clock_patch, retain_original_broker_order_clock,
)


def normalized_row(filled=2, *, korea_clock="005000", utc="2026-11-30T15:50:00+00:00"):
    return {
        "order_no": "91", "canonical_order_no": "91", "symbol": "TEST", "side": "BUY",
        "normalization_result": "normalized", "broker_operation": "ORDER",
        "order_timestamp_source": "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
        "order_timestamp_source_timezone": "Asia/Seoul",
        "order_timestamp_date_basis": "US_TRADE_SESSION_DATE_KST_CLOCK",
        "source_timestamp_date": "20261130", "source_timestamp_time": korea_clock,
        "submitted_at_utc": utc, "us_trade_date": "2026-11-30",
        "requested_qty": 2, "requested_qty_present": True,
        "filled_qty": filled, "filled_qty_present": True,
        "remaining_qty": 2-filled, "remaining_qty_present": True, "avg_price": 100.0,
        "raw": {
            "odno":"000091", "pdno":"TEST", "sll_buy_dvsn_cd":"02",
            "ord_dt":"20261130", "ord_tmd":korea_clock, "dmst_ord_dt":"20261201",
            "ft_ord_qty":"2", "ft_ccld_qty":str(filled),
        },
    }


def clock_patch(row, **overrides):
    params = dict(trade_date="2026-11-30", raw_order_no="000091", canonical_order_no="91",
                  symbol="TEST", side="BUY", requested_qty=2,
                  filled_qty=row["filled_qty"], evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL")
    params.update(overrides)
    return normalized_kis_order_clock_patch(row, **params)


def apply(row):
    filled = row["filled_qty"]
    return repos.apply_broker_order_observation(
        trade_date="2026-11-30", client_order_key="clock-fixture-order",
        raw_order_no="000091", canonical_order_no="91", symbol="TEST",
        side="BUY", requested_qty=2, filled_qty=filled, remaining_qty=2-filled,
        broker_status="FILLED" if filled == 2 else "PARTIALLY_FILLED",
        evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL", raw_row=row,
        observed_at=row.get("observed_at"),
    )


class TestUSBrokerOrderClock(unittest.TestCase):
    def setUp(self):
        self.db = patch.object(repos, "_get_engine_or_none", return_value=None)
        self.db.start()
        # Do not write a real journal artifact in the in-memory regression.
        # The actual metadata/economic repository entrypoints are exercised.
        self.journal = patch("trader.us.execution.order_journal.append_order_event",
                             return_value={})
        self.journal.start()
        repos.reset_memory_stores()
        repos._MEM_ORDERS.append({
            "trade_date":"2026-11-30", "client_order_key":"clock-fixture-order",
            "symbol":"TEST", "exchange":"NASDAQ", "side":"BUY", "qty_requested":2,
            "qty_filled":0, "status":"ACK", "order_no":"000091",
            "meta":{"entry_exit_contract_sha256":"original-fixture-signed-digest"},
        })

    def tearDown(self):
        repos.reset_memory_stores()
        self.journal.stop()
        self.db.stop()

    def test_normalized_cumulative_buy_persists_original_order_clock_not_execution(self):
        row = normalized_row()
        row["execution_received_at"] = "2026-11-30T15:50:10Z"
        row["observed_at"] = "2026-11-30T15:50:11Z"
        self.assertEqual("OK", apply(row)["status"])
        self.assertEqual("OK", apply(row)["status"])
        self.assertEqual(1, len(repos._MEM_FILLS))
        self.assertEqual(2, repos._MEM_FILLS[0]["qty"])
        self.assertIsNone(repos._MEM_FILLS[0]["filled_at"])
        for record in (repos._MEM_ORDERS[0], repos._MEM_FILLS[0]):
            meta=record["meta"]
            self.assertEqual("2026-11-30T15:50:00+00:00", meta["broker_order_at"])
            self.assertEqual("KIS_CCLD_NORMALIZED_RAW_EXACT_V1", meta["broker_order_clock_provenance"])
            self.assertEqual("KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD", meta["order_timestamp_source"])
            self.assertEqual("2026-11-30T15:50:10+00:00", meta["execution_received_at"])
            self.assertEqual("2026-11-30T15:50:11+00:00", meta["broker_source_observed_at"])
            self.assertEqual("UNKNOWN_KIS_ORDER_CUMULATIVE", meta["broker_execution_time_status"])
            self.assertIsNone(meta["broker_executed_at"])
            self.assertNotIn("first_fill_observed_at", meta)
            self.assertNotIn("fill_persisted_at", meta)
            self.assertEqual("original-fixture-signed-digest", meta["entry_exit_contract_sha256"])

    def test_conflicting_second_order_clock_does_not_overwrite_original_or_block_real_fill(self):
        first = normalized_row(1)
        self.assertEqual("OK", apply(first)["status"])
        changed = normalized_row(2, korea_clock="005500", utc="2026-11-30T15:55:00+00:00")
        self.assertEqual("OK", apply(changed)["status"])
        self.assertEqual(1, len(repos._MEM_FILLS))
        self.assertEqual(2, repos._MEM_FILLS[0]["qty"])
        self.assertEqual("FILLED", repos._MEM_ORDERS[0]["status"])
        old_clock = "2026-11-30T15:50:00+00:00"
        self.assertEqual(old_clock, repos._MEM_ORDERS[0]["meta"]["broker_order_at"])
        self.assertEqual(old_clock, repos._MEM_FILLS[0]["meta"]["broker_order_at"])
        self.assertEqual("RETAINED_ORIGINAL_CLOCK", repos._MEM_ORDERS[0]["meta"]["broker_order_clock_conflict"])

    def test_no_clock_promotion_if_raw_original_quantity_conflicts(self):
        row = normalized_row()
        row["raw"]["ft_ord_qty"] = "3"
        self.assertEqual("OK", apply(row)["status"])
        # Economic evidence handling is the existing contract; this patch
        # cannot authorize/reject based on a diagnostic timestamp disagreement.
        self.assertNotIn("broker_order_clock_provenance", repos._MEM_ORDERS[0]["meta"])
        self.assertIsNone(repos._MEM_FILLS[0]["filled_at"])


class TestClockProof(unittest.TestCase):
    def test_original_kst_rollover_and_scope_exact(self):
        row=normalized_row()
        prior=deepcopy(row)
        self.assertEqual("2026-11-30T15:50:00+00:00", clock_patch(row)["broker_order_at"])
        self.assertEqual(prior,row)
        for raw_change in ({"odno":"92"},{"pdno":"OTHER"},{"sll_buy_dvsn_cd":"01"},
                           {"dmst_ord_dt":"20261130"},{"ord_tmd":"005100"},
                           {"ft_ord_qty":"3"},{"ft_ccld_qty":"1"},{"dmst_ord_dt":None}):
            row=normalized_row()
            row["raw"].update(raw_change)
            self.assertEqual({},clock_patch(row),raw_change)
        for change in ({"submitted_at_utc":"2026-11-30T15:51:00Z"},
                       {"submitted_at_utc":"2026-11-30T15:50:00"},
                       {"requested_qty_present":False},
                       {"filled_qty_present":False},
                       {"broker_operation":"CANCEL"},
                       {"us_trade_date":"2026-12-01"}):
            row=normalized_row()
            row.update(change)
            self.assertEqual({},clock_patch(row),change)
        self.assertEqual({},clock_patch(normalized_row(),evidence_type="BALANCE_DELTA_SYNTHETIC"))

    def test_locked_metadata_merge_retains_original_without_changing_signed_fields(self):
        prior=clock_patch(normalized_row(1)) | {"entry_exit_contract_sha256":"original"}
        changed=clock_patch(normalized_row(2,korea_clock="005500",utc="2026-11-30T15:55:00Z"))
        result=retain_original_broker_order_clock(prior,changed)
        self.assertEqual(prior["broker_order_at"],result["broker_order_at"])
        self.assertEqual("RETAINED_ORIGINAL_CLOCK",result["broker_order_clock_conflict"])
        self.assertNotIn("entry_exit_contract_sha256",result)
        self.assertEqual(prior["broker_order_at"], retain_original_broker_order_clock(prior,{"broker_order_at":None})["broker_order_at"])


if __name__ == "__main__":
    unittest.main()
