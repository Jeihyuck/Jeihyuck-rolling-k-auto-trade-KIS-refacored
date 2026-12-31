"""Historical source observation never proves today's order status or authorizes repair."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo
import time

from trader.us.execution.historical_ack_boundary_evidence import (
    assess_current_custody, collect_boundary_evidence,
)
from trader.us.execution.historical_tp_resolution import digest


ACCOUNT = "fixture-account-digest"
SYMBOL = "DEMO"
NOW = datetime.now(timezone.utc)
TODAY = NOW.astimezone(ZoneInfo("America/New_York")).date().isoformat()
BUY_DAY = (NOW.astimezone(ZoneInfo("America/New_York")).date() - timedelta(days=40)).isoformat()
SELL_DAY = (NOW.astimezone(ZoneInfo("America/New_York")).date() - timedelta(days=30)).isoformat()


def raw_custody():
    row = {"ovrs_pdno": SYMBOL, "ovrs_excg_cd": "NYSE",
           "ovrs_cblc_qty": "5", "ord_psbl_qty": "4"}
    books = {v: {"rt_cd": "0", "output1": [row.copy()] if v == "NYSE" else []}
             for v in ("NASD", "NYSE", "AMEX")}
    return {"rt_cd": "0", "balance_complete": True, "balance_authoritative": True,
            "failed_exchanges": {}, "balance_conflicts": [],
            "queried_exchanges": list(books), "raw_by_exchange": books,
            "exchange_result_counts": {v: len(b["output1"]) for v,b in books.items()},
            "raw_count": 1, "output1": [row.copy()]}


def custody(raw=None, *, at=NOW):
    raw = raw_custody() if raw is None else raw
    return {"status": "OK", "scope": {"verified": True, "market": "US",
                "env": "practice", "source": "kis_authenticated_balance",
                "account_id": ACCOUNT, "query_trade_date": TODAY},
            "raw": raw, "raw_sha256": digest(raw),
            "started_at": (at - timedelta(seconds=1)).isoformat(), "observed_at": at.isoformat()}


class NativeCustodyEvidence(TestCase):
    def assess(self, snapshot):
        return assess_current_custody(snapshot, account=ACCOUNT, today=TODAY,
                                      symbol=SYMBOL, expected=5, now=NOW)

    def test_complete_current_quantity_is_not_order_status_authority(self):
        proof = self.assess(custody())
        self.assertEqual(proof["reason"], "CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY")
        self.assertEqual(proof["observed_holding_qty"], 5)
        self.assertEqual(proof["observed_orderable_qty"], 4)
        self.assertNotIn("retry_authorized", proof)
        self.assertNotIn(ACCOUNT, repr(proof))

    def test_source_row_omission_unknown_not_zero(self):
        raw = raw_custody()
        raw["raw_by_exchange"]["NYSE"]["output1"] = []
        raw["exchange_result_counts"]["NYSE"] = 0
        raw["raw_count"] = 0
        self.assertEqual(self.assess(custody(raw))["reason"], "CURRENT_CUSTODY_RAW_MERGE_CONFLICT")
        raw["output1"] = []
        result = self.assess(custody(raw))
        self.assertEqual(result["reason"], "CURRENT_CUSTODY_SYMBOL_NOT_RETURNED")
        self.assertNotIn("observed_holding_qty", result)

    def test_partial_wrong_venue_stale_conflicting_orderable_and_identity(self):
        for field, value, reason in (
            ("balance_complete", False, "CURRENT_CUSTODY_FULL_VENUE_PAGES_UNVERIFIED"),
            ("queried_exchanges", ["NYSE"], "CURRENT_CUSTODY_FULL_VENUE_PAGES_UNVERIFIED"),
            ("exchange_result_counts", {"NYSE": 0, "NASD": 0, "AMEX": 0}, "CURRENT_CUSTODY_VENUE_ROW_COUNT_UNVERIFIED"),
            ("failed_exchanges", {"AMEX": "unavailable"}, "CURRENT_CUSTODY_FULL_VENUE_PAGES_UNVERIFIED"),
        ):
            with self.subTest(field=field):
                raw = raw_custody()
                raw[field] = value
                self.assertEqual(self.assess(custody(raw))["reason"], reason)
        stale = custody()
        stale["started_at"] = (NOW - timedelta(seconds=121)).isoformat()
        self.assertEqual(self.assess(stale)["reason"], "CURRENT_CUSTODY_STALE")
        wrong = custody()
        wrong["scope"]["account_id"] = "other"
        self.assertEqual(self.assess(wrong)["reason"], "CURRENT_CUSTODY_ACCOUNT_SCOPE_UNVERIFIED")
        malformed = custody()
        del malformed["raw"]["raw_by_exchange"]["NYSE"]["output1"][0]["ord_psbl_qty"]
        malformed["raw_sha256"] = digest(malformed["raw"])
        self.assertEqual(self.assess(malformed)["reason"], "CURRENT_CUSTODY_QUANTITY_UNVERIFIED")
        malformed = custody()
        malformed["raw"]["output1"][0]["ord_psbl_qty"] = "3"
        malformed["raw_sha256"] = digest(malformed["raw"])
        self.assertEqual(self.assess(malformed)["reason"], "CURRENT_CUSTODY_QUANTITY_UNVERIFIED")

    def test_multiple_raw_target_rows_are_ambiguous_not_sum_or_dedupe(self):
        raw = raw_custody()
        raw["raw_by_exchange"]["NYSE"]["output1"] *= 2
        raw["exchange_result_counts"]["NYSE"] = 2
        raw["raw_count"] = 2
        self.assertEqual(self.assess(custody(raw))["reason"], "CURRENT_CUSTODY_TARGET_ROWS_AMBIGUOUS")

    def test_actual_provider_uses_fresh_native_balance_without_tick_cache_or_priority(self):
        from trader.us.data_provider import USDataProvider
        provider = USDataProvider(offline=True, env="practice")
        provider._offline = False  # only the injected fake client can execute
        client = SimpleNamespace(get_us_balance=Mock(return_value=raw_custody()))
        provider._client = client
        scope = {"verified": True, "market": "US", "env": "practice",
                 "source":"kis_authenticated_order_book", "account_product_code":"01",
                 "account_id": ACCOUNT, "query_trade_date": TODAY}
        with patch.object(provider, "get_order_lookup_provenance", return_value=scope):
            snap = provider.get_historical_ack_current_custody_snapshot(TODAY)
            client.get_us_balance.assert_called_once_with(force_refresh=True)
            self.assertEqual(snap["status"], "OK")
            self.assertEqual(snap["raw_sha256"], digest(snap["raw"]))
        client.get_us_balance.reset_mock()
        with patch.object(provider, "get_order_lookup_provenance",
                          side_effect=[scope, {**scope, "account_id": "other"}]):
            self.assertEqual(provider.get_historical_ack_current_custody_snapshot(TODAY)["status"], "UNAVAILABLE")
        client.get_us_balance.assert_called_once_with(force_refresh=True)
        client.get_us_balance.reset_mock()
        provider._tick_context = object()
        self.assertEqual(provider.get_historical_ack_current_custody_snapshot(TODAY)["status"], "UNAVAILABLE")
        client.get_us_balance.assert_not_called()


class BoundaryEvidenceComposition(TestCase):
    def test_readonly_exact_source_day_reuse_and_local_race(self):
        from trader.us.execution import historical_ack_boundary_evidence as evidence
        provider = SimpleNamespace(
            get_original_day_order_snapshot=Mock(return_value={"buy": "fixture"}),
            get_historical_ack_current_custody_snapshot=Mock(side_effect=lambda _: custody(at=datetime.now(timezone.utc))),
        )
        lookup = {"source_trade_date": SELL_DAY, "symbol": SYMBOL, "stage": "TP1"}
        candidate = {"account": ACCOUNT, "original": {"source_buy_day": BUY_DAY, "holding": 5}}
        kwargs = dict(claim={}, submitted={}, events=[], today=TODAY, provider=provider,
                      snapshots_by_day={SELL_DAY: {"sell": "existing"}},
                      custody_cache={}, deadline=time.monotonic() + 10)
        statuses = [
            "ACK_ORDER_STILL_OPEN_OBSERVED", "ACK_ORDER_FULL_FILL_OBSERVED",
            "ACK_ORDER_PARTIAL_TERMINAL_OBSERVED", "ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED",
        ]
        with patch("trader.us.execution.historical_ack_preview.acknowledged_tp_lookup", return_value=lookup), \
                patch.object(evidence, "_read_exact_candidate", return_value=candidate) as read, \
                patch.object(evidence, "_native_buy", return_value={"reason":"NATIVE_ORIGINAL_BUY_VERIFIED"}):
            # Use one real cache across boundary candidates, not new GETs.
            for reason in statuses:
                obs = {"reason": reason, "cumulative_filled_qty": 1 if reason in statuses[1:3] else 0}
                result = collect_boundary_evidence(observation=obs, **kwargs)
                self.assertEqual(result["status"], "READONLY_EVIDENCE_INCOMPLETE" if obs["cumulative_filled_qty"] else "READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED")
                self.assertEqual(result["current_active_order_status"], "UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK")
                self.assertTrue(result["local_state_rechecked"])
                self.assertFalse(result["settlement_authorized"])
                self.assertFalse(result["retry_authorized"])
                self.assertNotIn(ACCOUNT,repr(result))
            self.assertEqual(read.call_count, 2*len(statuses))
            provider.get_original_day_order_snapshot.assert_called_once_with(BUY_DAY)
            provider.get_historical_ack_current_custody_snapshot.assert_called_once_with(TODAY)
            read.side_effect = [candidate, {**candidate,"changed":True}]
            raced = collect_boundary_evidence(observation={"reason":statuses[0], "cumulative_filled_qty":0}, **kwargs)
            self.assertEqual(raced["reason"], "BOUNDARY_LOCAL_STATE_CHANGED")
            self.assertFalse(raced["local_state_rechecked"])
            self.assertFalse(raced["retry_authorized"])
        provider.get_original_day_order_snapshot.reset_mock()
        provider.get_historical_ack_current_custody_snapshot.reset_mock()
        missing = collect_boundary_evidence(observation={"reason":"ACK_ORDER_NOT_RETURNED_NOT_NONEXECUTION_PROOF"}, **kwargs)
        self.assertEqual(missing["reason"], "EXACT_ORIGINAL_SELL_OBSERVATION_UNAVAILABLE")
        provider.get_original_day_order_snapshot.assert_not_called()
        provider.get_historical_ack_current_custody_snapshot.assert_not_called()
