"""Historical ACK recovery must read the source day without rebinding legacy ownership."""
from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch, Mock, MagicMock
import os

from trader.us.execution.historical_tp_resolution import digest
from trader.us.execution.historical_ack_preview import (
    acknowledged_tp_lookup, assess_acknowledged_tp_snapshot, preview_historical_ack,
)
from trader.us.execution import order_journal as journal


DAY = "2026-10-30"
TODAY = "2026-12-28"
ACCOUNT = "a" * 64
LIFE = "fixture-original-runtime-lifecycle"
KEY = f"US_PC_{DAY}_DEMO_{LIFE}_TAKE_PROFIT_TP1"
ATTEMPT = "original-attempt"
ORDER = "12345"
CLAIM = dict(action_key="claim", env="practice", account_id=ACCOUNT, market="US",
             trading_epoch_id="original-epoch", strategy_owner="US_STANDARD",
             lifecycle_id=LIFE, action="TP1", trade_date=DAY,
             active_attempt_id=ATTEMPT, requested_qty=2, client_order_key=KEY,
             attempt_state="ACKED", portfolio_epoch_id=None, position_cycle_id=None)
SUBMIT = dict(event_id="submit", event_type="BROKER_SUBMIT_STARTED", trade_date=DAY,
              symbol="DEMO", exchange="NYSE", side="SELL", qty=2,
              client_order_key=KEY, submit_attempt_id=ATTEMPT,
              position_lifecycle_id=LIFE, trading_epoch_id="original-epoch",
              profit_capture_stage="tp1", meta={"strategy_owner":"US_STANDARD"})
ACK = {**SUBMIT, "event_id":"ack", "event_type":"BROKER_ACK_RECEIVED",
       "broker_order_no": "00012345"}
EVENTS = [SUBMIT, ACK]


def broker_row(status="CANCELLED", qty=0, remaining=0):
    return dict(order_no=ORDER, raw_order_no=ORDER, canonical_order_no=ORDER,
                symbol="DEMO", side="SELL", exchange="NYSE", trade_date=DAY,
                us_trade_date=DAY, broker_operation="ORDER", requested_qty=2,
                filled_qty=qty, broker_open_qty=remaining, remaining_qty=remaining,
                requested_qty_present=True, filled_qty_present=True, remaining_qty_present=True,
                avg_price=101.5 if qty else 0, status=status, normalization_result="normalized")


def snapshot(rows):
    return {"status":"OK", "scope":{"verified":True, "source":"kis_authenticated_order_book",
                "env":"practice","market":"US","account_id":ACCOUNT,"query_trade_date":DAY},
            "query":{"complete":True,"us_trade_date":DAY,"query_id":"fixture", "pages":2,
                     "all_symbols":True, "all_sides":True,"all_statuses":True,"all_exchanges":True},
            "rows":rows, "rows_sha256":digest(rows), "observed_at":datetime.now(timezone.utc).isoformat()}


class HistoricalAcknowledgedTPPreview(TestCase):
    def test_native_statuses_keep_scope_fence(self):
        lookup = acknowledged_tp_lookup(CLAIM, SUBMIT, EVENTS, today=TODAY)
        self.assertIsNotNone(lookup)
        for status, qty, remaining, label in (
            ("FILLED", 2, 0, "ACK_ORDER_FULL_FILL_OBSERVED"),
            ("CANCELLED", 1, 0, "ACK_ORDER_PARTIAL_TERMINAL_OBSERVED"),
            ("CANCELLED", 0, 0, "ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED"),
            ("REJECTED", 0, 0, "ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED"),
            ("OPEN", 0, 2, "ACK_ORDER_STILL_OPEN_OBSERVED"),
        ):
            with self.subTest(status=status, qty=qty):
                result = assess_acknowledged_tp_snapshot(lookup, snapshot([broker_row(status, qty, remaining)]))
                self.assertEqual(result["reason"], label)
                self.assertEqual(result["cumulative_filled_qty"], qty)
                self.assertFalse(result["settlement_authorized"])
                self.assertFalse(result["retry_authorized"])
                self.assertNotIn(ACCOUNT, repr(result))
                self.assertNotIn(ORDER, result.values())

    def test_absent_malformed_or_conflicting_is_not_nonexecution(self):
        lookup = acknowledged_tp_lookup(CLAIM, SUBMIT, EVENTS, today=TODAY)
        for snap, reason in (
            (snapshot([]), "ACK_ORDER_NOT_RETURNED_NOT_NONEXECUTION_PROOF"),
            ({"status":"UNAVAILABLE"}, "ORIGINAL_DAY_UNAVAILABLE"),
            (snapshot([broker_row("OPEN",0,2), broker_row()]), "ACK_ORDER_MULTIPLE_CONFLICTING_OBSERVATIONS"),
            (snapshot([{**broker_row(), "symbol":"OTHER"}]), "ACK_ORDER_IDENTITY_OR_QUANTITY_CONFLICT"),
            (snapshot([{**broker_row(), "remaining_qty_present":False}]), "ACK_ORDER_IDENTITY_OR_QUANTITY_CONFLICT"),
            (snapshot([{**broker_row(), "broker_operation":"CANCEL"}]), "ACK_ORDER_IDENTITY_OR_QUANTITY_CONFLICT"),
            (snapshot([{**broker_row("FILLED",2,0),"avg_price":0}]), "ACK_ORDER_FILL_PRICE_UNVERIFIED"),
        ):
            with self.subTest(reason=reason):
                result = assess_acknowledged_tp_snapshot(lookup, snap)
                self.assertEqual(result["reason"], reason)
                self.assertFalse(result["retry_authorized"])
        mismatch = snapshot([broker_row()])
        mismatch["scope"]["account_id"]="different"
        self.assertEqual(assess_acknowledged_tp_snapshot(lookup,mismatch)["reason"],"ORIGINAL_DAY_ACCOUNT_SCOPE_UNVERIFIED")
        incomplete=snapshot([broker_row()])
        incomplete["query"]["all_statuses"]=False
        self.assertEqual(assess_acknowledged_tp_snapshot(lookup,incomplete)["reason"],"ORIGINAL_DAY_QUERY_NOT_COMPLETE")
        mutated=snapshot([broker_row()])
        mutated["rows"][0]["filled_qty"]=2
        self.assertEqual(assess_acknowledged_tp_snapshot(lookup,mutated)["reason"],"ORIGINAL_DAY_SNAPSHOT_INTEGRITY_INVALID")

    def test_claim_and_original_ack_identity_required_before_query(self):
        reader=Mock(return_value=snapshot([broker_row()]))
        for claim, submission, events in (
            ({**CLAIM,"lifecycle_id":"new-cycle"},SUBMIT,EVENTS),
            ({**CLAIM,"attempt_state":"ABANDONED_PRE_SUBMIT"},SUBMIT,EVENTS),
            ({**CLAIM,"strategy_owner":"TQQQ_INFINITE"},SUBMIT,EVENTS),
            (CLAIM,SUBMIT,[SUBMIT]),
            (CLAIM,SUBMIT,[SUBMIT,{**ACK,"position_lifecycle_id":"new-cycle"}]),
            (CLAIM,SUBMIT,[SUBMIT,ACK,{**ACK,"broker_order_no":"different"}]),
            (CLAIM,{**SUBMIT,"strategy_owner":"TQQQ_INFINITE"},EVENTS),
        ):
            self.assertIsNone(preview_historical_ack(claim,submission,events,today=TODAY,
                snapshot_reader=reader,cache={},budget_available=lambda:True))
        reader.assert_not_called()
        cache={}
        results=[preview_historical_ack(CLAIM,SUBMIT,EVENTS,today=TODAY,
            snapshot_reader=reader,cache=cache,budget_available=lambda:True) for _ in range(2)]
        self.assertEqual(results[0],results[1])
        reader.assert_called_once_with(DAY)
        result=preview_historical_ack(CLAIM,SUBMIT,EVENTS,today=TODAY,
            snapshot_reader=reader,cache={},budget_available=lambda:False)
        self.assertEqual(result["reason"],"DEFERRED_TO_NEXT_BOUNDARY_BUDGET")
        reader.assert_called_once_with(DAY)

    def test_operational_historical_journal_reaches_original_day_before_scope_fence(self):
        from trader.us.db import repos
        from trader.us.execution import recovery_identity
        from trader import account_state
        engine=MagicMock()
        snapshot_reader=Mock(return_value=snapshot([broker_row()]))
        provider=SimpleNamespace(get_original_day_order_snapshot=snapshot_reader)
        with patch.dict(os.environ, {"WSL_RUN_MARKET":"US"}), \
                patch.object(repos,"load_active_execution_claim_attempts",return_value=[deepcopy(CLAIM)]), \
                patch.object(repos,"_get_engine_or_none",return_value=engine), \
                patch.object(repos,"_active_us_epoch",return_value="original-epoch"), \
                patch.object(account_state,"resolve_env_name",return_value="practice"), \
                patch.object(account_state,"get_account_key",return_value="fixture"), \
                patch.object(recovery_identity,"current_us_portfolio_epoch",return_value="current-portfolio"), \
                patch.object(journal,"load_order_events",return_value=deepcopy(EVENTS)), \
                patch.object(journal,"_restore_local_buy_acks",side_effect=lambda day,events:events), \
                patch.object(repos,"save_order_ack") as save, \
                patch.object(repos,"apply_broker_order_observation") as apply, \
                patch.object(repos,"mark_order_filled_by_reconcile") as settle, \
                patch.object(journal,"append_order_event") as append:
            result=journal.replay_order_journal(TODAY, provider=provider, include_active_claims=True,
                active_claims_only=True,active_claim_date_scope="historical")
            snapshot_reader.assert_called_once_with(DAY)
            self.assertEqual(result["historical_ack_observations"][0]["reason"],"ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED")
            self.assertGreater(result["unresolved_count"],0)
            self.assertEqual(result["status"],"UNRESOLVED")
            for method in (save,apply,settle,append):
                method.assert_not_called()
            snapshot_reader.reset_mock()
            journal.replay_order_journal(TODAY,provider=provider,include_active_claims=True,
                active_claims_only=True,active_claim_date_scope="current")
            snapshot_reader.assert_not_called()
