from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
import unittest
from zoneinfo import ZoneInfo
from unittest.mock import patch

from trader.compact_core_v4.decision_events import Scope, DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.kr_tp_protection import evaluate_kr_tp_protection
from trader.compact_core_v4.kr_selective_tp1_review import (
    freeze_new_kr_selective_tp1_review, review_kr_selective_tp1, KRPartialStopFill,
    KRPreTP1StopHistory, KRPriorDailyHigh,
)
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract, verified_contract


class KRSelectiveTP1PolicyReview(unittest.TestCase):
    def setUp(self):
        self.buy_scope=Scope("KR","practice:synthetic:01",date(2026,9,28),"e")
        self.scope=replace(self.buy_scope,trading_date=date(2026,9,29))
        self.now=datetime(2026,9,29,1,tzinfo=timezone.utc)
        self.prev=self.buy_scope.trading_date
        self.buy_at=self.now-timedelta(days=1,hours=1)
        self.prior_close=self.now-timedelta(days=1)+timedelta(hours=5,minutes=30)
        self.symbol="005930"
        self.cycle="new-synthetic-cycle"
        with patch.dict(os.environ,{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
            self.base=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id=self.cycle,runner_version="US_V3",code=self.symbol)
        self.new=freeze_new_kr_selective_tp1_review(base=self.base,buy_scope=self.buy_scope,environment="practice",symbol=self.symbol,
                cycle=self.cycle,entry_style="ENTRY_MOMENTUM_SWING",original_buy_event_digest="a"*64,original_buy_event_at=self.buy_at,explicitly_selected=True)
        self.daily=KRPriorDailyHigh(self.scope,self.symbol,self.prev,self.prior_close,self.now-timedelta(hours=1),
                    Decimal(76100),"KIS",True,"b"*64,"c"*64,"d"*64)
        self.clean=KRPreTP1StopHistory(self.scope,self.symbol,self.cycle,self.now,True,"e"*64,True,())
        self.fill=KRPartialStopFill(self.buy_scope,self.symbol,self.cycle,"1234","f"*64,
                    self.now-timedelta(days=1),40,20,20,native_order_at=self.buy_at+timedelta(minutes=5))
        self.stopped=replace(self.clean,fills=(self.fill,))

    def item(self,bid=78100,last=78100,seconds=0,seq=1):
        source=self.now-timedelta(seconds=seconds)
        k=source.astimezone(ZoneInfo("Asia/Seoul"))
        q=adapt_native_quote(dict(market="KR",symbol=self.symbol,requested_symbol=self.symbol,
                source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET",shared_generation="g",
                received_at=source.timestamp(),last=last,bid=bid,ask=(bid+100 if bid is not None else None),
                stck_bsop_date=k.strftime("%Y%m%d"),stck_cntg_hour=k.strftime("%H%M%S")),
                scope=self.scope,symbol=self.symbol,expected_generation="g",local_sequence=seq)
        self.assertIsNotNone(q)
        work=DecisionWorkset(self.scope,frozenset({self.symbol}),frozenset({"122630"}),frozenset())
        return bind_quote(q,work)[0]

    def args(self,**changes):
        return dict(scope=self.scope,position_cycle_id=self.cycle,contract=self.base,candidate=self.new,
                stage_states={},authoritative_position=True,holding_qty=33,orderable_qty=33,
                verified_entry_price=73000,native_decision_price=78100,native_price_field="bid",
                unresolved_sell=False,priority_clear=True,verified_stage_state=True,verified_quote_owner=True,
                now=self.now,max_quote_age=timedelta(seconds=5),stop_history=self.clean,prior_daily=self.daily,
                expected_prior_date=self.prev,current_price_basis_digest="d"*64)|changes

    def review(self,item=None,**changes):
        item=item if item is not None else self.item()
        return review_kr_selective_tp1(item,**self.args(**changes))

    def legacy(self,item,**changes):
        a=self.args(**changes)
        return evaluate_kr_tp_protection(item,**{k:a[k] for k in
            ("scope","position_cycle_id","contract","stage_states","authoritative_position","holding_qty",
             "orderable_qty","verified_entry_price","native_decision_price","native_price_field","unresolved_sell")})

    def test_strict_breakout_equal_below_and_prior_stop_override(self):
        rows=((78100,33,self.clean,"KEEP25",8),(76100,33,self.clean,"FULL",33),
              (76000,33,self.clean,"FULL",33),(78100,20,self.stopped,"FULL",20))
        for bid,qty,history,mode,target in rows:
            with self.subTest(bid=bid,qty=qty,mode=mode):
                item=self.item(bid=bid,last=bid)
                r=self.review(item,holding_qty=qty,orderable_qty=qty,native_decision_price=bid,stop_history=history)
                self.assertEqual((mode,target),(r.classification,r.target_qty))
                self.assertEqual(self.legacy(item,holding_qty=qty,orderable_qty=qty,native_decision_price=bid),r.legacy_decision)
                self.assertFalse(r.order_authorized)
                payload=json.loads(r.target_payload_json)
                self.assertEqual(target,payload["target_qty"])
                self.assertEqual(str(bid),payload["decision_bid"])
                self.assertEqual(self.new.sha256,payload["candidate_contract_sha"])
                self.assertEqual(self.base["sha256"],payload["legacy_contract_sha"])
                self.assertEqual(r.target_digest,sha256(r.target_payload_json.encode()).hexdigest())

    def test_missing_proof_fallback_and_first_priority_stop_proof(self):
        for changes in (dict(stop_history=None),dict(stop_history=replace(self.clean,complete=False)),
                        dict(stop_history=replace(self.clean,observed_at=self.now-timedelta(seconds=1))),
                        dict(stop_history=replace(self.clean,observed_at=self.buy_at-timedelta(days=1))),
                        dict(prior_daily=None),dict(prior_daily=replace(self.daily,complete=False)),
                        dict(prior_daily=replace(self.daily,source="CACHE")),
                        dict(prior_daily=replace(self.daily,prior_trade_date=date(2026,9,25))),
                        dict(prior_daily=replace(self.daily,observed_at=self.now+timedelta(seconds=1))),
                        dict(prior_daily=replace(self.daily,observed_at=self.prior_close-timedelta(seconds=1))),
                        dict(prior_daily=replace(self.daily,completed_session_close_at=self.now)),
                        dict(current_price_basis_digest="1"*64),dict(expected_prior_date=None),
                        dict(prior_daily=replace(self.daily,high=Decimal("NaN")))):
            with self.subTest(changes=changes):
                r=self.review(**changes)
                self.assertEqual(("FALLBACK",8),(r.classification,r.target_qty))
                self.assertFalse(r.order_authorized)
                self.assertIsNotNone(r.target_digest)
        r=self.review(holding_qty=20,orderable_qty=20,stop_history=self.stopped,prior_daily=None)
        self.assertEqual(("FULL",20),(r.classification,r.target_qty))

    def test_attempt_not_fill_foreign_cycle_future_and_padded_duplicates(self):
        bads=(replace(self.fill,filled_qty=0),replace(self.fill,cycle="another"),
              replace(self.fill,scope=replace(self.buy_scope,account="other")),replace(self.fill,reason="TP1"),
              replace(self.fill,settled_observed_at=self.now),replace(self.fill,requested_qty=40),
              replace(self.fill,native_order_at=None),replace(self.fill,native_order_at=self.buy_at-timedelta(seconds=1)),
              replace(self.fill,settled_observed_at=self.buy_at-timedelta(seconds=1)))
        for bad in bads:
            r=self.review(stop_history=replace(self.stopped,fills=(bad,)))
            self.assertEqual(("FALLBACK",8),(r.classification,r.target_qty))
        duplicate=replace(self.fill,native_order_ref="001234")
        r=self.review(stop_history=replace(self.stopped,fills=(self.fill,duplicate)))
        self.assertEqual(("FALLBACK",8),(r.classification,r.target_qty))

    def test_prior_settlement_clock_not_fabricated_execution_time(self):
        earlier_scope=replace(self.buy_scope,trading_date=self.prev-timedelta(days=3))
        earlier_buy=self.buy_at-timedelta(days=3)
        earlier=freeze_new_kr_selective_tp1_review(base=self.base,buy_scope=earlier_scope,environment="practice",
            symbol=self.symbol,cycle=self.cycle,entry_style="ENTRY_PULLBACK",original_buy_event_digest="a"*64,
            original_buy_event_at=earlier_buy,explicitly_selected=True)
        prior=replace(self.fill,native_order_at=None)
        r=self.review(candidate=earlier,holding_qty=20,orderable_qty=20,stop_history=replace(self.stopped,fills=(prior,)))
        self.assertEqual(("FULL",20),(r.classification,r.target_qty))
        # An already settled prior-day order can have a later durable observation.
        delayed=replace(prior,settled_observed_at=self.now-timedelta(minutes=1))
        r=self.review(candidate=earlier,holding_qty=20,orderable_qty=20,stop_history=replace(self.stopped,fills=(delayed,)))
        self.assertEqual("FULL",r.classification)
        not_yet=replace(self.stopped,observed_at=self.now-timedelta(hours=2),fills=(delayed,))
        self.assertEqual("FALLBACK",self.review(candidate=earlier,holding_qty=20,orderable_qty=20,stop_history=not_yet).classification)

    def test_candidate_sizes_one_two_three_and_original_threshold(self):
        for qty,partial in ((1,0),(2,1),(3,1)):
            with self.subTest(qty=qty):
                r=self.review(holding_qty=qty,orderable_qty=qty)
                self.assertEqual(("KEEP25",partial),(r.classification,r.target_qty))
                full=self.review(self.item(bid=76100,last=76100),holding_qty=qty,orderable_qty=qty,
                                 native_decision_price=76100)
                self.assertEqual(("FULL",qty),(full.classification,full.target_qty))
                no_trigger=self.review(self.item(bid=74000,last=74000),holding_qty=qty,orderable_qty=qty,
                                       native_decision_price=74000)
                self.assertEqual(("LEGACY_UNCHANGED",0),(no_trigger.classification,no_trigger.target_qty))
                self.assertEqual("TP_THRESHOLD_NOT_MET",no_trigger.legacy_decision.reason)

    def test_original_native_trigger_is_not_replaced_by_bid_or_last(self):
        # LAST is the original engine's explicitly selected trigger, BID alone
        # classifies. A contradictory LAST cannot stand in for the BID input.
        item=self.item(bid=76000,last=78100)
        r=self.review(item,native_price_field="last",native_decision_price=78100)
        self.assertEqual(("FULL",33),(r.classification,r.target_qty))
        self.assertEqual("78100",json.loads(r.target_payload_json)["trigger_price"])
        self.assertEqual("76000",json.loads(r.target_payload_json)["decision_bid"])
        r=self.review(self.item(bid=None,last=78100),native_price_field="last",native_decision_price=78100)
        self.assertEqual(("FALLBACK",8),(r.classification,r.target_qty))
        self.assertIsNone(r.target_digest)

    def test_no_candidate_for_unsafe_order_context_or_second_stage(self):
        for changes in (dict(unresolved_sell=True),dict(priority_clear=False),dict(verified_quote_owner=False),
                        dict(authoritative_position=False),dict(verified_stage_state=False),dict(orderable_qty=2),
                        dict(holding_qty=True,orderable_qty=True)):
            r=self.review(**changes)
            self.assertEqual(0,r.target_qty)
            self.assertFalse(r.order_authorized)
            self.assertIsNone(r.target_digest)
        r=self.review(self.item(seconds=6))
        self.assertEqual(0,r.target_qty);self.assertIsNone(r.target_digest)
        for state in ({"status":"ACK"},{"status":"CANCELLED"},{"status":"RETRY_READY"},
                      {"status":"FILLED","broker_fill_proven":True},{"status":"NOT_TRIGGERED","target_qty":False},
                      {"status":"NOT_TRIGGERED","target_qty":33}):
            r=self.review(stage_states={"TP1":state})
            self.assertEqual("LEGACY_UNCHANGED",r.classification);self.assertIsNone(r.target_digest)
        r=self.review(stage_states={"TP2":{"status":"FILLED","broker_fill_proven":True}})
        self.assertEqual("LEGACY_UNCHANGED",r.classification);self.assertIsNone(r.target_digest)

    def test_frozen_new_buy_only_and_original_v2_v3_unchanged(self):
        self.assertTrue(verified_contract(self.base))
        self.assertIsNone(freeze_new_kr_selective_tp1_review(base=self.base,buy_scope=self.buy_scope,environment="practice",
                symbol=self.symbol,cycle=self.cycle,entry_style="ENTRY_PULLBACK",original_buy_event_digest="a"*64,original_buy_event_at=self.buy_at,
                explicitly_selected=False))
        for changes in (dict(entry_style="ENTRY_MOMENTUM_DAY"),dict(existing=self.new),
                        dict(cycle="old"),dict(original_buy_event_digest="invalid"),dict(environment="real"),
                        dict(original_buy_event_at=self.now)):
            args=dict(base=self.base,buy_scope=self.buy_scope,environment="practice",symbol=self.symbol,cycle=self.cycle,
                      entry_style="ENTRY_PULLBACK",original_buy_event_digest="a"*64,original_buy_event_at=self.buy_at,explicitly_selected=True)|changes
            with self.assertRaises(ValueError):
                freeze_new_kr_selective_tp1_review(**args)
        for policy in (None,replace(self.new,style="ENTRY_PULLBACK"),replace(self.new,cycle="other"),
                       replace(self.new,original_buy_event_digest="1"*64),replace(self.new,environment="real"),
                       replace(self.new,original_buy_event_at=self.buy_at+timedelta(seconds=1)),
                       replace(self.new,buy_scope=replace(self.buy_scope,trading_date=date(2026,9,30)))):
            r=self.review(candidate=policy)
            self.assertEqual(self.legacy(self.item()),r.legacy_decision)
            self.assertEqual(("LEGACY_UNCHANGED",8),(r.classification,r.target_qty))
            self.assertIsNone(r.target_digest)
        # The legacy checker may accept a six-digit KODEX/Unicode code; this
        # independent PB1 candidate must not enroll either, even with new SHA.
        with patch.dict(os.environ,{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
            for excluded in ("122630","０１２３４５"):
                old=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                    trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                    trading_epoch_id=self.scope.epoch,position_cycle_id=self.cycle,runner_version="US_V3",code=excluded)
                self.assertTrue(verified_contract(old))
                with self.assertRaises(ValueError):
                    freeze_new_kr_selective_tp1_review(base=old,buy_scope=self.buy_scope,environment="practice",
                        symbol=excluded,cycle=self.cycle,entry_style="ENTRY_PULLBACK",original_buy_event_digest="a"*64,
                        original_buy_event_at=self.buy_at,explicitly_selected=True)
        # Runner and later stages remain entirely in native old evaluation.
        for state in ({"TP1":{"status":"FILLED","broker_fill_proven":True}},
                      {k:{"status":"FILLED","broker_fill_proven":True} for k in ("TP1","TP2","TP3")}):
            r=self.review(stage_states=state)
            self.assertEqual(self.legacy(self.item(),stage_states=state),r.legacy_decision)
            self.assertEqual("LEGACY_UNCHANGED",r.classification)
            self.assertIsNone(r.target_digest)

    def test_review_immutable_original_event_but_no_retry_authority(self):
        item=self.item();r=self.review(item);again=self.review(item)
        self.assertEqual(r,again)
        changed=self.review(self.item(bid=76100,last=76100,seq=2),native_decision_price=76100)
        self.assertNotEqual(r.target_digest,changed.target_digest)
        self.assertFalse(r.order_authorized or changed.order_authorized)
        # A later quote proposes new evidence; it must not replace a previously
        # frozen target. The common durable layer, not this pure review, owns that.
        self.assertEqual(8,json.loads(r.target_payload_json)["target_qty"])
        self.assertEqual(33,json.loads(changed.target_payload_json)["target_qty"])


if __name__ == "__main__":
    unittest.main()
