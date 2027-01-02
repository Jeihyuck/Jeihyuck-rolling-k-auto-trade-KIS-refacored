"""Actual original KR native BUY evaluator context -> validation-only typed adapter."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import os
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from test_tp1_native_buy_enrollment_fixture import KRAtomicEnrollment
from kr_tp1_candidate_bridge import (
    build_kr_policy_review_envelope,verify_kr_policy_review_envelope,
    verify_kr_policy_review_envelope_from_history,kr_target_review_binding,
)
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.compact_core_v4.decision_events import Lane,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.decision_payload import encode,event_identity,_dump,_event
from trader.compact_core_v4.durable_decision_inbox import DurableDecisionClaim
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.kr_selective_tp1_review import (
    freeze_new_kr_selective_tp1_review,review_kr_selective_tp1,KRPreTP1StopHistory,KRPriorDailyHigh,
)


class KRMarketAdapterFixture(unittest.TestCase):
    # Reuse exact independent common fixture setup and unique preactivation
    # target binding; its synthetic existing aliases are not changed here.
    setUp=KRAtomicEnrollment.setUp
    tearDown=KRAtomicEnrollment.tearDown
    make=KRAtomicEnrollment.make
    make_ws=KRAtomicEnrollment.make_ws
    ws_trade=KRAtomicEnrollment.ws_trade
    setup_native_buy=KRAtomicEnrollment.setup_native_buy
    count=KRAtomicEnrollment.count

    def prepare(self):
        rt,ident,args,arm=self.setup_native_buy()
        with patch.dict(os.environ,{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
            base=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.claim.scope.account,
                trading_epoch_id=self.claim.scope.epoch,position_cycle_id=ident.lifecycle_id,
                runner_version="US_V3",code="005930")
        h=rt._buy;orig_eval=h._reserve_kr_native_advisory;orig_handoff=h.reserve_then_complete
        seen={}
        def capture_eval(claim,**kw):
            self.assertEqual(self.claim,claim)
            q=kw["quote"];decision=evaluate_kr_entry_advisory(claim.item,quote=q,now=kw["now"],style=kw["style"],
                vwap=kw["vwap"],vwap_verified=kw["vwap_verified"],pivot=kw["pivot"],trigger_ok=kw["trigger_ok"],
                setup_ok=kw["setup_ok"],order_price=float(q.ask),native_price_field="ask")
            _,d=encode(claim.item)
            pre=["KR_NATIVE_WS_TIMING_V2",d,_event(q.event),str(q.last),str(q.bid),str(q.ask),kw["now"].isoformat(),
                kw["style"],kw["vwap"],kw["vwap_verified"],kw["pivot"],kw["trigger_ok"],kw["setup_ok"],
                str(kw["max_quote_age"]),kw["policy_witness"],decision,kw["_ws_proof"]]
            seen["ctx"]=dict(quote=q,style=kw["style"],now=kw["now"],max_quote_age=kw["max_quote_age"],
                native_evidence_preimage=pre,native_preimage=_dump(pre))
            return orig_eval(claim,**kw)
        def capture_handoff(claim,**native):
            self.assertEqual(self.claim,claim)
            self.assertEqual(sha256(seen["ctx"]["native_preimage"].encode()).hexdigest(),native["_native_evidence"])
            seen["native"]=deepcopy(native)
            seen["binding"]=build_kr_policy_review_envelope(ident=ident,symbol="005930",claim=claim,
                ctx=seen["ctx"],native=native,base_contract=base,explicitly_selected=True)
            # This adapter is observational: actual ordinary native cash
            # reservation continues unchanged; no common candidate sidecar
            # or sell action is written by this test.
            return orig_handoff(claim,**native)
        with patch.object(h,"_reserve_kr_native_advisory",side_effect=capture_eval), \
             patch.object(h,"reserve_then_complete",side_effect=capture_handoff):
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_verified_entry(self.claim,**args).status)
        self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal));self.assertEqual(0,self.count(self.g.reservations))
        return rt,ident,base,seen

    def test_market_binding_actual_native_buy_context_and_original_replay(self):
        rt,ident,base,seen=self.prepare()
        ctx=seen["ctx"];native=seen["native"];binding=seen["binding"]
        self.assertEqual("KR_SELECTIVE",binding["mode"])
        self.assertIs(binding["order_authorized"],False)
        self.assertIsNone(binding["candidate_lifecycle_id"])
        self.assertEqual(native["_kr_buy_proof"]["portfolio_epoch_id"],binding["candidate_portfolio_epoch_id"])
        self.assertEqual(ctx["now"].isoformat(),binding["buy_event_at"])
        self.assertEqual(encode(self.claim.item)[1],binding["buy_event_digest"])
        live=dict(ident=ident,symbol="005930",claim=self.claim,ctx=ctx,native=native,base_contract=base)
        self.assertTrue(verify_kr_policy_review_envelope(binding,**live))
        self.assertIsNone(build_kr_policy_review_envelope(**live,explicitly_selected=False))
        historic=dict(ident=ident,symbol="005930",item=self.claim.item,bar_event_id=self.claim.identity,
            bar_event_digest=encode(self.claim.item)[1],quote=ctx["quote"],style=ctx["style"],
            decision_at=ctx["now"],max_quote_age=ctx["max_quote_age"],
            native_evidence_preimage=ctx["native_preimage"],native_kr_buy_proof=native["_kr_buy_proof"],
            base_contract=base)
        self.assertTrue(verify_kr_policy_review_envelope_from_history(binding,**historic))
        for altered in (dict(decision_at=ctx["now"]+timedelta(milliseconds=1)),dict(style="ENTRY_MOMENTUM_SWING"),
            dict(bar_event_digest="0"*64),dict(native_evidence_preimage=ctx["native_preimage"]+" "),
            dict(native_kr_buy_proof=native["_kr_buy_proof"]|{"quote_deadline":"2026-12-24T00:00:00+00:00"}),
            dict(native_kr_buy_proof=native["_kr_buy_proof"]|{"requested_qty":3})):
            self.assertFalse(verify_kr_policy_review_envelope_from_history(binding,**(historic|altered)))
        for altered in (dict(ctx=ctx|{"now":ctx["now"]+timedelta(milliseconds=1)}),
                        dict(native=native|{"qty":3}),dict(native=native|{"_kr_buy_proof":native["_kr_buy_proof"]|{"position_cycle_id":"other"}}),
                        dict(base_contract=base|{"runner_min_remain_pct":0.0})):
            self.assertFalse(verify_kr_policy_review_envelope(binding,**(live|altered)))
        forged=binding|{"candidate_sha":"0"*64}
        self.assertFalse(verify_kr_policy_review_envelope(forged,**live))
        self.assertFalse(verify_kr_policy_review_envelope_from_history(forged,**historic))
        # No candidate order, real authority, native distinct lifecycle, or
        # history-to-current contract re-creation is claimed.

    def test_market_target_shape_validation_is_not_current_custody_authority(self):
        _,ident,base,seen=self.prepare()
        ctx=seen["ctx"];binding=seen["binding"];scope=self.claim.scope;symbol="005930"
        candidate=freeze_new_kr_selective_tp1_review(base=base,buy_scope=scope,environment="practice",symbol=symbol,
            cycle=ident.lifecycle_id,entry_style=ctx["style"],original_buy_event_digest=encode(self.claim.item)[1],
            original_buy_event_at=ctx["now"],explicitly_selected=True)
        self.assertEqual(candidate.sha256,binding["candidate_sha"])
        # Shape-only synthetic subsequent protection claim (no DB token,
        # no settlement/custody/order permission). Common actual terminal
        # BUY + writer target registry will verify those separate facts.
        now=ctx["now"]+timedelta(seconds=1)
        pd=scope.trading_date-timedelta(days=1)
        pc=datetime(pd.year,pd.month,pd.day,15,30,tzinfo=ZoneInfo("Asia/Seoul"))
        daily=KRPriorDailyHigh(scope,symbol,pd,pc,now-timedelta(seconds=1),Decimal(26),"KIS",True,"a"*64,"b"*64,"c"*64)
        stop=KRPreTP1StopHistory(scope,symbol,ident.lifecycle_id,now,True,"d"*64,True,())
        def review(bid,seq,prior):
            q=adapt_native_quote(dict(market="KR",symbol=symbol,requested_symbol=symbol,source_identity="KIS_WS_PARSED_SYMBOL",
                source="KIS_WEBSOCKET",shared_generation="synthetic-target",received_at=now.timestamp(),
                last=bid,bid=bid,ask=bid+1,stck_bsop_date=scope.trading_date.strftime("%Y%m%d"),
                stck_cntg_hour=now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")),
                scope=scope,symbol=symbol,expected_generation="synthetic-target",local_sequence=seq)
            item=bind_quote(q,DecisionWorkset(scope,frozenset({symbol}),frozenset(),frozenset()))[0]
            claim=DurableDecisionClaim(scope,Lane.PB1_PROTECTION,1,event_identity(item),"SHAPE_ONLY_NO_AUTH",item)
            r=review_kr_selective_tp1(item,scope=scope,position_cycle_id=ident.lifecycle_id,
                contract=base,candidate=candidate,stage_states={},authoritative_position=True,holding_qty=2,orderable_qty=2,
                verified_entry_price=25,native_decision_price=bid,native_price_field="bid",unresolved_sell=False,
                priority_clear=True,verified_stage_state=True,verified_quote_owner=True,now=now,max_quote_age=timedelta(seconds=5),
                stop_history=stop,prior_daily=prior,expected_prior_date=pd,current_price_basis_digest="c"*64)
            return r,claim
        for bid,seq,prior,mode,qty in ((27,1,daily,"KEEP25",1),(26,2,daily,"FULL",2),(27,3,None,"FALLBACK",1)):
            r,claim=review(bid,seq,prior)
            x=kr_target_review_binding(r,enrolled=binding,current_claim=claim)
            self.assertIsNotNone(x)
            self.assertEqual((mode,qty,Decimal(bid),False),(x["mode"],x["target_qty"],x["first_decision_price"],x["order_authorized"]))
            self.assertEqual(binding["candidate_sha"],x["candidate_sha"])
            self.assertIsNone(kr_target_review_binding(replace(r,target_qty=3),enrolled=binding,current_claim=claim))
            self.assertIsNone(kr_target_review_binding(r,enrolled=binding|{"candidate_lifecycle_id":"invented"},current_claim=claim))
            self.assertIsNone(kr_target_review_binding(r,enrolled=binding,current_claim=replace(claim,identity="0"*64)))
        # Original cash action is still exactly one ordinary pending BUY;
        # no output above may be mistaken for terminal BUY proof or trade.
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))
