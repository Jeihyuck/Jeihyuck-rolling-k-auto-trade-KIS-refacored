"""Native calendar/owner gates tested with isolated DB and fake transport."""
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo
import os
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.kr_session_gate import KRRegularHoursWitness,KRSessionWindow,IsolatedKRSessionGate
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,DecisionEvent,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_completed_bar,bind_quote
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.kr_tp_protection import evaluate_kr_tp_protection
from trader.compact_core_v4.kr_stop_protection import evaluate_kr_stop_protection
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract,calculate_next_tp_stage
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.execution_state import SemanticActionIdentity
from trader import time_utils
import test_reservation_gateway as sell_fixture
import test_buy_preio_fence as buy_fixture
import test_buy_decision_handoff as buy_handoff_fixture

KST=ZoneInfo("Asia/Seoul")
NORMAL=date(2026,12,24)
LATE=date(2027,1,4)
EXCEPTION_SOURCE="https://kind.krx.co.kr/external/2026/12/17/000119/20261216003059/99303.htm"

def at(h,m=0,s=0,day=NORMAL):
    return datetime.combine(day,time(h,m,s),KST)

def window(scope,owner="am",*,cutoff=None,cap=None,enabled=None,hours=None):
    d=scope.trading_date
    hours=hours or KRRegularHoursWitness(d,time(10) if d==LATE else time(9),time(15,30),
        EXCEPTION_SOURCE if d==LATE else "isolated-regular-hours-fixture",True)
    return KRSessionWindow(scope,owner,hours,cutoff or at(15,15,day=d),
        cap or at(15,30,day=d),owner not in ("close","protection_day") if enabled is None else enabled)

def quote(s,symbol,when,mark=108,seq=1):
    e=DecisionEvent(s,symbol,EventKind.QUOTE,"native-ws-fixture","g1",seq,when,when)
    return QuoteSnapshot(e,Decimal(mark),Decimal(mark),Decimal(mark+1))

def bars(s,symbol,start,n):
    w=IncrementalBarWindow(s,symbol,"bars","g1",session_open=start)
    for i in range(n):
        t=start+timedelta(minutes=i);end=t+timedelta(minutes=1)
        e=DecisionEvent(s,symbol,EventKind.MINUTE_COMPLETED,"bars","g1",i,end,end)
        b=CompletedBar(e,t,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w.add(b)
    return b,w.snapshot()

class KRWindowContract(unittest.TestCase):
    def test_normal_native_am_pm_close_and_gap(self):
        s=Scope("KR","practice:fixture",NORMAL,"e")
        am=window(s);pm=window(s,"afternoon");close=window(s,"close")
        self.assertEqual((at(9,0,5),at(12,55)),(am.start,am.hard_end))
        self.assertEqual((at(13),at(15,10)),(pm.start,pm.hard_end))
        self.assertEqual((at(15,10),at(15,30)),(close.start,close.hard_end))
        self.assertFalse(am.allows(s,Lane.PB1_PROTECTION,at(9)))
        self.assertTrue(am.allows(s,Lane.PB1_PROTECTION,at(9,0,5)))
        self.assertFalse(am.allows(s,Lane.PB1_PROTECTION,at(12,55)))
        self.assertFalse(pm.allows(s,Lane.PB1_PROTECTION,at(12,59,59)))
        self.assertTrue(pm.allows(s,Lane.ENTRY,at(13)))
        self.assertFalse(pm.allows(s,Lane.ENTRY,at(15,10)))
        self.assertTrue(close.allows(s,Lane.PB1_PROTECTION,at(15,29,59)))
        self.assertTrue(close.allows(s,Lane.INFINITE_PROTECTION,at(15,29,59)))
        self.assertFalse(close.allows(s,Lane.ENTRY,at(15,10)))
        self.assertFalse(close.allows(s,Lane.PB1_PROTECTION,at(15,30)))
        independent=window(s,"protection_day")
        for ts in (at(12,55),at(12,57),at(13),at(15,10),at(15,29,59)):
            self.assertTrue(independent.allows(s,Lane.PB1_PROTECTION,ts))
            self.assertTrue(independent.allows(s,Lane.INFINITE_PROTECTION,ts))
            self.assertFalse(independent.allows(s,Lane.ENTRY,ts))
        self.assertFalse(independent.allows(s,Lane.PB1_PROTECTION,at(15,30)))
        with self.assertRaises(ValueError):window(s,"protection_day",enabled=True)

    def test_official_late_open_and_preopen_contamination(self):
        s=Scope("KR","practice:fixture",LATE,"e");w=window(s)
        self.assertEqual(at(10,0,5,day=LATE),w.start)
        self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(9,59,59,day=LATE)))
        self.assertTrue(w.allows(s,Lane.PB1_PROTECTION,at(10,0,5,day=LATE)))
        with self.assertRaises(ValueError):
            window(s,hours=KRRegularHoursWitness(LATE,time(9),time(15,30),EXCEPTION_SOURCE,True))
        work=DecisionWorkset(s,frozenset({"H"}),frozenset(),frozenset({"C"}),frozenset({"C"}))
        now=at(10,30,day=LATE)
        g=IsolatedKRSessionGate(w,lambda:now)
        # A wrong 09:00 opening proof still has a completed 10:30 bar;
        # the older bars must not count as the actual opening 30.
        b,old=bars(s,"C",at(9,day=LATE),90)
        self.assertEqual(1,len(bind_completed_bar(b,old,work)))
        self.assertEqual((),g.bar(b,old,work))
        self.assertFalse(g.allows_item(bind_completed_bar(b,old,work)[0]))
        b,right=bars(s,"C",at(10,day=LATE),30)
        self.assertTrue(right.opening_complete)
        self.assertEqual(1,len(g.bar(b,right,work)))
        self.assertEqual((),g.quote(quote(s,"H",at(9,59,day=LATE)),work))

    def test_closed_unknown_or_unverified_source_fail_closed(self):
        for d in (date(2026,12,25),date(2026,12,26),date(2026,12,31),date(2099,1,2)):
            with self.assertRaises(ValueError):window(Scope("KR","fixture",d,"e"))
        s=Scope("KR","fixture",NORMAL,"e")
        for reason in ("UNSUPPORTED_CALENDAR_YEAR_FAIL_OPEN","KRX_CALENDAR_UNAVAILABLE_FAIL_OPEN"):
            with patch.object(time_utils,"resolve_krx_trading_day_strict",return_value=("OPEN",reason)):
                with self.assertRaises(ValueError):window(s)
        with self.assertRaises(ValueError): KRRegularHoursWitness(NORMAL,time(9),time(15,30),"fixture",False)
        with self.assertRaises(ValueError):window(s,hours=KRRegularHoursWitness(date(2026,12,23),time(9),time(15,30),"fixture",True))
        with self.assertRaises(ValueError):window(s,"close",enabled=True)
        with patch("trader.compact_core_v4.kr_session_gate._OVERRIDE_FILE",Path("/nonexistent/verified-kr-hours.json")):
            # Bad configuration is never a valid window, including absent override file.
            with self.assertRaises(ValueError):window(s)

    def test_cutoff_cap_and_wrong_market_scope(self):
        s=Scope("KR","fixture",NORMAL,"e");w=window(s,"afternoon",cutoff=at(14),cap=at(15))
        self.assertTrue(w.allows(s,Lane.ENTRY,at(13,59,59)))
        self.assertFalse(w.allows(s,Lane.ENTRY,at(14)))
        self.assertTrue(w.allows(s,Lane.PB1_PROTECTION,at(14,59,59)))
        self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(15)))
        self.assertFalse(w.allows(Scope("KR","other",NORMAL,"e"),Lane.PB1_PROTECTION,at(14)))
        self.assertFalse(w.allows(Scope("US","fixture",NORMAL,"e"),Lane.PB1_PROTECTION,at(14)))
        self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,datetime(2026,12,24,14)))
        self.assertFalse(window(s,"afternoon",enabled=False).allows(s,Lane.ENTRY,at(14)))

class KRSellGate(unittest.TestCase):
    setUp=sell_fixture.ReservationGatewayContract.setUp
    reserve=sell_fixture.ReservationGatewayContract.reserve
    count=sell_fixture.ReservationGatewayContract.count
    identity=sell_fixture.ReservationGatewayContract.identity
    def tearDown(self):
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        sell_fixture.ReservationGatewayContract.tearDown(self)
    def setup_lane(self,owner="afternoon",cutoff=None,cap=None):
        self.now=at(14)
        self.gate=IsolatedKRSessionGate(window(self.scope,owner,cutoff=cutoff,cap=cap),lambda:self.now)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g,kr_session_gate=self.gate)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        for lane in Lane:self.inbox.initialize(self.scope,lane,term=1,capacity=4)
        with self.engine.begin() as c:
            for sym,life,owner in (("005930","life5","PB1"),("086280","life6","PB1"),("122630","life7","KR_INFINITE")):
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=sym,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner=owner,lifecycle=life,symbol=sym))
        self.work=DecisionWorkset(self.scope,frozenset({"005930","086280"}),frozenset({"122630"}),frozenset({"C"}),frozenset({"C"}))
    def claim(self,symbol,mark=108,lane=Lane.PB1_PROTECTION):
        item=self.gate.quote(quote(self.scope,symbol,self.now,mark),self.work)[0]
        self.assertEqual("QUEUED",self.inbox.offer(item))
        claim=self.inbox.claim_next(self.scope,lane,term=1)
        self.assertEqual(symbol,claim.item.event.symbol)
        return claim
    def args(self,symbol,life,action,attempt,qty):
        return dict(identity=self.identity(life=life,action=action),attempt_id=attempt,client_order_key="key-"+attempt,qty=qty,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
    def arm_args(self,symbol,args):
        return dict(scope=self.scope,identity=args["identity"],symbol=symbol,attempt_id=args["attempt_id"],writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)

    def test_native_tp_and_hard_stop_in_legacy_am_pm_gap(self):
        self.setup_lane(owner="protection_day",cutoff=at(12,30));self.now=at(12,57)
        f=IsolatedPreIOFence(self.g,kr_session_gate=self.gate);t=FakeTransport()
        self.assertFalse(window(self.scope).allows(self.scope,Lane.PB1_PROTECTION,self.now))
        self.assertFalse(window(self.scope,"afternoon").allows(self.scope,Lane.PB1_PROTECTION,self.now))
        b,bw=bars(self.scope,"C",at(9),237)
        self.assertEqual((),self.gate.bar(b,bw,self.work))
        # Existing native Korean TP policy, no new thresholds or fake approval.
        c=self.claim("005930")
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,trading_epoch_id=self.scope.epoch,position_cycle_id="life5",runner_version="US_V2",code="005930")
        d=evaluate_kr_tp_protection(c.item,scope=self.scope,position_cycle_id="life5",contract=contract,stage_states={},authoritative_position=True,holding_qty=10,orderable_qty=10,verified_entry_price=100,native_decision_price=108,native_price_field="bid",unresolved_sell=False)
        self.assertEqual(d,calculate_next_tp_stage(contract=contract,stage_states={},holding_qty=10,orderable_qty=10,verified_entry_price=100,executable_price=108))
        self.assertEqual(("ACTIVE_TP","TP1",2),(d.action,d.stage,d.target_qty))
        args=self.args("005930","life5","SELL:TP1","tp",d.target_qty)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_then_complete(c,**args).status)
        self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(f.arm(**self.arm_args("005930",args)),t,verified_fresh_quote=True))
        # Another symbol's protection can proceed without awaiting TP ACK.
        c=self.claim("086280",94)
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"086280",10,10),),ledger_rows=(OwnershipWitness(self.scope,"086280","PB1","life6",10),),broker_snapshot_complete=True,ledger_scope_verified=True)
        p=dict(env="practice",strategy="pb1_pullback_close",exit_policy_family="SWING_STAGED_EXIT",code="086280",position_cycle_id="life6",portfolio_epoch_id="portfolio",trading_epoch_id=self.scope.epoch,avg_buy_price=100.0,stop_price_at_entry=92.0,orderable_qty=10,qty=10,position_meta={},entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":8.0,"initial_stop":92.0}})
        d=evaluate_kr_stop_protection(c.item,holdings=hp,position=p,native_mark=94,native_price_field="bid",native_tick_id="native-tick")
        self.assertEqual(d.native,evaluate_kr_pb1_paper_stop36(p,mark=94,env="practice",strategy_owner="pb1_pullback_close",tick_id="native-tick"))
        self.assertEqual(10,d.advisory_sell_qty)
        args=self.args("086280","life6","SELL:FINAL_STOP","stop",10)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_then_complete(c,**args).status)
        self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(f.arm(**self.arm_args("086280",args)),t,verified_fresh_quote=True))
        self.assertEqual(["tp","stop"],t.requests)
        self.assertEqual(Lane.INFINITE_PROTECTION,self.gate.quote(quote(self.scope,"122630",self.now),self.work)[0].lane)

    def test_rollback_late_sell_reservation_and_keep_claim(self):
        self.setup_lane(cap=at(14,1))
        c=self.claim("005930");args=self.args("005930","life5","SELL:TP1","tp",2)
        original=self.g.reserve_sell
        def slow(**kwargs):
            result=original(**kwargs);self.now=at(14,1);return result
        with patch.object(self.g,"reserve_sell",side_effect=slow):
            self.assertEqual("KR_SESSION_ADVISORY_FENCED",self.handoff.reserve_then_complete(c,**args).status)
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.handoff.outcomes))
        with self.engine.connect() as db:self.assertEqual("CLAIMED",db.execute(sa.select(self.inbox.events.c.state)).scalar_one())

    def test_close_sell_after_db_delay_no_fake_send_or_rearm(self):
        self.setup_lane(owner="close",cutoff=at(15,10));self.now=at(15,29,59)
        c=self.claim("005930");args=self.args("005930","life5","SELL:TP1","tp",2)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_then_complete(c,**args).status)
        f=IsolatedPreIOFence(self.g,kr_session_gate=self.gate);p=f.arm(**self.arm_args("005930",args));self.assertIsNotNone(p)
        t=FakeTransport()
        original=f._check
        def delay(*a):
            r=original(*a);self.now=at(15,30);return r
        with patch.object(f,"_check",side_effect=delay):
            self.assertEqual("FINAL_KR_SESSION_FENCED",f.dispatch_fake(p,t,verified_fresh_quote=True))
        self.assertEqual([],t.requests)
        self.assertIsNone(IsolatedPreIOFence(self.g,kr_session_gate=self.gate).arm(**self.arm_args("005930",args)))
        with self.engine.connect() as c:self.assertEqual("POSSIBLE_SEND",c.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())

class KRBuyFence(unittest.TestCase):
    setUp=buy_fixture.BuyPreIOFenceTest.setUp
    tearDown=buy_fixture.BuyPreIOFenceTest.tearDown
    reserve_buy=buy_fixture.BuyPreIOFenceTest.reserve_buy
    count=buy_fixture.BuyPreIOFenceTest.count
    arm=buy_fixture.BuyPreIOFenceTest.arm
    dispatch=buy_fixture.BuyPreIOFenceTest.dispatch
    def test_cross_cutoff_before_fake_send(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())
        self.now=at(11,59,59)
        gate=IsolatedKRSessionGate(window(self.scope,cutoff=at(12)),lambda:self.now)
        f=IsolatedBuyPreIOFence(self.buy,kr_session_gate=gate);p=self.arm(f);self.assertIsNotNone(p)
        self.now=at(12);t=FakeTransport()
        self.assertEqual("FINAL_KR_SESSION_FENCED",self.dispatch(f,p,t))
        self.assertEqual([],t.requests);self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy,kr_session_gate=gate)))
    def test_close_and_wrong_gate_type_denied(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())
        gate=IsolatedKRSessionGate(window(self.scope,"close"),lambda:at(15,15))
        self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy,kr_session_gate=gate)))
        with self.assertRaises(ValueError):IsolatedBuyPreIOFence(self.buy,us_session_gate=gate)

class KRBuyHandoff(unittest.TestCase):
    setUp=buy_handoff_fixture.BuyDecisionHandoffTest.setUp
    tearDown=buy_handoff_fixture.BuyDecisionHandoffTest.tearDown
    reserve=buy_handoff_fixture.BuyDecisionHandoffTest.reserve
    count=buy_handoff_fixture.BuyDecisionHandoffTest.count
    def test_expired_buy_claim_rolls_back_cash_and_native_claim(self):
        self.now=at(10)
        # Fixture window starts 09:30, not the true opening; do not accept
        # those opening 30 as proof for real KR market.
        gate=IsolatedKRSessionGate(window(self.kr.scope,cutoff=at(10,1)),lambda:self.now)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy,kr_session_gate=gate)
        self.assertEqual("KR_SESSION_ADVISORY_FENCED",self.reserve())
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.handoff.outcomes))
        self.inbox.finish(self.kr,retry=False)
        work=DecisionWorkset(self.kr.scope,frozenset(),frozenset(),frozenset({"A"}),frozenset({"A"}))
        b,w=bars(self.kr.scope,"A",at(9),60)
        self.assertEqual("QUEUED",self.inbox.offer(gate.bar(b,w,work)[0]))
        claim=self.inbox.claim_next(self.kr.scope,Lane.ENTRY,term=1)
        original=self.buy.reserve_initial_buy
        def slow(**kwargs):
            result=original(**kwargs);self.now=at(10,1);return result
        with patch.object(self.buy,"reserve_initial_buy",side_effect=slow):
            self.assertEqual("KR_SESSION_ADVISORY_FENCED",self.reserve(claim))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.handoff.outcomes))
