"""Actual isolated KR policy -> reservation -> fake send at fixed roster sizes.

Compare SQL cost at 3/10/20/30 holdings and five simultaneous hard-stop
price events while entry and another symbol's decision are stalled.
Wall times are fixture measurements; no live KIS or production DB.
"""
from datetime import timedelta
from time import perf_counter_ns
from unittest.mock import patch
import os
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.decision_events import Lane,DecisionWorkset
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import metadata as settlement_metadata
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from test_kr_session_gate import at,window,quote,bars
import test_buy_cash_gate as fixture


class KRFullProtectionScaling(unittest.TestCase):
    def setup_case(self,n):
        fixture.BuyCashGateTest.setUp(self)
        self.now=at(11,10)
        self.symbols=tuple(str(100000+i) for i in range(n))
        self.work=DecisionWorkset(self.scope,frozenset(self.symbols),frozenset(),
                                  frozenset({"000660"}),frozenset({"000660"}))
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
            protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope),
            workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=2,term=1)
        self.rt._inbox.initialize(self.scope,Lane.ENTRY,capacity=2,term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=2,term=1)
        with self.engine.begin() as db:
            for s in self.symbols:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    owner="PB1",lifecycle="cycle-"+s,symbol=s))
        self.hp=verify_holdings(scope=self.scope,broker_rows=tuple(BrokerHolding(self.scope,s,10,10) for s in self.symbols),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"PB1","cycle-"+s,10) for s in self.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def cleanup_case(self):
        self.rt.metadata.drop_all(self.engine);settlement_metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def native(self,symbol,mark,seq):
        cycle="cycle-"+symbol
        p=dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family="SWING_STAGED_EXIT",code=symbol,position_cycle_id=cycle,
            position_lifecycle_id="native-life-"+cycle,portfolio_epoch_id="portfolio",
            trading_epoch_id=self.scope.epoch,avg_buy_price=100.0,stop_price_at_entry=92.0,
            qty=10,orderable_qty=10,position_meta={},
            entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":8.0,"initial_stop":92.0}})
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id=cycle,runner_version="US_V2",code=symbol)
        return dict(holdings=self.hp,position=p,contract=contract,stage_states={},
            native_tick_id=f"native-tick-{seq}",native_mark=float(mark),native_price_field="bid",
            max_quote_age=timedelta(seconds=30),verified_quote_owner=True,verified_native_policy=True,
            verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET",
            attempt_id=f"attempt-{symbol}-{seq}",client_order_key=f"client-{symbol}-{seq}",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
    def test_kr_full_native_protection_constant_per_event_work_with_roster_growth(self):
        results=[]
        for n in (3,10,20,30):
            with self.subTest(holdings=n):
                self.setup_case(n)
                try:results.append(self.exercise(n))
                finally:self.cleanup_case()
        self.assertEqual(4,len(results));self.assertEqual([results[0]]*4,results)
    def exercise(self,n):
        b,w=bars(self.scope,"000660",at(9),130)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,self.symbols[0],self.now,100)))
        stuck=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(self.symbols[0],stuck.item.event.symbol)
        statements=[]
        def count(conn,cursor,stmt,params,context,executemany):statements.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",count)
        start=perf_counter_ns()
        try:
            for sym in self.symbols[1:]:
                self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,sym,self.now,100)))
            for sym in self.symbols[1:]:
                c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertEqual(sym,c.item.event.symbol)
                out=self.rt.reserve_pb1_protection(c,**self.native(sym,100,1))
                self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
            hold_sql=len(statements);hold_ms=(perf_counter_ns()-start)/1e6
            self.now+=timedelta(seconds=1);targets=self.symbols[1:6]
            start=perf_counter_ns();statements.clear()
            for sym in targets:
                self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,sym,self.now,94,2)))
            fake=FakeTransport("lost_ack")
            for sym in targets:
                c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertEqual(sym,c.item.event.symbol)
                out=self.rt.reserve_pb1_protection(c,**self.native(sym,94,2))
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),
                    (out.status,out.qty,out.identity.action))
                permit=self.rt.arm_sell(identity=out.identity,symbol=sym,attempt_id=out.attempt_id,writer_term=1,
                    custody_snapshot_id="snap",verified_fresh_quote=True)
                self.assertIsNotNone(permit)
                self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            stop_sql=len(statements);stop_ms=(perf_counter_ns()-start)/1e6
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual([f"attempt-{s}-2" for s in targets],fake.requests)
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        with self.engine.connect() as db:
            self.assertEqual([10]*len(targets),db.execute(sa.select(self.g.reservations.c.requested)).scalars().all())
            self.assertEqual("CLAIMED",db.execute(sa.select(self.rt._inbox.events.c.state).where(
                self.rt._inbox.events.c.identity==stuck.identity)).scalar_one())
        print(f"V4_KR_FULL_PROTECTION_FIXTURE holdings={n} hold_events={n-1} hold_sql={hold_sql} hold_ms={hold_ms:.3f} stop_signals={len(targets)} stop_sql={stop_sql} stop_ms={stop_ms:.3f} duplicate_sends=0")
        self.assertEqual(0,hold_sql%(n-1));self.assertEqual(0,stop_sql%len(targets))
        return hold_sql//(n-1),stop_sql//len(targets)
