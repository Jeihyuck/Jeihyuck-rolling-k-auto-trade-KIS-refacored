"""Exact native TP1→TP2→TP3 using isolated original ACK/receipt evidence."""
from datetime import date,timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa

import test_kr_session_runtime as fixture
from test_kr_session_gate import at,window,quote
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence


class KRExactTPStages(unittest.TestCase):
    setUp=fixture.KRRuntimeProtection.setUp
    tearDown=fixture.KRRuntimeProtection.tearDown
    count=fixture.KRRuntimeProtection.count
    connect=fixture.KRRuntimeProtection.connect
    restart=fixture.KRRuntimeProtection.restart
    position=fixture.KRRuntimeProtection.position
    contract=fixture.KRRuntimeProtection.contract
    claim=fixture.KRRuntimeProtection.claim
    reserve=fixture.KRRuntimeProtection.reserve
    arm=fixture.KRRuntimeProtection.arm
    symbol="005930"
    def updated(self,qty):
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,qty,qty),),
            ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1","c1",qty),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return dict(holdings=hp,position=self.position(self.symbol)|{"qty":qty,"orderable_qty":qty})
    def ledger(self):
        with self.engine.connect() as c:
            return read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle="c1",native_lifecycle="native-life-c1",
                portfolio_epoch="portfolio",contract_sha=self.contract(self.symbol)["sha256"],
                outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
    def propose(self,n,qty,snap,mark=108,**changes):
        self.now+=timedelta(seconds=1)
        c=self.claim(self.symbol,mark,n)
        return self.reserve(c,"tp"+str(n),**(self.updated(qty)|dict(custody_snapshot_id=snap)|changes))
    def original_fill(self,out,n,snap,*,partial=False):
        token=self.arm(out,self.symbol,custody_snapshot_id=snap);self.assertIsNotNone(token)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
        odno=str(n).zfill(10)
        response=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
        args=dict(identity=out.identity,symbol=self.symbol,attempt_id=out.attempt_id,client_key="client-"+out.attempt_id)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=response))
        filled=1 if partial else out.qty
        raw=dict(pdno=self.symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty=str(out.qty),
            tot_ccld_qty=str(filled),tot_ccld_amt=str(108*filled),avg_prvs="108",odno=odno,
            ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
            market="J",rmn_qty=str(out.qty-filled),cncl_cfrm_qty="0",rjct_qty="0")
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-book",1,(raw,),raw_rows_digest((raw,)))
        digest=self.rt.receipts.receive_sell(**args,broker_order_no=odno,book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        self.assertEqual(["tp"+str(n)],t.requests)
    def refresh(self,old,new,qty):
        with self.engine.connect() as c:
            rev=c.execute(sa.select(self.g.custody.c.revision).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).scalar_one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.symbol,expected_revision=rev,
            previous_snapshot_id=old,new_snapshot_id=new,broker_holding=qty,broker_orderable=qty,verified_fresh_custody=True))

    def test_exact_three_stages_and_runner_remain_across_restart(self):
        self.now=at(12,57)
        self.assertEqual("TP1",self.ledger().next_stage)
        for n,qty,next_qty,expected in ((1,10,8,2),(2,8,6,2),(3,6,5,1)):
            snap="snap" if n==1 else "after-"+str(n-1)
            statements=[]
            def capture(db,cursor,statement,params,context,many):
                if statement.lstrip().upper().startswith("SELECT"):statements.append(statement)
            sa.event.listen(self.engine,"before_cursor_execute",capture)
            try:out=self.propose(n,qty,snap)
            finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
            self.assertEqual(2,sum("LEFT OUTER JOIN cc_v4_iso_reservation" in q for q in statements))
            self.assertEqual(0 if n==1 else 2,sum("WHERE settlement_applications.settlement_key IN" in q for q in statements))
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",expected,
                "SELL:KR_TAKE_PROFIT_TP"+str(n)+":KR_US_TP"+str(n)),(out.status,out.qty,out.identity.action))
            self.original_fill(out,n,snap)
            self.refresh(snap,"after-"+str(n),next_qty)
            self.restart()
            self.assertEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",self.ledger().status)
            self.assertEqual(n,len(self.ledger().states))
        self.assertIsNone(self.ledger().next_stage)
        out=self.propose(4,5,"after-3")
        self.assertEqual("KR_NATIVE_RUNNER_ROUTE_REQUIRED",out.status)
        with self.engine.connect() as c:
            row=c.execute(sa.select(sa.func.sum(applications.c.applied_qty),sa.func.sum(applications.c.applied_notional))).one()
            remaining=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).scalar_one()
        self.assertEqual((5,Decimal(540)),row);self.assertEqual(5,remaining)
        self.assertEqual(3,self.count(self.g.dispatch_journal))

    def test_native_v3_runner_partial_then_final_even_below_tp_threshold(self):
        from dataclasses import replace
        import os
        from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
        from trader.kr.us_v3_runner_active import evaluate_kr_v3_runner
        from trader.compact_core_v4.kr_pb1_native_proposal import KRRunnerDailyProof,kr_proof_digest
        self.now=at(12,57)
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            c=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id="c1",runner_version="US_V3",code=self.symbol)
        def ledger():
            with self.engine.connect() as db:
                return read_stage_ledger(db,self.g,scope=self.scope,symbol=self.symbol,cycle="c1",
                    native_lifecycle="native-life-c1",portfolio_epoch="portfolio",contract_sha=c["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
        def position(q):
            return self.updated(q)["position"]|{"entry_date":"2026-11-20"}
        rows=tuple({"date":(self.scope.trading_date-timedelta(days=n)).isoformat(),
            "high":130 if n<4 else 129,"low":125,"close":127}
            for n in range(40,0,-1) if (self.scope.trading_date-timedelta(days=n)).weekday()<5)
        daily=KRRunnerDailyProof(self.scope,self.symbol,"c1","kis",rows,kr_proof_digest(rows),True)
        for n,qty,next_qty in ((1,10,8),(2,8,6),(3,6,5)):
            snap="snap" if n==1 else "after-"+str(n-1)
            out=self.propose(n,qty,snap,contract=c,position=position(qty),runner_daily=daily)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            self.original_fill(out,n,snap);self.refresh(snap,"after-"+str(n),next_qty);self.restart()
        self.assertEqual(("PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL"),ledger().eligible_runner_stages)
        bad=self.propose(4,5,"after-3",mark=115,contract=c,position=position(5),
                         runner_daily=replace(daily,source="db"))
        self.assertEqual("KR_NATIVE_RUNNER_ROUTE_REQUIRED",bad.status)
        states=ledger().states
        native=evaluate_kr_v3_runner(contract=c,stage_states=states,position=position(5),verified_entry_price=100,
            executable_price=115,holding_qty=5,orderable_qty=5,completed_daily=list(rows),
            completed_daily_source="kis",today=self.scope.trading_date,unresolved_sell=False)
        out=self.propose(5,5,"after-3",mark=115,contract=c,position=position(5),runner_daily=daily)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",native["qty"],
            "SELL:KR_TAKE_PROFIT_PROFIT_DEFENSE_PARTIAL:KR_US_PROFIT_DEFENSE_PARTIAL"),(out.status,out.qty,out.identity.action))
        self.original_fill(out,5,"after-3");self.refresh("after-3","after-5",3);self.restart()
        l=ledger();self.assertEqual(("RUNNER_FINAL",),l.eligible_runner_stages)
        self.assertEqual(2,l.states["PROFIT_DEFENSE_PARTIAL"]["cumulative_filled_qty"])
        # 1% gain is below the first TP threshold: R4 still must execute
        # from independent original runner evidence, not wait for TP1.
        native=evaluate_kr_v3_runner(contract=c,stage_states=l.states,position=position(3),verified_entry_price=100,
            executable_price=101,holding_qty=3,orderable_qty=3,completed_daily=list(rows),
            completed_daily_source="kis",today=self.scope.trading_date,unresolved_sell=False)
        out=self.propose(6,3,"after-5",mark=101,contract=c,position=position(3),runner_daily=daily)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",native["qty"],
            "SELL:KR_TAKE_PROFIT_RUNNER_FINAL:KR_US_RUNNER_FINAL"),(out.status,out.qty,out.identity.action))
        self.original_fill(out,6,"after-5");self.refresh("after-5","after-6",0);self.restart()
        self.assertEqual((),ledger().eligible_runner_stages);self.assertEqual(5,len(ledger().states))
        self.assertEqual(5,self.count(self.g.dispatch_journal))

    def test_native_v3_final_can_skip_partial_but_not_unsettled_stage(self):
        from dataclasses import replace
        import os
        from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
        from trader.compact_core_v4.kr_pb1_native_proposal import KRRunnerDailyProof,kr_proof_digest
        self.now=at(12,57)
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            c=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id="c1",runner_version="US_V3",code=self.symbol)
        def position(q):return self.updated(q)["position"]|{"entry_date":"2026-11-20"}
        rows=tuple({"date":(self.scope.trading_date-timedelta(days=n)).isoformat(),
            "high":130 if n<4 else 129,"low":125,"close":127}
            for n in range(40,0,-1) if (self.scope.trading_date-timedelta(days=n)).weekday()<5)
        daily=KRRunnerDailyProof(self.scope,self.symbol,"c1","kis",rows,kr_proof_digest(rows),True)
        for n,qty,next_qty in ((1,10,8),(2,8,6),(3,6,5)):
            snap="snap" if n==1 else "after-"+str(n-1)
            out=self.propose(n,qty,snap,contract=c,position=position(qty),runner_daily=daily)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            self.original_fill(out,n,snap);self.refresh(snap,"after-"+str(n),next_qty);self.restart()
        bad=self.propose(4,5,"after-3",mark=108,contract=c,position=position(5),
            runner_daily=replace(daily,digest="bad"))
        self.assertEqual("KR_NATIVE_RUNNER_ROUTE_REQUIRED",bad.status)
        out=self.propose(5,5,"after-3",mark=108,contract=c,position=position(5),runner_daily=daily)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",5,
                          "SELL:KR_TAKE_PROFIT_RUNNER_FINAL:KR_US_RUNNER_FINAL"),(out.status,out.qty,out.identity.action))
        self.original_fill(out,5,"after-3");self.refresh("after-3","after-5",0);self.restart()
        with self.engine.connect() as db:
            l=read_stage_ledger(db,self.g,scope=self.scope,symbol=self.symbol,cycle="c1",
                native_lifecycle="native-life-c1",portfolio_epoch="portfolio",contract_sha=c["sha256"],
                outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
        self.assertEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",l.status)
        self.assertEqual((),l.eligible_runner_stages)
        self.assertNotIn("PROFIT_DEFENSE_PARTIAL",l.states)
        self.assertEqual(4,self.count(self.g.dispatch_journal))

    def test_partial_tp_and_caller_filled_flag_cannot_advance(self):
        self.now=at(12,57);out=self.propose(1,10,"snap")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.original_fill(out,1,"snap",partial=True)
        self.refresh("snap","partial",9)
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",self.ledger().status)
        blocked=self.propose(2,9,"partial",stage_states={"TP1":{"status":"FILLED","broker_fill_proven":True}})
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",blocked.status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_corrupt_ledger_blocks_tp2_but_hard_stop_independent(self):
        self.now=at(12,57);out=self.propose(1,10,"snap");self.original_fill(out,1,"snap");self.refresh("snap","after-1",8)
        with self.engine.begin() as c:c.execute(applications.update().values(applied_notional=999))
        self.assertEqual("KR_NATIVE_STAGE_ECONOMICS_UNPROVEN",self.ledger().status)
        self.assertEqual("KR_NATIVE_STAGE_ECONOMICS_UNPROVEN",self.propose(2,8,"after-1").status)
        statements=[]
        def capture(db,cursor,statement,params,context,many):statements.append(statement)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:stop=self.propose(3,8,"after-1",mark=94,verified_stage_state=False,contract=None)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertFalse(any("LEFT OUTER JOIN cc_v4_iso_reservation" in q or "settlement_applications" in q for q in statements))
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",8,"SELL:HARD_STOP:FULL_EXIT"),(stop.status,stop.qty,stop.identity.action))

    def test_prior_stage_changed_after_read_fences_native_claim(self):
        self.now=at(12,57);out=self.propose(1,10,"snap");self.original_fill(out,1,"snap");self.refresh("snap","after-1",8)
        orig=self.g.reserve_sell
        def changed(**kw):
            kw["_conn"].execute(applications.update().values(applied_qty=1))
            return orig(**kw)
        with patch.object(self.g,"reserve_sell",side_effect=changed):
            out=self.propose(2,8,"after-1")
        self.assertEqual("KR_NATIVE_STAGE_CHANGED",out.status)
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_prior_stage_from_previous_trading_date_is_exact_cycle_proof(self):
        self.now=at(12,57);out=self.propose(1,10,"snap");self.original_fill(out,1,"snap");self.refresh("snap","after-1",8)
        self.scope=Scope("KR",self.scope.account,date(2026,12,28),self.scope.epoch)
        self.work=DecisionWorkset(self.scope,self.work.pb1_holdings,self.work.infinite_holdings,self.work.observation_candidates,self.work.entry_candidates)
        self.now=at(10,day=self.scope.trading_date)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.assertEqual("TP2",self.ledger().next_stage)
        out=self.propose(2,8,"after-1")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
        self.assertEqual(self.scope.trading_date,out.identity.trade_date)

    def test_prior_stage_proof_chain_mismatch_even_rehashed_blocks_tp2(self):
        from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
        self.now=at(12,57);out=self.propose(1,10,"snap")
        self.original_fill(out,1,"snap");self.refresh("snap","after-1",8)
        o=self.rt._sell.outcomes
        with self.engine.begin() as c:
            proof=c.execute(sa.select(o.c.native_kr_proof).where(o.c.attempt_id=="tp1")).scalar_one()
            proof=proof|{"stage_ledger_digest":"0"*64}
            c.execute(o.update().where(o.c.attempt_id=="tp1").values(native_kr_proof=proof,native_kr_proof_digest=kr_proof_digest(proof)))
        self.assertEqual("KR_NATIVE_STAGE_CHAIN_UNPROVEN",self.ledger().status)
        self.assertEqual("KR_NATIVE_STAGE_CHAIN_UNPROVEN",self.propose(2,8,"after-1").status)
        self.assertEqual(1,self.count(self.g.reservations))
