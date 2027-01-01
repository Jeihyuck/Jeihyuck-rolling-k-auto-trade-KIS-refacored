"""Actual isolated naturally selected multi-date TQQQ native BUY history.
Predeclared synthetic tape, not historic KIS. No policy/cap changes or fabricated
terminal rows; the actual native evaluator, reservation, single fake, ACK,
partial/full receipt, cash/custody proof and next physical owner are mandatory.
"""
import os,time
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal,ROUND_HALF_UP
import sqlalchemy as sa
import test_tqqq705_v4_candidate as f
from trader.compact_core_v4.tqqq_native_buy import propose_tqqq_native_buy
from trader.compact_core_v4 import tqqq_hold_completion as hold

TAPE=((f.date(2026,12,23),"53","52.95"),(f.date(2026,12,24),"52.30","52.25"),
      (f.date(2026,12,28),"51.65","51.60"),(f.date(2026,12,29),"51.00","50.95"))
FINAL={1:(f.date(2026,12,24),"54"),2:(f.date(2026,12,28),"53"),4:(f.date(2026,12,30),"52")}
def ms(s):return (time.perf_counter_ns()-s)/1e6

class NativeMulti(f.SettledNativeRiskOff):
    def start_new_day(self,day,price,term,prior_state,available,qty,avg,cash_snapshot,custody_snapshot):
        self.assertTrue(self.s.stop())
        self.us=f.Scope("US",self.us.account,day,self.us.epoch);self.now=f.us.at(10,15,1,day=day)
        self.work=f.DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (f.Lane.ENTRY,f.Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        p=f.PositionSnapshot(qty,qty,float(avg),float(Decimal(price)),"NASDAQ")
        self.w=f.TQQQBuyWitness(self.us,self.w.config,prior_state,p,deepcopy(self.overlay),False,False,
            Decimal(0),Decimal(0),available,cash_snapshot,custody_snapshot,self.now,"",True)
        self.w=replace(self.w,native_source_digest=f.witness_digest(self.w))
        self.h=f.verify_holdings(scope=self.us,broker_rows=(f.BrokerHolding(self.us,"TQQQ",qty,qty),),
            ledger_rows=(f.OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",qty),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[f.NativeSubscription("TQQQ","NASDAQ")],term=term)
    def durable_state(self):
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        raw=deepcopy(r["state"]);raw["status"]=f.Status(raw["status"])
        for k in ("cycle_start_date","cycle_complete_date","last_buy_date","last_exit_date"):
            if raw[k] is not None:raw[k]=f.date.fromisoformat(raw[k])
        for k in ("core_filled_notional","reserve_filled_notional"):raw[k]=float(raw[k])
        return f.InfiniteState(**raw),r
    def current_cash_custody(self):
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.symbol=="TQQQ")).mappings().one()
        return cash,custody
    def all_economic(self):
        tables=(self.g.actions,self.g.attempts,self.buy.reserved,self.g.reservations,self.g.ack_bindings,self.g.dispatch_journal,self.g.receipts,
            self.buy.cash_refreshes,self.buy.tqqq_cycle_state,self.buy.cash,self.g.custody,f.applications,f.evidence,
            self.runtime._buy.outcomes,self.runtime._sell.outcomes,self.g.local_no_send,self.g.cancel_proofs)
        with self.engine.connect() as db:return [list(map(dict,db.execute(sa.select(t).order_by(*list(t.primary_key.columns))).mappings())) for t in tables]
    def exercise(self,n):
        self.init(available="1500");self.overlay=deepcopy(self.w.overlay)
        available=Decimal(1500);total_cost=Decimal(29)*Decimal(54);held=29;avg=Decimal(54)
        prior_state=None;cash_sid="cash";custody_sid="snap";fake_total=0;actual=[]
        for i,(day,price,filltext) in enumerate(TAPE[:n],1):
            if i>1:self.start_new_day(day,price,i,prior_state,available,held,avg,cash_sid,custody_sid)
            self.assertEqual(day,self.us.trading_date)
            c=self.quote(price)
            proposal=propose_tqqq_native_buy(c.item,scope=self.us,now=self.now,holdings=self.h,witness=self.w,fee_buffer=Decimal(".10"),
                max_quote_age=f.timedelta(seconds=5),max_cash_age=f.timedelta(seconds=20),native_price_field="last",verified_quote_owner=True)
            print("TQQQ705_MULTI_NATIVE_DECISION "+f.canonical(dict(groups=n,index=i,day=str(day),price=price,prior_holding=held,
                available=str(available),native_action=proposal.native_action,native_reason=proposal.native_reason,qty=proposal.native_qty,status=proposal.status)),flush=True)
            self.assertEqual(("TQQQ_NATIVE_BUY_PROPOSED_NOT_AUTHORIZED","BUY","FAST_DIP_ADD_BUY"),
                (proposal.status,proposal.native_action,proposal.native_reason))
            qty=proposal.native_qty;self.assertIsNotNone(proposal.proof);self.assertGreater(qty,1)
            attempt=f"native-buy-{i}";out=self.reserve(c,attempt=attempt)
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            arm=self.arm_inputs(attempt)|dict(cash_snapshot_id=cash_sid,custody_snapshot_id=custody_sid)
            ident=arm["identity"];self.assertEqual(day,ident.trade_date)
            permit=self.runtime.arm_buy(**arm);self.assertIsNotNone(permit)
            fake=f.FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
            self.assertEqual([attempt],fake.requests);fake_total+=1
            client=f"TQQQ_INF_V3:tqqq-life:{day.isoformat()}:BUY";broker=f"{123+i-1:06d}"
            self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",f.us.ack(self.runtime,ident,"TQQQ",attempt,client,broker,"BUY"))
            digests=[]
            for cumulative in (qty//2,qty,qty):
                obs=f.us.receipt(ident,client,broker,"BUY",qty,cumulative,filltext)
                d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id=attempt,observation=obs,authoritative_fill=True)
                self.assertEqual("APPLIED",self.runtime.receipts.drain(d));digests.append(d)
            self.assertNotEqual(digests[0],digests[1]);self.assertEqual(digests[1],digests[2])
            gross=Decimal(qty)*Decimal(filltext);total_cost+=gross;held+=qty
            avg=(total_cost/held).quantize(Decimal(".01"),rounding=ROUND_HALF_UP)
            cash,custody=self.current_cash_custody()
            self.assertEqual(held,custody["holding"]);self.assertEqual(custody_sid,custody["snapshot_id"])
            next_snap=f"snap{1+i}";next_cash=f"cash{1+i}"
            balance=f.TQQQBalanceWitness(self.us,"tqqq-life",custody_sid,next_snap,custody["revision"],held,held,avg,"",True)
            balance=replace(balance,source_digest=f.balance_digest(balance))
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=balance,writer_term=1))
            available-=gross+Decimal(".05")
            cashproof=f.TerminalBuyCashProof(cash_sid,next_cash,cash["revision"],1,broker,"NASD","USD",gross,Decimal(".05"),available,
                "fixture-native-cash",True,True)
            self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id=attempt,client_key=client,proof=cashproof))
            prior_state,row=self.durable_state();self.assertEqual((day,held,qty),(prior_state.last_buy_date,row["holding"],row["filled_qty"]))
            self.assertEqual(filltext,str(Decimal(str(prior_state.metadata["last_buy_fill_price"])).quantize(Decimal(".01"))))
            self.assertEqual(("tqqq-life",next_snap,avg),(prior_state.cycle_id,prior_state.metadata["broker_balance_snapshot_id"],Decimal(prior_state.metadata["broker_average_price_exact"])))
            cash_sid,custody_sid=next_cash,next_snap
            with self.engine.connect() as db:
                app=db.execute(sa.select(f.applications.c.applied_qty,f.applications.c.applied_notional,f.applications.c.priced_qty).where(
                    f.applications.c.account_scope==self.account,f.applications.c.trading_epoch_id==self.us.epoch,f.applications.c.strategy_owner=="TQQQ_INFINITE",f.applications.c.position_cycle_id=="tqqq-life",f.applications.c.client_order_key==client,f.applications.c.broker_trade_date==day)).one()
                self.assertEqual((qty,gross,qty),tuple(app))
            actual.append(dict(day=str(day),qty=qty,gross=str(gross),cash=str(available),holding=held,avg=str(avg),fake=1))
        day,price=FINAL[n];self.start_new_day(day,price,n+1,prior_state,available,held,avg,cash_sid,custody_sid)
        c=self.quote(price);w=self.w;regime,mult,reserve,entry,_=f.effective_regime(deepcopy(w.overlay))
        native=dict(config=w.config,state=w.state,position=w.position,authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.,
            overlay=w.overlay,trading_sessions=None,entry_allowed=entry,buy_multiplier=mult,regime_reserve_permission=reserve,effective_regime_name=regime,native_price_field="last")
        d=f.evaluate_tqqq_protection(c.item,scope=self.us,**native)
        self.assertEqual((f.Action.BLOCK,"defense_risk_off_wait",0),(d.native_action,d.native_reason,d.native_qty))
        p=propose_tqqq_native_buy(c.item,scope=self.us,now=self.now,holdings=self.h,witness=w,fee_buffer=Decimal(0),max_quote_age=f.timedelta(seconds=5),
            max_cash_age=f.timedelta(seconds=20),native_price_field="last",verified_quote_owner=True)
        self.assertEqual(("TQQQ_NATIVE_BLOCK","BLOCK","defense_risk_off_wait",0,None),(p.status,p.native_action,p.native_reason,p.native_qty,p.proof))
        before=self.all_economic();actual_before=dict(self.event(c));calls=[];writer={}
        def attempt_final():
            return self.runtime.reserve_tqqq_native_tp(c,native=native,holdings=self.h,verified_quote_owner=True,max_quote_age=f.timedelta(seconds=5),
                attempt_id="final-risk-off",writer_term=1,custody_snapshot_id=custody_sid,verified_fresh_custody=True,buy_witness=w,max_cash_age=f.timedelta(seconds=20)).status
        if os.getenv("TQQQ705_MULTI_FAULTS")=="1":
            self.assertEqual(4,n);g=self.g;bo=self.runtime._buy.outcomes;so=self.runtime._sell.outcomes;e=self.runtime._inbox.events
            with self.engine.connect() as db:
                first=dict(db.execute(sa.select(bo).where(bo.c.attempt_id=="native-buy-1")).mappings().one())
                event=dict(db.execute(sa.select(e).where(e.c.identity==first["identity"])).mappings().one())
                ar=dict(db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id=="native-buy-1")).mappings().one())
            denied_count=0
            def denied():
                nonlocal denied_count
                self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",attempt_final())
                self.assertEqual(actual_before,dict(self.event(c)));denied_count+=1
            def inserted(table,row,key):
                with self.engine.begin() as db:db.execute(table.insert().values(**row))
                denied()
                with self.engine.begin() as db:self.assertEqual(1,db.execute(table.delete().where(key)).rowcount)
                self.assertEqual(before,self.all_economic())
            # Every opposite-side anchor independently. Same old immutable
            # event, actual action, or actual attempt with foreign companions.
            base=dict(identity="a"*64,digest="b"*64,action_key="c"*64,attempt_id="orphan-link",client_key="orphan",qty=1)
            for fields in (dict(identity=first["identity"]),dict(action_key=first["action_key"]),dict(attempt_id=first["attempt_id"])):
                row=base|fields;inserted(so,row,so.c.identity==row["identity"])
            row=first|{"identity":"e"*64,"attempt_id":"orphan-buy","client_key":"orphan-buy"}
            inserted(bo,row,bo.c.identity==row["identity"])
            # Missing original outcome; actual original restored byte-for-byte.
            with self.engine.begin() as db:self.assertEqual(1,db.execute(bo.delete().where(bo.c.identity==first["identity"])).rowcount)
            denied()
            with self.engine.begin() as db:db.execute(bo.insert().values(**first))
            self.assertEqual(before,self.all_economic())
            # The current native decision still cannot use a mutated historical
            # terminal event, even when its linked original outcome remains.
            with self.engine.begin() as db:db.execute(e.update().where(e.c.identity==first["identity"]).values(state="NO_ORDER"))
            denied()
            with self.engine.begin() as db:db.execute(e.update().where(e.c.identity==first["identity"]).values(state=event["state"]))
            self.assertEqual(before,self.all_economic())
            row=ar|{"attempt_id":"orphan-ordinal","attempt_no":2,"client_order_key":"orphan-ordinal"}
            inserted(g.attempts,row,g.attempts.c.attempt_id=="orphan-ordinal")
            # Negative markers anchored exact attempt even if their physical
            # scope is contradictory; no new order or repair.
            inserted(g.local_no_send,dict(attempt_id=first["attempt_id"],market="KR",account="foreign",symbol="foreign",epoch="foreign",lifecycle="foreign",
                action_key=first["action_key"],client_key=first["client_key"],trade_date=TAPE[0][0],writer_term=1,requested=4,reason="CONTRADICTION",
                broker_submit=False,order_http_attempted=False),g.local_no_send.c.attempt_id==first["attempt_id"])
            inserted(g.cancel_proofs,dict(attempt_id=first["attempt_id"],market="KR",account="foreign",trade_date=TAPE[0][0],exchange="KRX",
                cancel_order_no="987654",proof_digest="d"*64,filled=0,cancelled=4),g.cancel_proofs.c.attempt_id==first["attempt_id"])
            # Foreign unrelated outcome is outside every exact anchor, retained
            # untouched through the final valid disposition (no blanket scan).
            with self.engine.begin() as db:db.execute(so.insert().values(**base))
            before=self.all_economic()
            print("TQQQ705_MULTI_BATCH_FAULTS "+f.canonical(dict(denied=denied_count,groups=n,foreign_unchanged=True)),flush=True)
            self.assertEqual(9,denied_count)
        def query(conn,cursor,stmt,params,context,executemany):
            calls.append(stmt)
            if "cc_v4_iso_writer" in stmt.lower() and "FOR UPDATE" in stmt.upper():
                self.assertNotIn("before",writer);writer.update(before=time.perf_counter_ns(),conn=id(conn))
        def after(conn,cursor,stmt,params,context,executemany):
            if "cc_v4_iso_writer" in stmt.lower() and "FOR UPDATE" in stmt.upper():
                self.assertEqual(id(conn),writer["conn"]);writer["acquired"]=time.perf_counter_ns()
        def commit(conn):
            if id(conn)==writer.get("conn"):writer["commit"]=time.perf_counter_ns()
        sa.event.listen(self.engine,"before_cursor_execute",query);sa.event.listen(self.engine,"after_cursor_execute",after);sa.event.listen(self.engine,"commit",commit)
        started=time.perf_counter_ns()
        try:
            status=attempt_final()
        finally:
            elapsed=ms(started)
            sa.event.remove(self.engine,"before_cursor_execute",query);sa.event.remove(self.engine,"after_cursor_execute",after);sa.event.remove(self.engine,"commit",commit)
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",status)
        final=self.event(c);self.assertEqual(("CLAIMED",c.token,c.term),(actual_before["state"],actual_before["token"],actual_before["term"]))
        self.assertEqual(("NO_ORDER","US_TQQQ_NATIVE_RISK_OFF_BLOCK_BOTH",None,None,None),(final["state"],final["no_order_reason"],final["token"],final["term"],final["coverage_proof"]))
        self.assertEqual(before,self.all_economic());self.assertEqual((n,2*n,2*n,n),(self.count(self.buy.reserved),self.count(self.g.receipts),self.count(f.evidence),self.count(f.applications)))
        self.assertEqual(n,fake_total)
        pg=self.engine.dialect.name=="postgresql"
        if pg:self.assertGreaterEqual(writer["commit"],writer["acquired"])
        print("TQQQ705_MULTI_HISTORY "+f.canonical(dict(groups=n,arm=os.getenv("TQQQ_BATCH_ARM","baseline"),pair=int(os.getenv("TQQQ_PAIR","0")),actual=actual,final_day=str(day),final_price=price,final_holding=held,
            final_cash=str(available),status=status,elapsed_ms=elapsed,sql=len(calls),writer_held_to_commit_event_ms=(writer["commit"]-writer["acquired"])/1e6 if pg else None,backend=self.engine.dialect.name,
            actual_receipts=2*n,duplicate=0,new_orders=0,full_economics_unchanged=True)),flush=True)

if __name__=="__main__":
    n=int(os.environ["TQQQ705_HISTORY_GROUPS"]);assert n in (1,2,4)
    test=NativeMulti();test.setUp()
    try:test.exercise(n)
    finally:
        try:test.tearDown()
        finally:test.doCleanups()
