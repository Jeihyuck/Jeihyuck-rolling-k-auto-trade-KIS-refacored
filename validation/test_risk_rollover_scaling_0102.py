"""Current lower exact risk rollover scaling: no native WS/operating owner claim.
Original existing reserve/arm/fake/ACK/normalized native cumulative receipt and
terminal cash/custody source contracts; synthetic complete holding proof.
This diagnostic doesn't create a prepared live rollover consumer.
"""
import os,json,unittest
from datetime import datetime,timedelta
from decimal import Decimal
from threading import Event,Thread
from time import perf_counter_ns,thread_time_ns,monotonic,sleep
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.buy_cash_gate import IsolatedSlotAdmission,risk_holdings_digest
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.us_projected_exposure import ProjectedExposure
from trader.compact_core_v4.entry_risk_refresh import EntryRiskRefreshProof,IsolatedEntryRiskRefresh
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.buy_ack_inbox import IsolatedBuyAckInbox
from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
from trader.compact_core_v4.buy_cash_refresh import IsolatedBuyCashRefresh,TerminalBuyCashProof
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import applications,evidence,metadata
from test_entry_risk_refresh import RiskRefreshTests

class RiskRolloverScaling(RiskRefreshTests):
    def test_actual_terminal_groups(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);k=int(os.environ["CC_V4_RISK_ROLL_ORDERS"])
        mode=os.environ["CC_V4_RISK_ROLL_MODE"];slot=int(os.environ.get("CC_V4_RISK_ROLL_SLOT","0"))
        assert n in (5,10,15) and k in (1,2,8) and mode in ("plain","profile","overlap","corrupt")
        g,b=self.g,self.buy;us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        key=dict(market="US",account=self.account);stock=tuple(f"H{i:02}" for i in range(n))
        candidates=tuple("ABCDEFGH");orders=candidates[:k]
        metadata.create_all(self.engine)
        with self.engine.begin() as db:
            db.execute(b.cash.update().where(g._where(b.cash,key)).values(spendable_micros=1_000_000_000))
            for sym in stock+tuple(x for x in candidates if x not in "AB"):
                db.execute(g.custody.insert().values(**key,symbol=sym,snapshot_id="snap",
                    holding=10 if sym in stock else 0,orderable=10 if sym in stock else 0,uncertain=False))
                db.execute(g.binding.insert().values(**key,epoch=us.epoch,owner="US_STANDARD",lifecycle="new"+sym,symbol=sym))
        def holdings(filled=()):
            rows=tuple((sym,10) for sym in stock)+tuple((sym,3) for sym in filled)
            p=verify_holdings(scope=us,broker_rows=tuple(BrokerHolding(us,sym,q,q) for sym,q in rows),
                ledger_rows=tuple(OwnershipWitness(us,sym,"US_STANDARD","new"+sym,q) for sym,q in rows),
                broker_snapshot_complete=True,ledger_scope_verified=True)
            assert p.account_proven and not p.blocked and len(p.proven)==len(rows);return p
        def custody():
            with self.engine.connect() as db:
                return tuple(sorted(tuple(r) for r in db.execute(sa.select(g.custody.c.symbol,g.custody.c.snapshot_id,
                    g.custody.c.revision,g.custody.c.holding,g.custody.c.orderable).where(g._where(g.custody,key))).all()))
        def cash():
            with self.engine.connect() as db:return dict(db.execute(sa.select(b.cash).where(g._where(b.cash,key))).mappings().one())
        def admission(letter,filled,at):
            hp=holdings(filled)
            # Synthetic explicit cap/initial projection, only for this fixture;
            # not a proposal to change deployed risk limits.
            exp=ProjectedExposure("HEALTHCARE",(("HEALTHCARE",n*100_000_000+len(filled)*57_000_000),),
                (),10_000_000_000,None,"fixture-"+letter)
            return IsolatedSlotAdmission(us,letter*64,8,exp,at,risk_holdings_digest(hp)),hp
        a,h=admission("a",(),"2026-12-24T15:00:00.000000+00:00")
        pos={sym:SemanticActionIdentity("practice",self.account,"US",us.epoch,"US_STANDARD","new"+sym,"ENTRY",us.trading_date)
            for sym in orders}
        ids={sym:"buy-"+sym for sym in orders};keys={sym:"key-"+ids[sym] for sym in orders}
        brokers={sym:f"{1000+i:06}" for i,sym in enumerate(orders)}
        for sym in orders:
            assert self.reserve_buy(ids[sym],sym,"US",_slot_admission=a)=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        proof=BuyRiskPreIOProof(a,0,h,custody(),3,20_000_000,True,"original-lower-risk",timedelta(seconds=15))
        fence=IsolatedBuyPreIOFence(b);now=datetime.fromisoformat(a.snapshot_at);permits={}
        for sym in orders:
            p=self.arm(fence,"US",identity=pos[sym],symbol=sym,attempt_id=ids[sym],risk_proof=proof,risk_now=now)
            assert p is not None;permits[sym]=p
        fake=FakeTransport("lost_ack")
        for sym,p in permits.items():
            assert self.dispatch(fence,p,fake,risk_proof=proof,risk_now=now+timedelta(seconds=1))=="FAKE_ACK_LOST"
            assert self.dispatch(fence,p,fake,risk_proof=proof,risk_now=now+timedelta(seconds=1))=="PERMIT_INVALID_OR_SPENT"
        assert fake.requests==list(ids.values())
        inbox=IsolatedBuySettlementInbox(b);cash_refresh=IsolatedBuyCashRefresh(b)
        for i,sym in enumerate(orders,1):
            ident,aid,ck,broker=pos[sym],ids[sym],keys[sym],brokers[sym]
            assert IsolatedBuyAckInbox(b).bind_ack(identity=ident,symbol=sym,attempt_id=aid,client_key=ck,broker_order_no=broker,
                exchange="NASD",proof_digest="native-ack-"+aid,authoritative_ack=True)=="BUY_ACK_BOUND_NO_DISPATCH"
            for q in (1,3):
                obs=SettlementObservation("practice","US",self.account,us.epoch,"US_STANDARD",ident.lifecycle_id,ck,
                    us.trading_date,"NASD",broker,"BUY",3,q,"KIS_ORDER_CUMULATIVE_ACTUAL",f"native-{aid}-{q}","USD",Decimal(19))
                d=inbox.receive(identity=ident,symbol=sym,attempt_id=aid,observation=obs,authoritative_fill=True)
                assert inbox.drain(d)==inbox.drain(d)=="APPLIED"
            c=cash()
            cp=TerminalBuyCashProof(c["snapshot_id"],"cash-"+str(i),c["revision"],1,broker,"NASD","USD",Decimal(57),Decimal(1),
                Decimal(1000-58*i),"complete-source-"+str(i),True,True)
            assert cash_refresh.refresh(identity=ident,symbol=sym,attempt_id=aid,proof=cp)=="CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY"
            row=next(x for x in custody() if x[0]==sym)
            assert row[3:]==(3,0)
            assert IsolatedCustodyRefresh(g).refresh(scope=us,symbol=sym,writer_term=1,expected_revision=row[2],
                previous_snapshot_id=row[1],new_snapshot_id="custody-"+sym,broker_holding=3,broker_orderable=3,
                verified_fresh_custody=True)=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        assert cash()["spendable_micros"]==(1000-58*k)*1_000_000 and not cash()["uncertain"]
        b2,h2=admission("b",orders,"2026-12-24T15:01:00.000000+00:00")
        c=cash();p=EntryRiskRefreshProof(a.digest,b2,1,c["snapshot_id"],c["revision"],h2,
            tuple(x[:3] for x in custody()),tuple(sorted(ids.values())),True,"original-lower-after-terminal")
        def durable():
            with self.engine.connect() as db:
                return {t.name:sorted((dict(r) for r in db.execute(sa.select(t)).mappings().all()),key=repr) for t in
                    (b.reserved,b.slot_claims,b.cash,b.cash_refreshes,g.custody,g.binding,g.actions,g.attempts,g.ack_bindings,g.receipts,g.dispatch_journal,applications,evidence)}
        before=durable()
        assert len(before[b.slot_claims.name])==k and len(before[b.cash_refreshes.name])==k
        assert all((r["filled_qty"],r["filled_cost_micros"],r["terminal"])==(3,57_000_000,True) for r in before[b.reserved.name])
        assert len(before[applications.name])==k and all((r["applied_qty"],r["applied_notional"],r["priced_qty"])==(3,Decimal(57),3) for r in before[applications.name])
        assert len(before[evidence.name])==2*k and all(r["state"]=="APPLIED" for r in before[g.receipts.name])
        rol=IsolatedEntryRiskRefresh(b)
        if mode=="corrupt":
            with self.engine.begin() as db:db.execute(g.attempts.update().where(g.attempts.c.attempt_id==ids[orders[-1]]).values(authoritative=False))
            broken=durable()
            assert rol.refresh(p)=="RISK_REFRESH_TERMINAL_UNPROVEN" and durable()==broken and self.count(b.risk_refreshes)==0
            with self.engine.begin() as db:db.execute(g.attempts.update().where(g.attempts.c.attempt_id==ids[orders[-1]]).values(authoritative=True))
            assert durable()==before
        # Instrument only separate profile/overlap cases. SQL callback elapsed is not bare SQL server CPU.
        stats=[];qstart={};start_writer=[];writer_commit=[];root=[];worker_enter=Event();holder_enter=Event();release=Event()
        worker_pid=[];roll_pid=[];worker=None;err=[];sellstatus=[];pid=[]
        special=mode=="overlap";sid=SemanticActionIdentity("practice",self.account,"US",us.epoch,"US_STANDARD","new"+stock[0],
            "SELL:HARD_STOP_FULL_EXIT",us.trading_date)
        def listener(conn,cur,stmt,params,ctx,many):
            if not root:
                if g.writer.name in stmt and "FOR UPDATE" in stmt.upper():
                    root.append(id(conn));roll_pid.append(conn.connection.driver_connection.get_backend_pid())
                else:return
            if id(conn)!=root[0]:
                if special and g.writer.name in stmt and "FOR UPDATE" in stmt.upper() and not worker_enter.is_set():
                    worker_pid.append(conn.connection.driver_connection.get_backend_pid());worker_enter.set()
                return
            qstart[id(ctx)]=perf_counter_ns()
            stats.append(dict(stmt=stmt,op=stmt.lstrip().split(None,1)[0].upper(),lock="FOR UPDATE" in stmt.upper()))
        def after(conn,cur,stmt,params,ctx,many):
            if id(ctx) not in qstart:return
            stats[-1]["ms"]=(perf_counter_ns()-qstart.pop(id(ctx)))/1e6
            if g.writer.name in stmt and "FOR UPDATE" in stmt.upper():start_writer.append(perf_counter_ns())
            if special and g.binding.name in stmt and not holder_enter.is_set():
                holder_enter.set();assert release.wait(3)
        def commit(conn):
            if root and id(conn)==root[0]:writer_commit.append(perf_counter_ns())
        def sell():
            try:
                assert holder_enter.wait(3)
                sellstatus.append(g.reserve_sell(scope=us,identity=sid,symbol=stock[0],attempt_id="sibling",client_order_key="sibling",
                    qty=10,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
            except BaseException as e:err.append(e)
        def monitor():
            try:
                assert holder_enter.wait(3) and worker_enter.wait(3)
                stop=monotonic()+2;edge=False
                with self.engine.connect() as db:
                    while monotonic()<stop:
                        edge=roll_pid[0] in db.execute(sa.text("SELECT pg_blocking_pids(:p)"),dict(p=worker_pid[0])).scalar_one()
                        if edge:break
                        sleep(.01)
                assert edge;pid.append(True)
            except BaseException as e:err.append(e)
            finally:release.set()
        instrument=mode in ("profile","overlap")
        if instrument:
            sa.event.listen(self.engine,"before_cursor_execute",listener);sa.event.listen(self.engine,"after_cursor_execute",after);sa.event.listen(self.engine,"commit",commit)
        ths=[]
        if special:
            ths=[Thread(target=sell,daemon=True),Thread(target=monitor,daemon=True)]
            for th in ths:th.start()
        t=perf_counter_ns();cpu=thread_time_ns()
        try:
            result=rol.refresh(p);end=perf_counter_ns();used=(thread_time_ns()-cpu)/1e6
            assert result=="RISK_REFRESHED_NO_ORDER_AUTHORITY",result
        finally:
            release.set()
            for th in ths:th.join(5)
            if instrument:
                sa.event.remove(self.engine,"before_cursor_execute",listener);sa.event.remove(self.engine,"after_cursor_execute",after);sa.event.remove(self.engine,"commit",commit)
        assert not err,err
        # Exact replay before any sibling economics; existing journal check
        # precedes unrelated outstanding reservation once cash is still current.
        assert rol.refresh(p)=="RISK_REFRESH_ALREADY_APPLIED" and self.count(b.risk_refreshes)==1
        if not special:assert durable()==before
        else:
            assert pid==[True] and sellstatus==["RESERVED_NOT_DISPATCH_AUTHORIZED"]
            # Original separate sibling reservation is legitimate; all initial
            # BUY economics, source and slot charge rows remain exact.
            afterbuy=durable()
            for table in (b.reserved,b.slot_claims,b.cash,b.cash_refreshes,g.custody,g.binding,g.ack_bindings,g.receipts,g.dispatch_journal,applications,evidence):
                assert afterbuy[table.name]==before[table.name]
            sf=IsolatedPreIOFence(g);sp=sf.arm(scope=us,identity=sid,symbol=stock[0],attempt_id="sibling",writer_term=1,
                custody_snapshot_id="snap",verified_fresh_quote=True)
            assert sp is not None
            transport=FakeTransport("lost_ack");assert sf.dispatch_fake(sp,transport,verified_fresh_quote=True)=="FAKE_ACK_LOST"
            assert sf.dispatch_fake(sp,transport,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and transport.requests==["sibling"]
            si=IsolatedSettlementInbox(g,cash_gate=b)
            assert si.bind_ack(identity=sid,symbol=stock[0],attempt_id="sibling",client_key="sibling",broker_order_no="99999",
                exchange="NASD",proof_digest="native-sibling-ack",authoritative_ack=True)=="ACK_BOUND_NO_DISPATCH"
            for q in (4,10):
                obs=SettlementObservation("practice","US",self.account,us.epoch,"US_STANDARD",sid.lifecycle_id,"sibling",
                    us.trading_date,"NASD","99999","SELL",10,q,"KIS_ORDER_CUMULATIVE_ACTUAL",f"native-sibling-{q}","USD",Decimal(93))
                d=si.receive(identity=sid,symbol=stock[0],attempt_id="sibling",observation=obs,authoritative_fill=True)
                assert si.drain(d)==si.drain(d)=="APPLIED"
            with self.engine.connect() as db:
                app=db.execute(sa.select(applications).where(applications.c.side=="SELL")).mappings().one()
                assert (app["applied_qty"],app["applied_notional"],app["priced_qty"])==(10,Decimal(930),10)
        if special:
            assert cash()["uncertain"]
            assert rol.refresh(p)=="RISK_REFRESH_WRITER_OR_CASH_STALE" and self.count(b.risk_refreshes)==1
        with self.engine.connect() as db:
            assert db.execute(sa.select(b.slot_budget.c.digest).where(g._where(b.slot_budget,key))).scalar_one()==b2.digest
        if instrument:
            assert len(start_writer)==len(writer_commit)==1 and writer_commit[0]>=start_writer[0]
            counts=dict(binding=sum(g.binding.name in x["stmt"] for x in stats),claim=sum(b.slot_claims.name in x["stmt"] for x in stats))
            assert counts["binding"]==n+k and counts["claim"]==1
            assert sum(x["lock"] for x in stats)==2 and sum(x["op"] in ("INSERT","UPDATE","DELETE") for x in stats)==2
        else:counts={}
        print("RISK_ROLLOVER_BASELINE "+json.dumps(dict(n=n,k=k,mode=mode,slot=slot,ordered_holdings=n+k,buy_fake=k,
            sibling_fake=int(special),receipt_count=2*k+2*int(special),actual_writer_edge=bool(pid),
            rollover_ms=(end-t)/1e6,cpu_ms=used,writer_commit_event_ms=(writer_commit[0]-start_writer[0])/1e6 if instrument else None,
            sql=[dict(op=x["op"],lock=x["lock"],ms=x["ms"],stmt=x["stmt"].splitlines()[0][:180]) for x in stats],counts=counts,
            synthetic_source=True,auth=False)),flush=True)
