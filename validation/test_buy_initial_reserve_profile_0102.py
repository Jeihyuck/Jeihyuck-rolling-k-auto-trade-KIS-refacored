"""Exact current US initial BUY cash/slot reservation source baseline.
Actual frozen PREP, native-shaped WS, full risk/cash/custody/slot proof, fake
BUY/SELL, normalized native receipts in isolated PG. No authentication,
live network, real order or operating evidence.
"""
import os,json,unittest,re
from time import perf_counter_ns,thread_time_ns
from datetime import timedelta
from decimal import Decimal
from threading import local
from collections import Counter
from unittest.mock import patch
import sqlalchemy as sa
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
from test_us_session_runtime import ack,receipt
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
def native_candidates(c):
    # Exact original prepared selection and eight distinct candidate inputs;
    # actual native dual-clock WS ingress, original timing and frozen policy.
    selected=c.snapshot.selection
    symbols=tuple(sorted(c.runtime._workset.entry_candidates))
    assert len(symbols)==8
    seen={}
    for symbol in symbols:
        item,q,now,_=build(c.us,38,symbol=symbol)
        assert now==c.now
        if symbol==c.symbol:q=c.inputs["quote"]
        else:q=c.native_quote(symbol,q.last,bid=q.bid,ask=q.ask)
        row=next(x for x in selected.pool.rows if x.symbol==symbol)
        policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=symbol,atr_pct=row.value,
            atr_status=row.status,rank_final30=selected.final_symbols.index(symbol)+1))
        timing=evaluate_us_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",prep=PREP,
            thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        reason,qty,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=symbol,style="ENTRY_PULLBACK",
            now=now,final_qty=2,**policy)
        seen[symbol]=dict(timing=timing["state"],reason=reason,qty=qty)
        assert timing["state"]=="READY" and reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
    return seen

from trader.compact_core_v4 import buy_preio_fence as fence_module
class BuyRiskNativeProfile(PreparedCoverage):
    def test_native_risk_path(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["CC_V4_BUY_RISK_MODE"]
        slot=int(os.getenv("CC_V4_BUY_RISK_SLOT","0"))
        assert mode in ("empty","peer","orphan","malformed")
        c=self.start(n);rt=c.runtime;assert c.engine.dialect.name=="postgresql"
        has_peer=mode!="empty";bad=mode in ("orphan","malformed")
        peer_symbol=sorted(rt._workset.entry_candidates-{c.symbol})[0] if has_peer else None
        if has_peer:
            # Exact analogous original multi-candidate fixture: zero initial
            # custody + current scoped new lifecycle, not a born holding.
            with c.engine.begin() as db:
                db.execute(c.g.custody.insert().values(market="US",account=c.account,symbol=peer_symbol,snapshot_id="snap",
                    holding=0,orderable=0,uncertain=False))
                db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,
                    owner="US_STANDARD",lifecycle="new-"+peer_symbol,symbol=peer_symbol))
        tls=local();samples=[];reserve_samples=[];reserve_queries={};whole_sql=Counter();phase_stats=[];active_query={};locked={}
        original=fence_module.check_risk_before_fake_send
        def sql_start(conn,cur,stmt,params,ctx,many):
            t=stmt.upper();whole_sql["sql"]+=1;whole_sql["lock"]+=int("FOR UPDATE" in t)
            whole_sql["dml"]+=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))
            cash_rec=getattr(tls,"cash_reserve",None)
            if cash_rec is not None:
                tables=tuple(name for name,table in (
                    ("writer",c.g.writer),("cash",c.buy.cash),("custody",c.g.custody),("receipt",c.g.receipts),
                    ("sell",c.g.reservations),("binding",c.g.binding),("budget",c.buy.slot_budget),
                    ("slot_claim",c.buy.slot_claims),("buy_reservation",c.buy.reserved),("action",c.g.actions),("attempt",c.g.attempts)) if re.search(r'(?<![A-Za-z0-9_])'+re.escape(table.name)+r'(?![A-Za-z0-9_])',stmt))
                label="+".join(tables) or "other"
                if "SUM(" in t:label+="/sum"
                if "GROUP BY" in t:label+="/group"
                operation=stmt.lstrip().split(None,1)[0].upper()
                cash_rec["statements"].append(dict(label=label,op=operation,lock="FOR UPDATE" in t,
                    conn=id(conn),tx=id(conn.get_transaction())))
                reserve_queries[id(ctx)]=perf_counter_ns()
            rec=getattr(tls,"risk",None)
            if rec is not None:
                if c.buy.slot_budget.name in stmt:label="budget"
                elif c.buy.slot_claims.name in stmt and c.buy.reserved.name in stmt:label="invalid_peer"
                elif c.buy.slot_claims.name in stmt and "GROUP BY" in t:label="grouped_peers"
                elif c.buy.slot_claims.name in stmt:label="claim"
                elif c.g.custody.name in stmt:label="custody"
                elif c.g.receipts.name in stmt:label="pending"
                else:label="other"
                rec["sql"].append(dict(label=label,lock=int("FOR UPDATE" in t),dml=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))))
                active_query[id(ctx)]=perf_counter_ns()
        def sql_end(conn,cur,stmt,params,ctx,many):
            cash_rec=getattr(tls,"cash_reserve",None)
            if cash_rec is not None:cash_rec["statements"][-1]["ms"]=(perf_counter_ns()-reserve_queries.pop(id(ctx)))/1e6
            if getattr(tls,"phase",None) and "FOR UPDATE" in stmt.upper():
                k=(tls.phase,id(conn));tx=id(conn.get_transaction())
                if c.g.writer.name in stmt:locked.setdefault(k,{})["writer"]=tx
                if c.buy.cash.name in stmt:locked.setdefault(k,{})["cash"]=tx
            rec=getattr(tls,"risk",None)
            if rec is not None:
                rec["sql"][-1]["ms"]=(perf_counter_ns()-active_query.pop(id(ctx)))/1e6
        def checkout(*args):
            whole_sql["checkout"]+=1
            cash_rec=getattr(tls,"cash_reserve",None)
            if cash_rec is not None:cash_rec["checkout"]+=1
            if getattr(tls,"risk",None) is not None:tls.risk["checkout"]+=1
        original_reserve=c.buy.reserve_initial_buy
        def cash_reserve(**kwargs):
            assert kwargs["scope"]==c.us and kwargs["_slot_admission"] is not None
            db=kwargs["_conn"];assert db.in_transaction()
            rec=dict(attempt=kwargs["attempt_id"],statements=[],checkout=0,root_tx=id(db.get_transaction()),conn=id(db))
            tls.cash_reserve=rec;t=perf_counter_ns();cpu=thread_time_ns();status="EXCEPTION"
            try:
                result=original_reserve(**kwargs);status=result.status;return result
            finally:
                rec.update(status=status,wall_ms=(perf_counter_ns()-t)/1e6,cpu_ms=(thread_time_ns()-cpu)/1e6)
                reserve_samples.append(rec);tls.cash_reserve=None
        def risk(conn,buy,key,reservation,scope,proof,now,revision):
            assert conn.in_transaction() and buy is c.buy and scope==c.us
            phase=getattr(tls,"phase",None);tx=id(conn.get_transaction())
            assert locked[(phase,id(conn))]=={"writer":tx,"cash":tx}
            rec=dict(attempt=reservation["attempt_id"],phase=phase,sql=[],checkout=0,writer_cash_locked=True)
            tls.risk=rec;t=perf_counter_ns();cpu=thread_time_ns();result="EXCEPTION"
            try:result=original(conn,buy,key,reservation,scope,proof,now,revision);return result
            finally:
                rec.update(result=result,wall_ms=(perf_counter_ns()-t)/1e6,cpu_ms=(thread_time_ns()-cpu)/1e6)
                samples.append(rec);tls.risk=None
        def measure(phase,fn):
            tls.phase=phase;t=perf_counter_ns();cpu=thread_time_ns()
            try:return fn()
            finally:phase_stats.append(dict(phase=phase,wall_ms=(perf_counter_ns()-t)/1e6,cpu_ms=(thread_time_ns()-cpu)/1e6));tls.phase=None
        def peer_args():
            item,q,now,_=build(c.us,38,symbol=peer_symbol);assert now==c.now
            q=c.native_quote(peer_symbol,q.last,bid=q.bid,ask=q.ask)
            row=next(x for x in c.snapshot.selection.pool.rows if x.symbol==peer_symbol)
            policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=peer_symbol,atr_pct=row.value,
                atr_status=row.status,rank_final30=c.snapshot.selection.final_symbols.index(peer_symbol)+1))
            change=dict(identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","new-"+peer_symbol,"ENTRY",c.us.trading_date),
                attempt_id="b",client_order_key="b",quote=q,limit_price=q.ask)
            return c.inputs|change,policy
        def arm_inputs(args,policy):
            reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=args["quote"].event.symbol,
                style=args["style"],now=c.now,final_qty=args["qty"],**policy)
            assert reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
            with c.engine.connect() as db:
                rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,c.g.custody.c.holding,c.g.custody.c.orderable
                    ).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
                rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
            proof=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),args["qty"],
                _micros(args["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
            check=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
            p=rt.arm_buy(identity=args["identity"],symbol=args["quote"].event.symbol,attempt_id=args["attempt_id"],writer_term=1,
                custody_snapshot_id=args["custody_snapshot_id"],cash_snapshot_id=args["cash_snapshot_id"],prep_policy=policy,entry_style=args["style"],**check)
            return p,check
        sa.event.listen(c.engine,"before_cursor_execute",sql_start);sa.event.listen(c.engine,"after_cursor_execute",sql_end);sa.event.listen(c.engine,"checkout",checkout)
        began=perf_counter_ns()
        try:
            with patch.object(fence_module,"check_risk_before_fake_send",risk),patch.object(c.buy,"reserve_initial_buy",cash_reserve):
                c.prove_current_protection();assert c.proof_source_calls==1 and len(c.protection_snaps)==n
                decisions=native_candidates(c);entry=self.claim(eight=True)
                assert measure("reserve_a",lambda:self.reserve(entry))=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
                orders=[(c.inputs,c.policy)]
                if has_peer:
                    args,policy=peer_args()
                    claim=rt.claim_next(Lane.ENTRY,term=1).claim
                    assert claim.item.event.symbol==peer_symbol
                    result=measure("reserve_b",lambda:rt.reserve_verified_entry(claim,policy=policy,**args))
                    assert result.status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status
                    orders.append((args,policy))
                with c.engine.connect() as db:
                    claims=db.execute(sa.select(c.buy.slot_claims)).mappings().all()
                    assert len(claims)==len(orders)
                    assert len({x["digest"] for x in claims})==1 and len({x["cluster"] for x in claims})==1
                    assert all(x["notional_micros"]>0 for x in claims)
                if bad:
                    # Exact isolated adverse charge mutation after actual
                    # second native candidate reserve. No synthetic fill.
                    with c.engine.begin() as db:
                        assert c.g._locked(db,c.g.writer,dict(market="US",account=c.account),"term")["term"]==1
                        sc=c.buy.slot_claims
                        if mode=="orphan":db.execute(sc.delete().where(sc.c.attempt_id=="b"))
                        else:
                            db.execute(sc.update().where(sc.c.attempt_id=="b").values(notional_micros=next(x["notional_micros"] for x in claims if x["attempt_id"]=="b")+1))
                buyfake=FakeTransport("lost_ack");permits=[]
                for args,policy in (orders[:1] if bad else orders):
                    p,check=measure("arm_"+args["attempt_id"],lambda:arm_inputs(args,policy))
                    if bad:assert p is None
                    else:
                        assert p is not None;permits.append((args,p,check))
                for args,p,checks in permits:
                    assert measure("send_"+args["attempt_id"],lambda:rt.dispatch_buy_fake(p,buyfake,**checks))=="FAKE_ACK_LOST"
                    assert rt.dispatch_buy_fake(p,buyfake,**checks)=="PERMIT_INVALID_OR_SPENT"
                assert buyfake.requests==([] if bad else [x[0]["attempt_id"] for x in permits])
                held,args,riskw,runner=self.ordinary_quote_claim();hs=held.item.event.symbol
                assert rt.complete_pb1_hold(held,**args,risk_witness=riskw,runner_evidence=runner,custody_snapshot_id=c.protection_snaps[hs])=="US_HARD_STOP_REQUIRES_ORDER"
                si=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+hs,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
                assert rt.reserve_hard_stop(held,**args,identity=si,attempt_id="sibling",client_order_key="sibling",writer_term=1,
                    custody_snapshot_id=c.protection_snaps[hs],verified_fresh_custody=True).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
                sp=rt.arm_sell(identity=si,symbol=hs,attempt_id="sibling",writer_term=1,custody_snapshot_id=c.protection_snaps[hs],
                    verified_fresh_quote=True);assert sp is not None
                sf=FakeTransport("lost_ack")
                assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="FAKE_ACK_LOST"
                assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and sf.requests==["sibling"]
                dlist=[]
                for pos,(a,p,checks) in enumerate(permits):
                    sym=a["quote"].event.symbol;broker="00009"+str(2+2*pos)
                    assert ack(rt,a["identity"],sym,a["attempt_id"],a["client_order_key"],broker,"BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
                    for qty in (1,2):
                        obs=receipt(a["identity"],a["client_order_key"],broker,"BUY",2,qty,str(a["limit_price"]))
                        d=rt.receipts.receive(identity=a["identity"],symbol=sym,attempt_id=a["attempt_id"],observation=obs,authoritative_fill=True)
                        assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";dlist.append(d)
                assert ack(rt,si,hs,"sibling","sibling","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
                for qty in (4,10):
                    d=rt.receipts.receive(identity=si,symbol=hs,attempt_id="sibling",observation=receipt(si,"sibling","93" if qty==4 else "000093","SELL",10,qty,"93"),authoritative_fill=True)
                    assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";dlist.append(d)
                with c.engine.connect() as db:
                    actual=db.execute(sa.select(applications)).mappings().all()
                    expected=[("SELL",10,Decimal(930),10)]+[("BUY",2,a["limit_price"]*2,2) for a,p,ch in permits]
                    assert sorted((x["side"],x["applied_qty"],x["applied_notional"],x["priced_qty"]) for x in actual)==sorted(expected)
                    for x in actual:
                        ev=db.execute(sa.select(evidence).where(evidence.c.settlement_key==x["settlement_key"])).mappings().all()
                        assert len(ev)==2 and any(z["evidence_id"]==x["last_evidence_id"] for z in ev)
                    assert db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(c.g.receipts.c.digest.in_(tuple(dlist)),c.g.receipts.c.state=="APPLIED")).scalar_one()==2*len(expected)
                    for sym in [a["quote"].event.symbol for a,p,ch in permits]:
                        row=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==sym)).mappings().one()
                        assert (row["holding"],row["orderable"])==(2,0)
                    h=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==hs)).mappings().one()
                    assert (h["holding"],h["orderable"])==(0,0)
                    cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
                    assert cash["uncertain"]
                    if bad:
                        rr=db.execute(sa.select(c.buy.reserved)).mappings().all()
                        assert len(rr)==2 and all(x["filled_qty"]==0 and not x["terminal"] for x in rr)
                        assert not db.execute(sa.select(c.g.dispatch_journal).where(c.g.dispatch_journal.c.attempt_id.in_(("a","b")))).first()
                    e=rt._inbox.events;k=rt._inbox.key(c.us,Lane.ENTRY)
                    states=db.execute(sa.select(e.c.state).where(e.c.lane_key==k)).scalars().all()
                    assert sorted(states)==["DONE"]*len(orders)+["PENDING"]*(8-len(orders))
                assert c.count(c.g.ack_bindings)==len(expected) and c.count(c.g.receipts)==2*len(expected)
                assert len(samples)==(1 if bad else 2*len(orders))
                assert all(x["result"] is (not bad) and x["checkout"]==0 and all(q["lock"]==q["dml"]==0 for q in x["sql"]) for x in samples)
                assert all([q["label"] for q in x["sql"]]==["budget","claim","custody","pending","invalid_peer"]+([] if bad else ["grouped_peers"]) for x in samples),samples
                assert len(reserve_samples)==len(orders)
                for row in reserve_samples:
                    assert row["status"]=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED" and row["checkout"]==0
                    assert all(x["conn"]==row["conn"] and x["tx"]==row["root_tx"] for x in row["statements"])
                    labels=[x["label"] for x in row["statements"] if x["lock"]]
                    assert labels[:3]==["writer","cash","custody"],labels
                    assert sum(x["op"]=="INSERT" and x["label"]=="buy_reservation" for x in row["statements"])==1
                    assert sum(x["op"]=="INSERT" and x["label"]=="slot_claim" for x in row["statements"])==1
                print("BUY_INITIAL_RESERVE_BASELINE "+json.dumps(dict(n=n,mode=mode,slot=slot,candidates=len(decisions),
                    real_buy_reserved=len(orders),real_buy_fake=len(buyfake.requests),sell_fake=1,acks=len(expected),receipts=2*len(expected),duplicate=0,
                    charged_peer=has_peer,adverse_charge=bad,economics_verified=True,risk_calls=samples,phase_stats=phase_stats,
                    reserve_samples=reserve_samples,whole_sql=dict(whole_sql),whole_ms=(perf_counter_ns()-began)/1e6,auth=False)),flush=True)
        finally:
            sa.event.remove(c.engine,"before_cursor_execute",sql_start);sa.event.remove(c.engine,"after_cursor_execute",sql_end);sa.event.remove(c.engine,"checkout",checkout)


from test_buy_cash_gate import BuyCashGateTest
class InitialReservePrecedence(BuyCashGateTest):
    def test_conflicting_guards_preserve_order(self):
        g,b=self.g,self.buy;key=dict(market="US",account=self.account)
        self.fund_us_slots();proof=self.exposure_proof("HEALTHCARE",default_cap=500_000_000)
        def buy():return self.reserve_buy(market="US",_slot_admission=proof)
        def deny(reason):
            assert buy()==reason,reason
            assert self.count(g.actions)==self.count(g.attempts)==self.count(b.reserved)==self.count(b.slot_claims)==self.count(b.slot_budget)==0
        with self.engine.begin() as db:
            db.execute(b.cash.update().where(g._where(b.cash,key)).values(uncertain=True))
            db.execute(g.custody.update().where(g._where(g.custody,key),g.custody.c.symbol=="B").values(uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
            db.execute(g.custody.update().where(g._where(g.custody,key),g.custody.c.symbol=="A").values(uncertain=True))
            db.execute(g.receipts.insert().values(digest="prior",market="US",account=self.account,symbol="A",attempt_id="old",body={},state="PENDING"))
            db.execute(g.reservations.insert().values(market="US",account=self.account,symbol="A",attempt_id="old",action_key="old-action",writer_term=1,client_key="old-key",requested=1))
            db.execute(g.binding.delete().where(g._where(g.binding,key),g.binding.c.owner=="US_STANDARD",g.binding.c.lifecycle=="newA"))
        deny("CASH_UNPROVEN")
        with self.engine.begin() as db:db.execute(b.cash.update().where(g._where(b.cash,key)).values(uncertain=False))
        deny("ACCOUNT_CANCEL_CONFLICT")
        with self.engine.begin() as db:db.execute(g.custody.update().where(g._where(g.custody,key),g.custody.c.symbol=="B").values(uncertain_reason=None))
        deny("INITIAL_CUSTODY_UNPROVEN")
        with self.engine.begin() as db:db.execute(g.custody.update().where(g._where(g.custody,key),g.custody.c.symbol=="A").values(uncertain=False))
        deny("FILL_EVIDENCE_PENDING")
        with self.engine.begin() as db:db.execute(g.receipts.update().where(g.receipts.c.digest=="prior").values(state="APPLIED"))
        deny("PRIOR_SELL_RESERVATION_PENDING")
        with self.engine.begin() as db:db.execute(g.reservations.update().where(g.reservations.c.attempt_id=="old").values(terminal=True))
        deny("LIFECYCLE_SYMBOL_UNPROVEN")
        with self.engine.begin() as db:db.execute(g.binding.insert().values(**key,epoch=self.scope.epoch,owner="US_STANDARD",lifecycle="newA",symbol="A"))
        assert buy()=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        assert buy()=="ALREADY_RESERVED"
        assert self.count(g.actions)==self.count(g.attempts)==self.count(b.reserved)==self.count(b.slot_claims)==self.count(b.slot_budget)==1
        assert self.count(g.dispatch_journal)==0
        print("BUY_INITIAL_RESERVE_PRIORITY "+json.dumps(dict(denials=6,restored=True,exact_replay=True,dispatch=0)),flush=True)
