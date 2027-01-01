"""Same exact native lineage fixture with controlled pre-I/O proof corruption.
No route/authority or state repair; isolated PG adversaries only.
"""
import copy,os,json,time,threading
from concurrent.futures import ThreadPoolExecutor
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
from test_cc_v4_tqqq_native_lineage_scaling_0102 import NativeLineage

class ExpectedFinalFence(Exception):pass

class WitnessSafety(NativeLineage):
    def all_state(self):
        tables=(self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,self.g.ack_bindings,self.g.receipts,
            self.g.tqqq_exit_proofs,self.g.cancel_proofs,self.g.tqqq_cancel_proofs,self.g.custody,self.buy.cash,applications,evidence)
        with self.engine.connect() as db:
            return {t.name:[dict(r) for r in db.execute(sa.select(t).order_by(*t.primary_key.columns)).mappings()] for t in tables}
    def arm_raw(self,out,snapshot):
        return self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id=out.attempt_id,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True)
    def change(self,table,where,changes):
        with self.engine.begin() as db:db.execute(table.update().where(where).values(**changes))
    def row(self,table,where):
        with self.engine.connect() as db:return dict(db.execute(sa.select(table).where(where)).mappings().one())
    def tqqq_arm(self,out,snapshot):
        if out.attempt_id!="final":return super().tqqq_arm(out,snapshot)
        mode=os.environ["TQQQ_FAULT"]
        if mode=="before":
            original=self.all_state()
            pt=self.g.tqqq_exit_proofs;root=pt.c.attempt_id=="tp1";pr=self.row(pt,root)
            rr=self.g.receipts;mid=rr.c.attempt_id=="part-2";mr=self.row(rr,mid)
            body=copy.deepcopy(mr["body"]);body["observation"]["execution_price"]="0.01"
            ct=self.g.tqqq_cancel_proofs;last=ct.c.attempt_id=="part-4";cr=self.row(ct,last)
            cb=copy.deepcopy(cr["body"]);cb["proof"]["filled"]=2
            faults=[("root",pt,root,dict(proof_digest="0"*64),dict(proof_digest=pr["proof_digest"])),
                    ("middle_receipt",rr,mid,dict(body=body),dict(body=mr["body"])),
                    ("last_cancel",ct,last,dict(body=cb),dict(body=cr["body"]))]
            for label,t,where,corrupt,restore in faults:
                self.change(t,where,corrupt);bad=self.all_state()
                self.assertIsNone(self.arm_raw(out,snapshot))
                self.assertEqual(bad,self.all_state())
                self.change(t,where,restore)
                self.assertEqual(original,self.all_state())
                self.assertEqual(0,sum(x["attempt_id"]=="final" for x in original[self.g.dispatch_journal.name]))
                print("TQQQ_WITNESS_FAULT "+json.dumps(dict(case=label,denied=True,unchanged=True,fake=0)),flush=True)
        elif mode=="writer":
            before=self.all_state();pt=self.g.tqqq_exit_proofs;where=pt.c.attempt_id=="tp1"
            pr=self.row(pt,where);worker_wait=threading.Event();pids={};owner_thread=threading.get_ident()
            def observe(conn,cursor,stmt,params,ctx,many):
                if threading.get_ident()!=owner_thread and self.g.writer.name in stmt.lower() and "for update" in stmt.lower():
                    pids["worker"]=conn.connection.driver_connection.get_backend_pid();worker_wait.set()
            sa.event.listen(self.engine,"before_cursor_execute",observe)
            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    with self.engine.begin() as holder:
                        self.g._locked(holder,self.g.writer,dict(market="US",account=self.account),"term")
                        holder_pid=holder.connection.driver_connection.get_backend_pid()
                        future=pool.submit(lambda:self.arm_raw(out,snapshot))
                        self.assertTrue(worker_wait.wait(2))
                        edge=False;end=time.monotonic()+1
                        with self.engine.connect() as monitor:
                            while time.monotonic()<end:
                                blockers=monitor.execute(sa.text("select pg_blocking_pids(:p)"),dict(p=pids["worker"])).scalar_one()
                                if holder_pid in blockers:edge=True;break
                                time.sleep(.005)
                        self.assertTrue(edge)
                        holder.execute(pt.update().where(where).values(proof_digest="0"*64))
                    self.assertIsNone(future.result(timeout=5))
            finally:sa.event.remove(self.engine,"before_cursor_execute",observe)
            self.change(pt,where,dict(proof_digest=pr["proof_digest"]))
            self.assertEqual(before,self.all_state())
            print("TQQQ_WITNESS_FAULT "+json.dumps(dict(case="writer_before_fresh_read",denied=True,unchanged=True,actual_edge=edge,fake=0)),flush=True)
        return super().tqqq_arm(out,snapshot)
    def tqqq_dispatch(self,p,attempt):
        if attempt=="final" and os.environ["TQQQ_FAULT"]=="after":
            ct=self.g.tqqq_cancel_proofs;where=ct.c.attempt_id=="part-4";row=self.row(ct,where)
            before=self.all_state()
            self.change(ct,where,dict(digest="0"*64));bad=self.all_state()
            fake=FakeTransport()
            self.assertEqual("FINAL_PREIO_FENCED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual([],fake.requests)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual(bad,self.all_state())
            self.change(ct,where,dict(digest=row["digest"]));self.assertEqual(before,self.all_state())
            jr=[x for x in before[self.g.dispatch_journal.name] if x["attempt_id"]=="final"]
            rr=[x for x in before[self.g.reservations.name] if x["attempt_id"]=="final"]
            self.assertEqual(1,len(jr));self.assertEqual("POSSIBLE_SEND",jr[0]["status"])
            self.assertEqual(1,len(rr));self.assertEqual(0,rr[0]["filled"]);self.assertFalse(rr[0]["terminal"])
            print("TQQQ_WITNESS_FAULT "+json.dumps(dict(case="after_arm_last_parent",denied=True,unchanged=True,
                possible_send_retained=True,reserved=rr[0]["requested"],fake=0)),flush=True)
            raise ExpectedFinalFence()
        super().tqqq_dispatch(p,attempt)
    def test_fault(self):
        mode=os.environ["TQQQ_FAULT"];self.assertIn(mode,("before","after","writer"))
        if mode=="after":
            with self.assertRaises(ExpectedFinalFence):self.exercise_lineage(5,4,False)
        else:self.exercise_lineage(5,4,False)
        print("TQQQ_WITNESS_FAULT_DONE "+mode,flush=True)

# Exact original dedicated root zero-retry or partial-cancel TP1 followed by
# actual positive TP2 continuation. New optimization must not reuse root.
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from datetime import timedelta
from trader.us.infinite.models import Status
from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence,CancellationCustodyWitness,tqqq_cancel_digest
from trader.compact_core_v4 import tqqq_exit_ledger as ledger
from unittest.mock import patch
import test_tqqq_native_exit_runtime as original
import test_us_session_runtime as us
class IneligibleRoot(original.NativeTQQQExit):
    def current(self):
        with self.engine.connect() as db:return db.execute(sa.select(self.g.custody).where(
            self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
    def refresh(self,q,snapshot):
        c=self.current()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id=snapshot,
            broker_holding=q,broker_orderable=q,verified_fresh_custody=True))
    def close_cancel(self,out,client,broker,filled,holding,px):
        c=self.current();remaining=out.qty-filled
        proof=TerminalCancellationEvidence(broker,"cancel-"+broker,client,self.us.trading_date,"NASD",
            out.qty,filled,remaining,0,"",True,CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],
                holding-filled,Decimal(px)*filled,"original-"+broker))
        proof=replace(proof,proof_digest=tqqq_cancel_digest(out.identity,out.attempt_id,proof))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.runtime.recover_tqqq_sell_cancel(
            identity=out.identity,attempt_id=out.attempt_id,client_key=client,proof=proof))
    def test_ineligible_root(self):
        self.init();mode=os.environ["TQQQ_ROOT_MODE"];self.assertIn(mode,("zero-retry","partial-cancel"))
        first=self.reserve(self.quote("53.245"),"root",29,"53.245");self.assertEqual(20,first.qty)
        self.dispatch(first)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000601"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","root",client,broker,"SELL"))
        if mode=="zero-retry":
            self.close_cancel(first,client,broker,0,29,"53.24");self.refresh(29,"zero")
            self.now+=timedelta(seconds=1)
            retry=self.reserve(self.quote("53.245"),"root-retry",29,"53.245","zero");self.assertEqual(20,retry.qty)
            self.dispatch(retry,"zero")
            c2=client+":R:"+sha256(b"root").hexdigest()[:16];b2="000602"
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,retry.identity,"TQQQ","root-retry",c2,b2,"SELL"))
            self.fill(retry,c2,b2,20,"53.24");holding=9
        else:
            self.fill(first,client,broker,10,"53.24");self.close_cancel(first,client,broker,10,29,"53.24");holding=19
        self.refresh(holding,"root-terminal")
        self.now+=timedelta(seconds=1)
        tp2=self.reserve(self.quote("56"),"tp2-part",holding,"56","root-terminal")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",holding),(tp2.status,tp2.identity.action_instance,tp2.qty))
        self.dispatch(tp2,"root-terminal");c3="TQQQ_INF_V3:tqqq-life:2026-12-23:TP2";b3="000603"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,tp2.identity,"TQQQ","tp2-part",c3,b3,"SELL"))
        self.fill(tp2,c3,b3,1,"55.99");self.close_cancel(tp2,c3,b3,1,holding,"55.99")
        self.refresh(holding-1,"tp2-cancel")
        self.now+=timedelta(seconds=1)
        state=replace(self.state,status=Status.EXIT_PENDING,metadata={**self.state.metadata,"profit_stage":"TP2_FILLED"})
        final=self.reserve(self.quote("56"),"tp2-final",holding-1,"56","tp2-cancel",state=state)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",holding-1),(final.status,final.qty))
        # Count exact original root reads across actual arm + final callback;
        # a root with zero-retry or partial TP1 must remain on old path.
        root_fn=ledger.first_exit
        with patch.object(ledger,"first_exit",side_effect=root_fn) as calls:
            self.dispatch(final,"tp2-cancel")
            self.assertEqual(4,calls.call_count)
        client4=c3+":P:"+sha256(b"tp2-part").hexdigest()[:16];b4="000604"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,final.identity,"TQQQ","tp2-final",client4,b4,"SELL"))
        self.fill(final,client4,b4,holding-1,"55.99")
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",0,holding-1),(self.terminal().status,self.terminal().residual,self.terminal().qty))
        print("TQQQ_WITNESS_INELIGIBLE_ROOT "+json.dumps(dict(mode=mode,first_exit_calls=4,terminal=0,optimized=False)),flush=True)
