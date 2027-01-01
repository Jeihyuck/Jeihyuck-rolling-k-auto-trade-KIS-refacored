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
