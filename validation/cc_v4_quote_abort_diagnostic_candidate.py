"""Opt-in diagnostic only: original native KR explicit quote deadline.
All existing target and sibling effects use exact prior baseline.
"""
import os,sys,json,time,statistics
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from unittest.mock import patch
import unittest
import sqlalchemy as sa
import cc_v4_native_quote_preio_abort_baseline as base
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_payload import _dump
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
import trader.compact_core_v4.quote_preio_abort_evidence as diagnostic
import test_kr_pb1_full_protection_scaling as kr_fixture
N=base.N
PREVIOUS=os.environ.get("QUOTE_ABORT_PREVIOUS_SCOPE_HOLD")=="1"
def marker(name,x):print(name+" "+json.dumps(x,sort_keys=True,separators=(",",":")),flush=True)
def digest(x):return sha256(_dump(x).encode()).hexdigest()

class KR(base.KR):
    enabled=True
    def wire_start(self,rt,subs,*,term=1,cap=4):
        super().wire_start(rt,subs,term=term,cap=cap)
        if term==1:
            rt._sell_fence=IsolatedPreIOFence(self.g,kr_session_gate=rt._protection,native_quote_fence=rt._native_quote_fence,
                native_outcomes=rt._sell.outcomes,native_events=rt._inbox.events,enable_quote_abort_diagnostic=self.enabled)
    def rows(self):
        with self.engine.connect() as db:return list(map(dict,db.execute(sa.select(self.g.quote_abort_witnesses)).mappings()))
    def assert_marker(self,permit,ident,attempt,eid,expected):
        records=self.rows()
        if not expected:
            self.assertEqual([],records)
            return
        self.assertEqual(1,len(records));r=records[0];b=r["body"];a=permit.quote_abort_arm
        self.assertEqual(attempt,r["attempt_id"]);self.assertEqual(digest(b),r["digest"])
        self.assertEqual((True,False,False,"POSSIBLE_SEND","FINAL_KR_QUOTE_FENCED",True),
            (b["diagnostic_only"],b["transport_invoked"],b["order_authority"],b["original_journal_status"],b["reason"],b["local_owner_sample_only"]))
        self.assertEqual((eid,a.event_digest,a.payload,a.deadline.isoformat(),a.sampled_at.isoformat(),a.owner.generation,a.owner.term,
            ident.action_key,sha256(permit.token.encode()).hexdigest(),a.qty),
            (b["event_id"],b["event_digest"],b["event_payload"],b["deadline"],b["arm_sample"],b["owner_generation"],b["owner_term"],
            b["action_key"],b["token_digest"],b["qty"]))
    def boundary(self,mode,permit,arm,ident,symbol,attempt,eid):
        self.assertEqual(self.enabled,permit.quote_abort_arm is not None)
        result=super().boundary(mode,permit,arm,ident,symbol,attempt,eid)
        self.assert_marker(permit,ident,attempt,eid,self.enabled and mode=="expiry")
        marker("QUOTE_ABORT_DIAGNOSTIC_BOUNDARY",dict(case=mode,enabled=self.enabled,holdings=N,
            proof_rows=len(self.rows()),original_journal="POSSIBLE_SEND",original_rows_unchanged=True,authority=False,target_fake=result[2]))
        return result
    def start_case(self):
        kr_fixture.KRFullProtectionScaling.setup_case(self,N)
        self.subs=[NativeSubscription(s) for s in self.symbols];self.wire_start(self.rt,self.subs)
    def end_case(self):
        self.wire_end();kr_fixture.KRFullProtectionScaling.cleanup_case(self)

    def adversary(self,mode):
        self.start_case()
        try:
            target=self.symbols[0];out,c,args=self.reserve(target,108,1)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
            if mode=="new_quote_before_arm":
                # Actual new accepted native quote under same generation, no
                # current durable decision replacement. Original arm still
                # accepts old sequence; optional exact latest arm witness denies.
                self.now+=timedelta(seconds=1);local=self.now-timedelta(seconds=1)
                import test_native_quote_runtime_bridge as wire_bridge
                raw=wire_bridge.kr_trade(target,"109").replace("^100000^","^"+local.strftime("%H%M%S")+"^")
                self.assertEqual(1,self.receive(raw).queued)
            p=self.arm(out,target);self.assertIsNotNone(p)
            self.assertEqual(mode!="new_quote_before_arm",p.quote_abort_arm is not None)
            g=self.g;ident=out.identity;attempt=out.attempt_id;client=args["client_order_key"]
            original=self.target_state(ident,attempt,target,c.identity)
            self.assert_pending(ident,attempt,target);self.now+=timedelta(seconds=31)
            o=self.rt._sell.outcomes;evt=self.rt._inbox.events
            def change(tab,pred,values):
                with self.engine.begin() as db:
                    prior=dict(db.execute(sa.select(tab).where(pred)).mappings().one())
                    db.execute(tab.update().where(pred).values(**values))
                def restore():
                    with self.engine.begin() as db:db.execute(tab.update().where(pred).values(**{k:prior[k] for k in values}))
                return restore
            def add(tab,pk,values):
                with self.engine.begin() as db:db.execute(tab.insert().values(**values))
                def restore():
                    with self.engine.begin() as db:db.execute(tab.delete().where(pk==values[pk.name]))
                return restore
            undo=lambda:None;expected=False;failure=False;listener=None
            if mode=="changed_link":
                pred=o.c.attempt_id==attempt
                with self.engine.connect() as db:row=dict(db.execute(sa.select(o).where(pred)).mappings().one())
                deadline=(p.kr_quote_deadline+timedelta(seconds=1)).isoformat()
                newdigest=self.rt._native_quote_fence.deadline_digest(row["identity"],row["digest"],row["action_key"],attempt,deadline)
                undo=change(o,pred,dict(native_quote_deadline=deadline,native_quote_deadline_digest=newdigest))
            elif mode=="moved_event_lane":
                from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
                from trader.compact_core_v4.decision_events import Lane
                undo=change(evt,evt.c.identity==c.identity,dict(lane_key=IsolatedDurableDecisionInbox.key(self.scope,Lane.ENTRY)))
                expected=PREVIOUS
            elif mode=="event_no_order_reason":
                undo=change(evt,evt.c.identity==c.identity,dict(no_order_reason="KR_NATIVE_PROTECTION_NOT_TRIGGERED"))
                expected=PREVIOUS
            elif mode=="changed_native_proof":
                pred=o.c.attempt_id==attempt
                with self.engine.connect() as db:row=dict(db.execute(sa.select(o).where(pred)).mappings().one())
                changed=row["native_kr_proof"]|{"native_lifecycle":"coherent-foreign-native-life"}
                undo=change(o,pred,dict(native_kr_proof=changed,native_kr_proof_digest=kr_proof_digest(changed)))
            elif mode=="claim_conflict":
                undo=change(g.actions,g.actions.c.action_key==ident.action_key,dict(claim_conflicts=1))
            elif mode in ("same_account_alias","foreign_account"):
                with self.engine.connect() as db:
                    a=dict(db.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key)).mappings().one())
                    t=dict(db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt)).mappings().one())
                other_key="1"*64;other_attempt="alias-attempt"
                a.update(action_key=other_key,trading_epoch_id="foreign-epoch",lifecycle_id="foreign-cycle",active_attempt_id=other_attempt)
                if mode=="foreign_account":a["account_id"]="2"*64;expected=True
                t.update(action_key=other_key,attempt_id=other_attempt)
                with self.engine.begin() as db:
                    db.execute(g.actions.insert().values(**a));db.execute(g.attempts.insert().values(**t))
                def undo():
                    with self.engine.begin() as db:
                        db.execute(g.attempts.delete().where(g.attempts.c.attempt_id==other_attempt))
                        db.execute(g.actions.delete().where(g.actions.c.action_key==other_key))
            elif mode=="ack_alias":
                undo=add(g.ack_bindings,g.ack_bindings.c.attempt_id,dict(attempt_id="orphan-ack",market="KR",account=self.account,
                    symbol="OTHER",side="SELL",trade_date=self.scope.trading_date,exchange="KRX",broker_order_no="999",client_key=client,proof_digest="a"*64))
            elif mode=="receipt_body":
                undo=add(g.receipts,g.receipts.c.digest,dict(digest="b"*64,market="KR",account=self.account,symbol="OTHER",attempt_id="wrong-receipt",
                    body={"attempt_id":attempt},state="APPLIED"))
            elif mode in ("receipt_semantic_alias","receipt_date_alias","receipt_case_alias","receipt_other_lifecycle","foreign_receipt"):
                from dataclasses import asdict
                si=asdict(ident);si["trade_date"]=ident.trade_date.isoformat()
                account=self.account
                expected=PREVIOUS
                if mode=="receipt_date_alias":si["trade_date"]=(ident.trade_date-timedelta(days=1)).isoformat()
                if mode=="receipt_case_alias":
                    si.update(env=" Practice ",market=" kr ",strategy_owner=" pb1 ",action=ident.action.lower(),
                        account_id="\t"+ident.account_id+"\n",trading_epoch_id=" "+ident.trading_epoch_id+" ",
                        lifecycle_id="\u00a0"+ident.lifecycle_id+"\u00a0")
                    if ident.action_instance is not None:si["action_instance"]=" "+str(ident.action_instance)+" "
                from trader.execution_state import SemanticActionIdentity
                check=dict(si);check["trade_date"]=None
                assert SemanticActionIdentity(**check).action_key==ident.action_key
                if mode=="receipt_other_lifecycle":
                    si["lifecycle_id"]="other-independent-cycle";expected=True
                if mode=="foreign_receipt":
                    si["account_id"]="9"*64;account="9"*64;expected=True
                undo=add(g.receipts,g.receipts.c.digest,dict(digest="9"*64,market="KR",account=account,symbol=target,attempt_id="foreign-attempt",
                    body={"attempt_id":"foreign-attempt","identity":si,"observation":{"client_order_key":"foreign-client","side":"BUY"}},state="APPLIED"))
            elif mode=="cancel":
                undo=add(g.cancel_proofs,g.cancel_proofs.c.attempt_id,dict(attempt_id=attempt,market="KR",account=self.account,trade_date=self.scope.trading_date,
                    exchange="KRX",cancel_order_no="999",proof_digest="c"*64,filled=0,cancelled=2))
            elif mode=="no_send_alias":
                undo=add(g.local_no_send,g.local_no_send.c.attempt_id,dict(attempt_id="wrong-no-send",market="KR",account=self.account,symbol="OTHER",
                    epoch="foreign",lifecycle="foreign",action_key="3"*64,client_key=client,trade_date=self.scope.trading_date,writer_term=1,
                    requested=2,reason="FIXTURE_CONTRADICTION",broker_submit=False,order_http_attempted=False))
            elif mode=="opposite_buy":
                b=self.rt._buy.outcomes
                undo=add(b,b.c.identity,dict(identity="4"*64,digest="5"*64,action_key=ident.action_key,attempt_id="wrong-buy",
                    client_key="foreign",qty=2,price_micros=108000000,fee_micros=0,currency="KRW",native_evidence="6"*64))
            elif mode in ("economic_application","economic_evidence"):
                common=dict(settlement_key="fixture-other-economic",env="practice",market="KR",account_scope=self.account,
                    trading_epoch_id="foreign",strategy_owner="PB1",position_cycle_id="foreign-cycle",client_order_key=client,
                    broker_trade_date=self.scope.trading_date,exchange="KRX",side="SELL",currency="KRW")
                if mode=="economic_application":
                    t=base.applications;undo=add(t,t.c.settlement_key,common|dict(requested_qty=2,applied_qty=1,applied_notional=108,priced_qty=1))
                else:
                    t=base.evidence;undo=add(t,t.c.evidence_id,common|dict(evidence_id="foreign-evidence",broker_order_no="999",
                        evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",evidence_digest="foreign",confirmed_cumulative_qty=1,execution_price=108))
            elif mode=="journal_alias":
                undo=add(g.dispatch_journal,g.dispatch_journal.c.attempt_id,dict(attempt_id="wrong-journal",token_digest="8"*64,
                    action_key=ident.action_key,writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND"))
            elif mode=="journal_token_alias":
                undo=add(g.dispatch_journal,g.dispatch_journal.c.attempt_id,dict(attempt_id="foreign-journal",token_digest=sha256(p.token.encode()).hexdigest(),
                    action_key="a"*64,writer_term=1,snapshot_id="foreign",status="POSSIBLE_SEND"))
                expected=PREVIOUS
            elif mode=="clock_regression":
                original_fn=diagnostic.record_expired
                def revert(*a,**kw):
                    self.now=p.kr_quote_deadline-timedelta(seconds=1)
                    return original_fn(*a,**kw)
                patcher=patch.object(diagnostic,"record_expired",side_effect=revert);patcher.start();undo=patcher.stop
            elif mode=="rollback_insert":
                def listener(conn,cursor,statement,*args):
                    if statement.lstrip().upper().startswith("INSERT INTO CC_V4_ISO_QUOTE_ABORT_WITNESS"):
                        raise RuntimeError("injected after diagnostic insert")
                sa.event.listen(self.engine,"after_cursor_execute",listener)
                undo=lambda:sa.event.remove(self.engine,"after_cursor_execute",listener);failure=True
            elif mode=="preexisting_marker":
                undo=add(g.quote_abort_witnesses,g.quote_abort_witnesses.c.attempt_id,dict(attempt_id=attempt,body={"fabricated":True},digest="7"*64))
            elif mode=="new_quote_before_arm":pass
            else:raise AssertionError(mode)
            f=FakeTransport()
            try:
                if failure:
                    with self.assertRaisesRegex(RuntimeError,"injected after diagnostic insert"):self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True)
                else:
                    self.assertEqual("FINAL_KR_QUOTE_FENCED",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True))
                self.assertEqual([],f.requests)
                if mode=="preexisting_marker":
                    self.assertEqual([{"attempt_id":attempt,"body":{"fabricated":True},"digest":"7"*64}],self.rows())
                else:self.assert_marker(p,ident,attempt,c.identity,expected)
            finally:undo()
            self.assertEqual(original,self.target_state(ident,attempt,target,c.identity));self.assert_pending(ident,attempt,target)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True));self.assertEqual([],f.requests)
            self.stop_and_reopen();self.assertIsNone(self.arm(out,target));self.assertEqual(1 if expected else 0,len(self.rows()))
            self.assertEqual(original,self.target_state(ident,attempt,target,c.identity))
            marker("QUOTE_ABORT_DIAGNOSTIC_ADVERSE",dict(case=mode,holdings=N,proof_rows=len(self.rows()),original_rows_unchanged=True,
                fake=0,authority=False,restored=True,reopen_owner=2))
        finally:self.end_case()

    def normal(self):
        self.start_case()
        try:
            target=self.symbols[0];out,c,args=self.reserve(target,108,1)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
            sql=[]
            def count(*a):sql.append(a[2])
            sa.event.listen(self.engine,"before_cursor_execute",count);begin=time.perf_counter()
            try:
                p=self.arm(out,target);self.assertIsNotNone(p)
                self.assertEqual(self.enabled,p.quote_abort_arm is not None)
                mid=time.perf_counter();f=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True))
                end=time.perf_counter()
            finally:sa.event.remove(self.engine,"before_cursor_execute",count)
            self.assertEqual([out.attempt_id],f.requests);self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True))
            self.assertEqual([],self.rows());self.assertEqual(0,self.count(base.applications))
            return dict(arm_ms=(mid-begin)*1000,whole_ms=(end-begin)*1000,sql=len(sql),fake=1)
        finally:self.end_case()

class US(base.US):
    def boundary(self,*args):
        result=super().boundary(*args)
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.quote_abort_witnesses)).scalar_one())
        return result

class Candidate(unittest.TestCase):
    def test_native(self):
        for enabled in (False,True):
            for mode in base.MODES:
                with self.subTest(enabled=enabled,mode=mode):
                    t=KR();t.enabled=enabled;t.exercise(mode)
        # US original unchanged even when KR diagnostic table exists.
        for mode in base.MODES:
            t=US();t.exercise(mode)
            # Original mode suite itself checks exact unchanged state; no US
            # diagnostic fence flag or consumer is introduced.
    def test_adversary(self):
        for case in ("changed_link","moved_event_lane","event_no_order_reason","changed_native_proof","claim_conflict","same_account_alias","foreign_account","ack_alias",
            "receipt_body","receipt_semantic_alias","receipt_date_alias","receipt_case_alias","receipt_other_lifecycle","foreign_receipt","cancel","no_send_alias","opposite_buy","economic_application","economic_evidence","journal_alias","journal_token_alias","clock_regression","rollback_insert","preexisting_marker","new_quote_before_arm"):
            with self.subTest(case=case):KR().adversary(case)
    def test_previous_exact_scope_holes(self):
        assert PREVIOUS
        for case in ("event_no_order_reason","receipt_date_alias","receipt_case_alias","receipt_other_lifecycle"):
            with self.subTest(case=case):KR().adversary(case)
    def test_normal_cost(self):
        results={False:[],True:[]}
        for i in range(6):
            for enabled in ((False,True) if i%2==0 else (True,False)):
                t=KR();t.enabled=enabled;r=t.normal()
                marker("QUOTE_ABORT_DIAGNOSTIC_COST",dict(pair=i,warmup=i==0,enabled=enabled,holdings=N,**r))
                if i:results[enabled].append(r)
        assert all(len(x)==5 for x in results.values())
        marker("QUOTE_ABORT_DIAGNOSTIC_COST_RESULT",dict(holdings=N,default_off_mean=statistics.mean(x["whole_ms"] for x in results[False]),
            enabled_mean=statistics.mean(x["whole_ms"] for x in results[True]),default_off_p95=max(x["whole_ms"] for x in results[False]),
            enabled_p95=max(x["whole_ms"] for x in results[True]),default_off_sql=sorted({x["sql"] for x in results[False]}),
            enabled_sql=sorted({x["sql"] for x in results[True]}),strict_speed_claim=False))
if __name__=="__main__":unittest.main()
