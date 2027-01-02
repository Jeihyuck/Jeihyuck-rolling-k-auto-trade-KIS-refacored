"""Independent child receipt-only recovery from new prospective PENDING.
Every negative retains exact original durable scratch state. No live order.
"""
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock
from decimal import Decimal
import json,os,sys,subprocess
import sqlalchemy as sa
from test_kr_tp1_third_prospective_source_fixture import KRThirdProspectiveSource
from kr_tp1_third_prospective_source_fixture import ProspectiveThird
from kr_tp1_third_final_fixture import THIRD_SPEC
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_selected_cancel_fixture import ATTEMPT,one
from tp1_common_orderless_continuation import dump,digest
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence

class KRColdReceiptRecovery(KRThirdProspectiveSource):
    def child(self,mode,expect):
        self.engine.dispose()
        script=Path(__file__).resolve().with_name("kr_tp1_third_cold_receipt_child.py")
        arg="--pg" if self.engine.dialect.name=="postgresql" else str(Path(self.tmp.name)/"gateway.sqlite")
        env={k:os.environ[k] for k in ("PATH","HOME","PYTHONPATH","CC_V4_ISOLATED_PG","US_KIS_GLOBAL_RATE_GOVERNOR","PYTHON_DOTENV_DISABLED")}
        result=subprocess.run([sys.executable,str(script),arg,mode],env=env,capture_output=True,text=True,timeout=90,check=True)
        output=json.loads(result.stdout.strip().splitlines()[-1])
        self.assertNotEqual(os.getpid(),output["pid"]);self.assertEqual(os.getpid(),output["ppid"])
        self.assertEqual(expect,output["status"],output)
        self.assertFalse(output["current_live_authority"] or output["order_authorized"] or output["stage_authorized"])
        self.assertEqual((0,0),(output["fake_posts"],output["real_orders"]))
        self.assertTrue(output["receipt_only_process"])
        return output

    def full_catalog_snapshot(self):
        # All existing scratch tables, not a selected set of "interesting"
        # rows. No active constructor or schema mutation in this read.
        with self.engine.connect() as c:
            metadata=sa.MetaData();metadata.reflect(bind=c)
            return {table.name:tuple(sorted((dict(r) for r in c.execute(sa.select(table)).mappings()),key=repr))
                for table in metadata.tables.values()}

    def assert_exact_positive_delta(self,before,after,*,e,src,rr,key,eid):
        g=self.g;cash=self.rt._cash_gate.cash
        changed={}
        expected={
            g.actions.name:(dict(action_key=e.identity.action_key),dict(action_state="SATISFIED",
                cumulative_filled_qty=5,remaining_target_qty=0,active_attempt_id=None),{"updated_at"}),
            g.attempts.name:(dict(attempt_id=THIRD_SPEC.attempt),dict(attempt_state="FILLED",cumulative_filled_qty=2,
                authoritative=True),{"updated_at"}),
            g.reservations.name:(dict(attempt_id=THIRD_SPEC.attempt),dict(filled=2,terminal=True),set()),
            g.receipts.name:(dict(digest=rr),dict(state="APPLIED"),set()),
            g.custody.name:(dict(market="KR",account=e.identity.account_id,symbol=self.symbol),None,set()),
            cash.name:(dict(market="KR",account=e.identity.account_id),None,set()),
        }
        added={
            applications.name:(dict(settlement_key=key),dict(requested_qty=2,applied_qty=2,priced_qty=2,applied_notional=Decimal(52))),
            evidence.name:(dict(evidence_id=eid),dict(settlement_key=key,confirmed_cumulative_qty=2,execution_price=Decimal(26),execution_qty=None)),
            src.table.name:(dict(attempt_id=THIRD_SPEC.attempt,phase="TERMINAL"),{}),
        }
        self.assertEqual(set(before),set(after))
        def split(rows,selector):
            hit=[r for r in rows if all(r[k]==v for k,v in selector.items())]
            rest=[r for r in rows if not all(r[k]==v for k,v in selector.items())]
            return hit,rest
        for name in before:
            if name in expected:
                selector,updates,clock_fields=expected[name]
                old,oldrest=split(before[name],selector);new,newrest=split(after[name],selector)
                self.assertEqual((1,1),(len(old),len(new)),name);self.assertEqual(oldrest,newrest,name)
                a,b=old[0],new[0]
                if name==g.custody.name:
                    updates=dict(holding=0,orderable=0,uncertain=True,revision=a["revision"]+1,
                        uncertain_reason=(a["uncertain_reason"] or "UNCLASSIFIED_CUSTODY_FENCE") if a["uncertain"] else "FILL_REQUIRES_FRESH_CUSTODY")
                    self.assertEqual(2,a["holding"])
                elif name==cash.name:
                    updates=dict(uncertain=True,revision=a["revision"]+1)
                actual_fields={k for k in a if a[k]!=b[k]};self.assertTrue(actual_fields,name)
                self.assertTrue(actual_fields<=set(updates)|clock_fields,(name,actual_fields))
                self.assertEqual(a|updates|{k:b[k] for k in clock_fields},b,name)
                for k in clock_fields:self.assertGreaterEqual(b[k],a[k])
                changed[name]=sorted(actual_fields)
            elif name in added:
                selector,values=added[name]
                old,oldrest=split(before[name],selector);new,newrest=split(after[name],selector)
                self.assertEqual((0,1),(len(old),len(new)),name);self.assertEqual(oldrest,newrest,name)
                self.assertEqual(values,{k:new[0][k] for k in values},name)
                changed[name]=["exactly_one_new_selected_row"]
            else:self.assertEqual(before[name],after[name],name)
        self.assertEqual(set(expected)|set(added),set(changed))
        return changed

    def test_actual_cold_pending_recovery_fault_once_replay_no_authority(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third;e=self.executor
        self.prospect=src=ProspectiveThird(m)
        with m.installed(),src.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            permit=m.preio.arm_selected(THIRD_SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            ack,book=self.third_sources(m,2,26)
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client)
            self.now+=timedelta(seconds=1);ar=Mock(return_value=ack);ack=src.capture_source("ACK",ar);ar.assert_called_once_with()
            with src.observed_source("ACK"):self.assertEqual("ACK_BOUND_NO_DISPATCH",m.receipts.bind_sell_ack(**bound,receipt=ack))
            self.now+=timedelta(seconds=1);br=Mock(return_value=book);book=src.capture_source("PENDING",br);br.assert_called_once_with()
            with src.observed_source("PENDING"):rr=m.receipts.receive_sell(**bound,broker_order_no=THIRD_SPEC.odno,book=book)
        self.assertEqual(3,self.count(src.table));self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        before=self.source_snapshot();before_apps=self.count(applications);before_evidence=self.count(evidence)
        with self.engine.connect() as c:
            raw_pending=one(c,self.g.receipts,digest=rr);_,_,obs,_,_=_decode_sell_receipt(raw_pending,rr)
            self.assertEqual("PENDING",raw_pending["state"])
            rows={phase:dict(one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase=phase)) for phase in ("ADMISSION","ACK","PENDING")}
        # Old prior raw protocol absence and coherent wrong raw payload.
        # The prefix chain remains coherent, but no missing source can be
        # inferred or replaced from a hash in a new process.
        for kind in ("old_missing_full_prior","wrong_raw_scope","wrong_raw_side"):
            bodies={p:json.loads(r["body"]) for p,r in rows.items()}
            if kind=="old_missing_full_prior":bodies["ADMISSION"]["payload"].pop("prior_first_capture")
            else:
                raw=bodies["PENDING"]["payload"]["raw_book"]
                if kind=="wrong_raw_scope":raw["account"]="e"*64
                else:
                    raw["rows"][-1]["sll_buy_dvsn_cd"]="02";raw["rows_sha256"]=raw_rows_digest(tuple(raw["rows"]))
                    proof=bodies["PENDING"]["payload"]["native_kr_book_proof"]
                    proof["data"]["book_rows_sha256"]=raw["rows_sha256"];proof["digest"]=raw_rows_digest(proof["data"])
            previous=None
            with self.engine.begin() as c:
                for phase in ("ADMISSION","ACK","PENDING"):
                    b=bodies[phase];b["prior_digest"]=previous;previous=digest(b)
                    c.execute(src.table.update().where(src.table.c.phase==phase).values(body=dump(b),digest=previous))
            corrupted=self.source_snapshot()
            self.child("apply","RECEIPT_ONLY_HOLD")
            self.assertEqual(corrupted,self.source_snapshot())
            with self.engine.begin() as c:
                for phase,row in rows.items():c.execute(src.table.update().where(src.table.c.phase==phase).values(**row))
            self.assertEqual(before,self.source_snapshot())
        # Actual old terminal prior source durable row absent, despite new
        # prior full retained admission witness. Do not recreate it.
        oldtab=m.second.prior.cancel_source
        with self.engine.begin() as c:
            missing=dict(one(c,oldtab,attempt_id=ATTEMPT));c.execute(oldtab.delete().where(oldtab.c.attempt_id==ATTEMPT))
        corrupted=self.source_snapshot();self.child("apply","RECEIPT_ONLY_HOLD");self.assertEqual(corrupted,self.source_snapshot())
        with self.engine.begin() as c:c.execute(oldtab.insert().values(**missing))
        self.assertEqual(before,self.source_snapshot())
        # Actual original late previous attempt economic observation, while
        # own authentic receipt remains PENDING. Cold application must HOLD.
        with self.engine.begin() as c:
            action=dict(one(c,self.g.actions,action_key=e.identity.action_key));old=dict(one(c,self.g.attempts,attempt_id=SPEC.attempt))
            self.g.claims.record_observation(e.identity,attempt_id=SPEC.attempt,state="PARTIALLY_FILLED",
                cumulative_filled_qty=2,authoritative=True,_conn=c)
        corrupted=self.source_snapshot();self.child("apply","RECEIPT_ONLY_HOLD");self.assertEqual(corrupted,self.source_snapshot())
        with self.engine.begin() as c:
            c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**action))
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==SPEC.attempt).values(**old))
        self.assertEqual(before,self.source_snapshot())
        # Actual persisted zero app / paired evidence from a former split;
        # never qualify for native new INSERT1+1 in a new cold process.
        key=canonical_settlement_key(obs);eid=_evidence_id(obs)
        names=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
            "client_order_key","broker_trade_date","exchange","side","currency")
        scope={k:getattr(obs,k) for k in names}
        av=dict(**scope,settlement_key=key,requested_qty=2,applied_qty=0,applied_notional=Decimal(0),
            priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
        ev=dict(**scope,evidence_id=eid,settlement_key=key,broker_order_no=obs.broker_order_no,evidence_type=obs.evidence_type,
            evidence_digest=obs.evidence_digest,confirmed_cumulative_qty=2,execution_price=obs.execution_price,execution_qty=obs.execution_qty)
        with self.engine.begin() as c:c.execute(applications.insert().values(**av))
        corrupted=self.source_snapshot();self.child("apply","RECEIPT_ONLY_HOLD");self.assertEqual(corrupted,self.source_snapshot())
        with self.engine.begin() as c:c.execute(evidence.insert().values(**ev))
        corrupted=self.source_snapshot();self.child("apply","RECEIPT_ONLY_HOLD");self.assertEqual(corrupted,self.source_snapshot())
        with self.engine.begin() as c:
            c.execute(evidence.delete().where(evidence.c.evidence_id==eid));c.execute(applications.delete().where(applications.c.settlement_key==key))
        self.assertEqual(before,self.source_snapshot())
        # True fresh process original economic finalizer fault after APPLIED
        # and terminal raw sidecar insertion must roll back entire txn.
        f=self.child("fault","FAULT_ROLLBACK");self.assertTrue(f["fault_after_original_finalizer"])
        self.assertEqual(before,self.source_snapshot())
        # Exact whole scratch catalog before the true successful child.
        before_catalog=self.full_catalog_snapshot()
        applied=self.child("apply","APPLIED_ONCE")
        after_catalog=self.full_catalog_snapshot()
        exact_delta=self.assert_exact_positive_delta(before_catalog,after_catalog,e=e,src=src,rr=rr,key=key,eid=eid)
        self.assertEqual((4,"APPLIED",0,0,True),(applied["source_phases"],applied["current"]["receipt_state"],
            applied["current"]["holding"],applied["current"]["orderable"],applied["current"]["custody_uncertain"]))
        self.assertEqual((before_apps+1,before_evidence+1,4),(self.count(applications),self.count(evidence),self.count(src.table)))
        with self.engine.connect() as c:
            a=one(c,self.g.actions,action_key=e.identity.action_key);t=one(c,self.g.attempts,attempt_id=THIRD_SPEC.attempt)
            self.assertEqual((5,5,0,"SATISFIED",2,"FILLED"),(a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
                a["action_state"],t["cumulative_filled_qty"],t["attempt_state"]))
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",1,Decimal(26)),("SELL",2,Decimal(52)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        after=self.source_snapshot();replayed=self.child("replay","APPLIED_READ_ONLY_REPLAY")
        self.assertEqual(after,self.source_snapshot());self.assertEqual(after_catalog,self.full_catalog_snapshot())
        self.assertEqual((before_apps+1,before_evidence+1),(self.count(applications),self.count(evidence)))
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        # Native fill deliberately leaves custody uncertain until a separate
        # new original balance source; no such current source provided here.
        print("KR_TP1_THIRD_COLD_RECEIPT_RECOVERY",json.dumps(dict(negative_processes=7,
            old_missing_prior_source_hold=True,coherent_wrong_raw_held=True,late_old_claim_held=True,persisted_zero_pair_held=True,
            actual_original_finalizer_rollback=True,actual_independent_child_apply_once=True,actual_independent_child_applied_replay_no_mutation=True,
            original_stage_target=5,aggregate_filled=5,stored_holding=0,custody_uncertain=True,
            exact_additional_application=1,exact_additional_evidence=1,source_phases=4,
            whole_catalog_exact_positive_delta=exact_delta,all_prior_and_nonselected_rows_unchanged=True,
            historical_stop_source_flags="KNOWN_SYNTHETIC_ORIGINAL_ADAPTER_CONVENTION_NOT_NEW_CAPTURE_OR_AUTH",
            first_second_raw_retention="AT_NEW_THIRD_ADMISSION_ONLY",live_roster_empty=True,
            current_live_authority=False,independent_native_auth=False,order_authorized=False,stage_authorized=False,
            fake_posts_in_child=0,real_orders=0,old_source_not_reconstructed=True),sort_keys=True))
