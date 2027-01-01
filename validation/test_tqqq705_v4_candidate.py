"""Candidate narrowed #705 active joint proof, actual isolated native source.
No live transport, operating DB or authority. Original baseline stays separate."""
import copy,json,os,sys,unittest
from copy import deepcopy
from unittest.mock import patch
from trader.execution_state import SemanticActionIdentity
from trader.us.infinite.risk_adapter import effective_regime
from dataclasses import asdict,replace
from datetime import date,timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external transport/process")
sys.addaudithook(guard)
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,Status,PositionSnapshot,Action
from trader.us.infinite.strategy import evaluate
from trader.compact_core_v4.tqqq_protection import evaluate_tqqq_protection
from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,witness_digest,propose_tqqq_native_buy
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.decision_payload import decode
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
import test_tqqq_protection_hold_runtime as orig
import test_native_quote_runtime_bridge as source
import test_isolated_ws_supervisor as wire
import test_us_session_runtime as us
BASE=Path(os.environ["TQQQ_SCOPE_VECTOR_PATH"]);assert BASE.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
DATA=json.loads(BASE.read_text());assert DATA["synthetic"] and not DATA["order_authority"]
DAY=date(2026,12,28)
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,default=lambda y:y.isoformat() if isinstance(y,date) else str(y))
def unpack(row):
    a=copy.deepcopy(row["args"]);assert a["trading_date"]==str(DAY);a["trading_date"]=DAY
    a["config"]=InfiniteConfig(**a["config"]);s=a["state"]
    for k in ("cycle_start_date","cycle_complete_date","last_buy_date","last_exit_date"):
        s[k]=date.fromisoformat(s[k]) if s[k] is not None else None
    s["status"]=Status(s["status"]);a["state"]=InfiniteState(**s);a["position"]=PositionSnapshot(**a["position"])
    if a.get("trading_sessions") is not None:a["trading_sessions"]=frozenset(date.fromisoformat(d) for d in a["trading_sessions"])
    actual=evaluate(**copy.deepcopy(a));assert canonical(asdict(actual))==canonical(row["decision"]),(actual,row["decision"])
    assert canonical(asdict(a["state"]))==canonical(row["args"]["state"])
    a.pop("trading_date");a.setdefault("trading_sessions",None);a["authoritative_position"]=True;a["native_price_field"]="last"
    return a

class RiskOff705Candidate(source.BridgeFixture,unittest.TestCase):
    setUp=orig.TQQQProtectionHold.setUp
    tearDown=orig.TQQQProtectionHold.tearDown
    start=orig.TQQQProtectionHold.start
    reopen=orig.TQQQProtectionHold.reopen
    count=orig.TQQQProtectionHold.count
    event=orig.TQQQProtectionHold.event
    def prepare(self,*,siblings=False):
        # All temporary rows are in the actual disposable current V4 fixture.
        self.start(day=DAY);self.now=us.at(10,15,1,day=DAY)
        with self.engine.begin() as db:
            db.execute(self.g.binding.update().where(self.g.binding.c.market=="US",self.g.binding.c.account==self.account,
                self.g.binding.c.symbol=="TQQQ",self.g.binding.c.owner=="TQQQ_INFINITE",self.g.binding.c.lifecycle=="tqqq-life").values(lifecycle="owned"))
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ"),NativeSubscription("A","NASDAQ")] if siblings else [NativeSubscription("TQQQ","NASDAQ")])
        self.h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",29,29),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","owned",29),),broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(self.runtime._gate.allows_buy(self.us,infinite=True))
    def quote(self,price,claim=True,symbol="TQQQ"):
        p=Decimal(price);local=self.now-timedelta(seconds=1);kst=local.astimezone(ZoneInfo("Asia/Seoul"))
        raw=wire.trade(("HDFSCNT0","DNAS"+symbol));fields=raw.split("|",3)[3].split("^")
        fields[2]=local.strftime("%Y%m%d");fields[3]=local.strftime("%Y%m%d");fields[4]=local.strftime("%H%M%S")
        fields[5]=kst.strftime("%Y%m%d");fields[6]=kst.strftime("%H%M%S");fields[10]=str(p);fields[14]=str(p-Decimal(".005"));fields[15]=str(p+Decimal(".005"))
        frame="0|HDFSCNT0|1|"+"^".join(fields)
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        if claim:
            result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION if symbol=="TQQQ" else Lane.PB1_PROTECTION,term=1);self.assertEqual("CLAIMED",result.status)
            c=result.claim;self.assertEqual((ClockSource.NATIVE_EXCHANGE,local,self.now),(c.item.event.clock_source,c.item.event.source_at,c.item.event.observed_at));return c
    def witness(self,native):
        w=TQQQBuyWitness(self.us,native["config"],native["state"],native["position"],native["overlay"],
            native["pending_buy"],native["pending_sell"],Decimal(str(native["daily_filled_buy_notional"])),Decimal(0),Decimal(100),"cash","snap",self.now,"",True)
        return replace(w,native_source_digest=witness_digest(w))
    def run_native(self,c,native,witness=None,attempt="hold"):
        return self.runtime.reserve_tqqq_native_tp(c,native=native,holdings=self.h,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
            attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True,buy_witness=witness,max_cash_age=timedelta(seconds=20))
    def no_orders(self):
        self.assertEqual((0,0,0,0,0),(self.count(self.g.reservations),self.count(self.buy.reserved),self.count(self.g.actions),self.count(self.g.dispatch_journal),self.count(applications)))
    def prepare_block(self,*,siblings=False):
        self.prepare(siblings=siblings);native=unpack(DATA["block"]);claim=self.quote("51.0");w=self.witness(native)
        d=evaluate_tqqq_protection(claim.item,scope=self.us,**native)
        self.assertEqual((Action.BLOCK,"defense_risk_off_wait",0,0),(d.native_action,d.native_reason,d.native_qty,d.advisory_sell_qty))
        p=propose_tqqq_native_buy(claim.item,scope=self.us,now=self.now,holdings=self.h,witness=w,fee_buffer=Decimal(0),max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),native_price_field="last",verified_quote_owner=True)
        self.assertEqual(("TQQQ_NATIVE_BLOCK","BLOCK","defense_risk_off_wait",0,None),(p.status,p.native_action,p.native_reason,p.native_qty,p.proof))
        return claim,native,w
    def pending(self):
        e=self.runtime._inbox.events
        with self.engine.connect() as db:
            return db.execute(sa.select(e).where(e.c.symbol=="TQQQ",e.c.state=="PENDING")).mappings().one()
    def assert_no_order(self,claim):
        row=self.event(claim)
        self.assertEqual(("NO_ORDER","US_TQQQ_NATIVE_RISK_OFF_BLOCK_BOTH",None,None,None,None),
            (row["state"],row["no_order_reason"],row["token"],row["term"],row["coverage_proof"],row["coverage_digest"]))
        return row
    def assert_retained(self,claim,prior=None):
        row=self.event(claim);self.assertEqual(("CLAIMED",claim.token,claim.term),(row["state"],row["token"],row["term"]))
        self.assertIsNone(row["coverage_proof"]);self.assertIsNone(row["coverage_digest"])
        if prior is not None:self.assertEqual(dict(prior),dict(row))
    def finish_tp(self,c,attempt="sell"):
        tp=unpack(DATA["tp"]);out=self.run_native(c,tp,attempt=attempt)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
        permit=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(permit);fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([attempt],fake.requests)
        client=f"TQQQ_INF_V3:owned:{DAY.isoformat()}:TP1_DEFENSE";broker="000555"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ",attempt,client,broker,"SELL"))
        digests=[]
        for qty in (10,20,20):
            obs=us.receipt(out.identity,client,broker,"SELL",20,qty,"53.24")
            d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id=attempt,observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));digests.append(d)
        self.assertEqual(digests[1],digests[2]);self.assertNotEqual(digests[0],digests[1])
        with self.engine.connect() as db:
            app=db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional,applications.c.priced_qty,applications.c.last_evidence_id).where(applications.c.market=="US",applications.c.account_scope==self.account,applications.c.trading_epoch_id==self.us.epoch,applications.c.strategy_owner=="TQQQ_INFINITE",applications.c.position_cycle_id=="owned",applications.c.client_order_key==client,applications.c.broker_trade_date==DAY,applications.c.side=="SELL")).one()
            self.assertEqual((20,Decimal("1064.80"),20),tuple(app)[:3])
            ev=db.execute(sa.select(evidence.c.confirmed_cumulative_qty,evidence.c.evidence_id).where(evidence.c.account_scope==self.account,evidence.c.client_order_key==client).order_by(evidence.c.confirmed_cumulative_qty)).all()
            self.assertEqual([10,20],[v[0] for v in ev]);self.assertEqual(ev[-1][1],app.last_evidence_id)
            h=db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable,self.g.custody.c.uncertain).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).one()
            self.assertEqual((9,9,True),tuple(h))
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(2,self.count(evidence))
        return d,app
    def test_newer_native_tp_before_exact_old_cas_same_lane_once(self):
        held,native,w=self.prepare_block(siblings=True)
        # Native receive and exact durable NEW row during earlier evaluation
        # before old CAS, same source generation/current ACK. No claim bypass.
        self.now+=timedelta(seconds=1);self.quote("53.245",claim=False);pending=dict(self.pending())
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).status)
        # Independent healthy sibling actual wire quote and claim, not another
        # dedicated order. Keep its exact claim separate.
        sibling=self.quote("100",symbol="A");self.assertEqual("A",sibling.item.event.symbol)
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(held,native,w).status)
        self.assert_no_order(held);self.no_orders();self.assertEqual(pending,dict(self.pending()))
        self.assertEqual("CLAIMED",self.event(sibling)["state"])
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(held,native,w).status)
        result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1);self.assertEqual("CLAIMED",result.status)
        self.assertEqual(pending["identity"],result.claim.identity);self.assertEqual(Decimal("53.245"),result.claim.item.quote.last)
        self.assertEqual(held.item.event.generation,result.claim.item.event.generation)
        self.finish_tp(result.claim)
        print("TQQQ705_FIXED_NATIVE "+canonical(dict(old="NO_ORDER",new="SELL20",new_identity_preserved=True,old_coverage=False,fake=1,gross="1064.80",custody=9,duplicate=0,sibling_native_claim=True)))

    def test_active_stale_inside_window_unchanged(self):
        c,n,w=self.prepare_block();old=self.event(c)
        self.now+=timedelta(seconds=6)
        self.assertTrue(self.runtime._gate.allows_buy(self.us,infinite=True))
        self.assertEqual("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN",self.run_native(c,n,w).status)
        self.assert_retained(c,old);self.no_orders()

    def test_ordinary_generic_block_or_unproven_witness_never_retired(self):
        c,n,w=self.prepare_block();old=self.event(c)
        foreign=replace(w,scope=replace(self.us,account="foreign"));foreign=replace(foreign,native_source_digest=witness_digest(foreign))
        for bad in (None,foreign,replace(w,native_source_digest="0"*64),
                    replace(w,observed_at=self.now-timedelta(seconds=21))):
            self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,bad).status)
            self.assert_retained(c,old)
        # Force no strategy outcome: actual original evaluator must choose
        # its own generic entry-permission BLOCK under explicit false entry.
        changed=deepcopy(n);changed["entry_allowed"]=False
        d=evaluate_tqqq_protection(c.item,scope=self.us,**changed)
        self.assertEqual((Action.BLOCK,"tqqq_effective_regime_entry_block"),(d.native_action,d.native_reason))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,changed,w).status)
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(replace(c,token="forged"),n,w).status)
        self.assert_retained(c,old);self.no_orders()

    def test_cash_custody_and_current_scope_mutation_under_lock(self):
        c,n,w=self.prepare_block();old=self.event(c)
        cash=self.buy.cash;where=sa.and_(cash.c.market=="US",cash.c.account==self.account)
        with self.engine.begin() as db:db.execute(cash.update().where(where).values(uncertain=True))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(cash.update().where(where).values(uncertain=False))
        inv=self.g.custody;where=sa.and_(inv.c.market=="US",inv.c.account==self.account,inv.c.symbol=="TQQQ")
        with self.engine.begin() as db:db.execute(inv.update().where(where).values(uncertain=True))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(inv.update().where(where).values(uncertain=False))
        original=self.g._locked
        def locked(*args,**kwargs):
            result=original(*args,**kwargs)
            if args[1] is self.g.custody:n["overlay"]["hard_system_failure"]=True
            return result
        with patch.object(self.g,"_locked",side_effect=locked):
            self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        n["overlay"].pop("hard_system_failure")
        self.assert_retained(c,old);self.no_orders()
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_no_order(c)

    def test_current_old_ack_revoked_before_final_no_order(self):
        c,n,w=self.prepare_block();old=self.event(c);original=self.g._locked
        def locked(*args,**kwargs):
            result=original(*args,**kwargs)
            if args[1] is self.g.custody:self.assertTrue(self.gate.revoke_subscription(self.s.owner,"TQQQ"))
            return result
        with patch.object(self.g,"_locked",side_effect=locked):
            self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old);self.no_orders()

    def test_owner_replacement_and_old_generation_never_retire(self):
        c,n,w=self.prepare_block();old=self.event(c)
        self.assertTrue(self.s.stop());self.runtime=self.reopen()
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        self.now+=timedelta(seconds=1);self.quote("53.245",claim=False)
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old);self.no_orders()

    def test_pending_receipt_terminal_orphan_and_foreign_ack_no_shortcut(self):
        c,n,w=self.prepare_block();old=self.event(c)
        g=self.g
        with self.engine.begin() as db:
            db.execute(g.receipts.insert().values(market="US",account=self.account,symbol="TQQQ",attempt_id="orphan",digest="f"*64,body={},state="PENDING"))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(g.receipts.update().where(g.receipts.c.digest=="f"*64).values(state="APPLIED"))
        # APPLIED without linked exact actor is still not a no-pending proof.
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(g.receipts.delete().where(g.receipts.c.digest=="f"*64))
        ack=dict(attempt_id="orphan-ack",market="US",account=self.account,symbol="TQQQ",side="SELL",trade_date=DAY,exchange="NASD",broker_order_no="000559",client_key="orphan-key",proof_digest="b"*64)
        with self.engine.begin() as db:db.execute(g.ack_bindings.insert().values(**ack))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(g.ack_bindings.update().where(g.ack_bindings.c.attempt_id=="orphan-ack").values(account="foreign"))
        self.assert_retained(c,old);self.no_orders()
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_no_order(c)
        with self.engine.connect() as db:
            self.assertEqual(ack|{"account":"foreign","native_receipt_digest":None,"native_received_at":None},dict(db.execute(sa.select(g.ack_bindings)).mappings().one()))

    def test_orphan_attempt_and_claim_linked_outcome_never_retire(self):
        c,n,w=self.prepare_block();old=self.event(c);g=self.g
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","owned","BUY:TQQQ_UNIT",DAY)
        self.assertTrue(g.claims.acquire(ident,attempt_id="orphan",requested_qty=1,client_order_key="orphan-key",fresh_validation=True).acquired)
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        with self.engine.begin() as db:db.execute(g.actions.update().where(g.actions.c.action_key==ident.action_key).values(action_state="SATISFIED",active_attempt_id=None))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        with self.engine.begin() as db:
            db.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="orphan"));db.execute(g.actions.delete().where(g.actions.c.action_key==ident.action_key))
            t=self.runtime._sell.outcomes
            db.execute(t.insert().values(identity=c.identity,digest="a"*64,action_key="b"*64,attempt_id="orphan-link",client_key="orphan-link",qty=1))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        with self.engine.begin() as db:db.execute(t.delete().where(t.c.identity==c.identity))
        self.no_orders();self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status);self.assert_no_order(c)

    def test_terminal_action_with_orphan_reservation_and_possible_send_stays_retained(self):
        c,n,w=self.prepare_block();old=self.event(c);g=self.g
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","owned","BUY:TQQQ_UNIT",DAY)
        self.assertTrue(g.claims.acquire(ident,attempt_id="bad-journal",requested_qty=1,client_order_key="bad-journal-key",fresh_validation=True).acquired)
        with self.engine.begin() as db:
            db.execute(g.actions.update().where(g.actions.c.action_key==ident.action_key).values(action_state="SATISFIED",active_attempt_id=None,cumulative_filled_qty=1,remaining_target_qty=0))
            db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="bad-journal").values(attempt_state="FILLED",authoritative=True,cumulative_filled_qty=1))
        # Before any physical reservation/receipt/ACK/journal/economics:
        # a coherent terminal enum and quantity do not prove native history.
        if os.getenv("TQQQ705_REVERSE_BEFORE")=="1":
            self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
            self.assert_no_order(c)
            for table in (g.reservations,self.buy.reserved,g.receipts,g.ack_bindings,g.dispatch_journal,applications,evidence):
                self.assertEqual(0,self.count(table))
            print("TQQQ705_PRIOR_FALSE_REVERSE "+canonical(dict(orphan_filled=True,physical_links=0,false_no_order=True)))
            return
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        # Unproved terminal zero/cancel/no-send states are not reinterpreted
        # as a positive or independently verified no-pending certificate.
        with self.engine.begin() as db:
            db.execute(g.actions.update().where(g.actions.c.action_key==ident.action_key).values(action_state="SUPERSEDED",cumulative_filled_qty=0,remaining_target_qty=1))
            db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="bad-journal").values(attempt_state="ABANDONED_PRE_SUBMIT",cumulative_filled_qty=0))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        with self.engine.begin() as db:
            db.execute(g.actions.update().where(g.actions.c.action_key==ident.action_key).values(action_state="SATISFIED",cumulative_filled_qty=1,remaining_target_qty=0))
            db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="bad-journal").values(attempt_state="FILLED",cumulative_filled_qty=1))
            db.execute(g.dispatch_journal.insert().values(attempt_id="bad-journal",token_digest="c"*64,action_key=ident.action_key,writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND"))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        with self.engine.begin() as db:
            db.execute(g.dispatch_journal.delete().where(g.dispatch_journal.c.attempt_id=="bad-journal"))
            db.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="bad-journal"));db.execute(g.actions.delete().where(g.actions.c.action_key==ident.action_key))
            db.execute(g.reservations.insert().values(attempt_id="bad-res",market="US",account=self.account,symbol="TQQQ",action_key="d"*64,writer_term=1,client_key="bad-res-key",requested=1,filled=1,terminal=True))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status)
        self.assert_retained(c,old)
        with self.engine.begin() as db:db.execute(g.reservations.delete().where(g.reservations.c.attempt_id=="bad-res"))
        self.no_orders();self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.run_native(c,n,w).status);self.assert_no_order(c)

import test_tqqq_native_buy_runtime as buy_fixture
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
class SettledNativeRiskOff(source.BridgeFixture,unittest.TestCase):
    setUp=buy_fixture.TQQQRuntime.setUp;tearDown=buy_fixture.TQQQRuntime.tearDown
    start=buy_fixture.TQQQRuntime.start;reopen=buy_fixture.TQQQRuntime.reopen
    count=buy_fixture.TQQQRuntime.count;init=buy_fixture.TQQQRuntime.init
    reserve=buy_fixture.TQQQRuntime.reserve;arm_inputs=buy_fixture.TQQQRuntime.arm_inputs
    quote=RiskOff705Candidate.quote;event=RiskOff705Candidate.event
    def test_real_previous_native_buy_full_cash_and_balance_history_not_blocked(self):
        self.init(available="1000");c=self.quote("53");self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(c).status)
        arm=self.arm_inputs();ident=arm["identity"];p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True));self.assertEqual(["tq"],fake.requests)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:BUY";broker="000123"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        for q in (2,4):
            obs=us.receipt(ident,client,broker,"BUY",4,q,"52.95")
            d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        full_digest=d
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        balance=TQQQBalanceWitness(self.us,"tqqq-life","snap","snap2",custody["revision"],33,33,Decimal("53.87"),"",True)
        balance=replace(balance,source_digest=balance_digest(balance))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=balance,writer_term=1))
        cashproof=TerminalBuyCashProof("cash","cash2",cash["revision"],1,broker,"NASD","USD",Decimal("211.8"),Decimal(".05"),Decimal("788.15"),"fixture-native-cash",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=cashproof))
        with self.engine.connect() as db:retained=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        prior_overlay=deepcopy(self.w.overlay);self.assertTrue(self.s.stop())
        self.us=Scope("US",self.us.account,date(2026,12,24),self.us.epoch);self.now=us.at(10,15,1,day=self.us.trading_date)
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        raw=deepcopy(retained["state"]);raw["status"]=Status(raw["status"])
        for k in ("cycle_start_date","cycle_complete_date","last_buy_date","last_exit_date"):
            if raw[k] is not None:raw[k]=date.fromisoformat(raw[k])
        for k in ("core_filled_notional","reserve_filled_notional"):raw[k]=float(raw[k])
        state=InfiniteState(**raw)
        pos=PositionSnapshot(33,33,53.87,54,"NASDAQ")
        regime,mult,reserve,entry,_=effective_regime(prior_overlay)
        native=dict(config=InfiniteConfig(),state=state,position=pos,authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.,overlay=prior_overlay,trading_sessions=None,entry_allowed=entry,buy_multiplier=mult,regime_reserve_permission=reserve,effective_regime_name=regime,native_price_field="last")
        w=TQQQBuyWitness(self.us,native["config"],state,pos,prior_overlay,False,False,Decimal(0),Decimal(0),Decimal("788.15"),"cash2","snap2",self.now,"",True)
        w=replace(w,native_source_digest=witness_digest(w))
        h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",33,33),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",33),),broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        c=self.quote("54");d=evaluate_tqqq_protection(c.item,scope=self.us,**native)
        self.assertEqual((Action.BLOCK,"defense_risk_off_wait",0),(d.native_action,d.native_reason,d.native_qty))
        tables=(self.g.actions,self.g.attempts,self.buy.reserved,self.g.ack_bindings,self.g.dispatch_journal,self.g.receipts,self.buy.tqqq_cycle_state,self.buy.cash,self.g.custody,applications,evidence)
        def snapshot():
            with self.engine.connect() as db:return [list(map(dict,db.execute(sa.select(t).order_by(*list(t.primary_key.columns))).mappings())) for t in tables]
        before=snapshot();old_event=dict(self.event(c))
        def attempt():
            return self.runtime.reserve_tqqq_native_tp(c,native=native,holdings=h,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
                attempt_id="next-day-risk-off",writer_term=1,custody_snapshot_id="snap2",verified_fresh_custody=True,buy_witness=w,max_cash_age=timedelta(seconds=20)).status
        def denied():
            self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",attempt())
            self.assertEqual(old_event,dict(self.event(c)))
        if os.getenv("TQQQ705_HISTORY_LOAD")=="1":
            import time
            calls=[]
            def track(conn,cursor,sql,params,context,executemany):calls.append(sql.strip().split(None,1)[0].upper())
            sa.event.listen(self.engine,"before_cursor_execute",track)
            started=time.perf_counter_ns()
            try:result=attempt()
            finally:
                duration=(time.perf_counter_ns()-started)/1e6
                sa.event.remove(self.engine,"before_cursor_execute",track)
            arm=os.environ["TQQQ_ARM"];self.assertIn(arm,("old","candidate"))
            self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED" if arm=="candidate" else "TQQQ_PROTECTION_NOT_TRIGGERED",result)
            self.assertEqual("NO_ORDER" if arm=="candidate" else "CLAIMED",self.event(c)["state"])
            if arm=="old":self.assertEqual(old_event,dict(self.event(c)))
            else:self.assertIsNone(self.event(c)["coverage_proof"])
            self.assertEqual(before,snapshot())
            self.assertEqual((1,2,2),(self.count(self.buy.reserved),self.count(self.g.receipts),self.count(evidence)))
            print("TQQQ705_HISTORY_LOAD "+canonical(dict(arm=arm,pair=int(os.environ["TQQQ_PAIR"]),prior_buy=4,prior_receipts=2,
                holding=33,elapsed_ms=duration,sql=len(calls),status=result,new_orders=0,economics_unchanged=True)),flush=True)
            return
        g=self.g;rec=g.receipts
        extra=dict(market="US",account=self.account,symbol="TQQQ",attempt_id="tq",digest="e"*64,body={},state="APPLIED")
        with self.engine.begin() as db:db.execute(rec.insert().values(**extra))
        if os.getenv("TQQQ705_HISTORY_BEFORE")=="1":
            self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",attempt())
            self.assertEqual(("NO_ORDER","US_TQQQ_NATIVE_RISK_OFF_BLOCK_BOTH"),(self.event(c)["state"],self.event(c)["no_order_reason"]))
            self.assertEqual(1,self.count(self.buy.reserved))
            print("TQQQ705_PRIOR_FALSE_HISTORY "+canonical(dict(extra_malformed_same_attempt=True,false_no_order=True,previous_buy=4,new_orders=0)))
            return
        denied()
        with self.engine.begin() as db:db.execute(rec.delete().where(rec.c.digest==extra["digest"]))
        self.assertEqual(before,snapshot())
        # Genuine original retained receipt, then coherent wrong-scope or
        # amount/digest contradiction. No replacement economics or repair.
        with self.engine.connect() as db:
            original=dict(db.execute(sa.select(rec).where(rec.c.attempt_id=="tq",rec.c.digest==full_digest)).mappings().one())
        badbody=deepcopy(original["body"]);badbody["observation"]["execution_price"]="53.01"
        with self.engine.begin() as db:db.execute(rec.update().where(rec.c.digest==full_digest).values(body=badbody))
        denied()
        with self.engine.begin() as db:db.execute(rec.update().where(rec.c.digest==full_digest).values(body=original["body"]))
        from trader.compact_core_v4.settlement_inbox import _digest
        badbody=deepcopy(original["body"]);badbody["observation"]["account_scope"]="foreign"
        new_digest=_digest(badbody)
        with self.engine.begin() as db:db.execute(rec.insert().values(**(original|{"digest":new_digest,"body":badbody})))
        denied()
        with self.engine.begin() as db:db.execute(rec.delete().where(rec.c.digest==new_digest))
        self.assertEqual(before,snapshot())
        mutations=(
            (g.actions,g.actions.c.action_key==ident.action_key,{"cumulative_filled_qty":3}),
            (g.attempts,g.attempts.c.attempt_id=="tq",{"cumulative_filled_qty":3}),
            (self.buy.reserved,self.buy.reserved.c.attempt_id=="tq",{"filled_qty":3}),
            (g.dispatch_journal,g.dispatch_journal.c.attempt_id=="tq",{"status":"FAKE_UNPROVEN"}),
            (g.dispatch_journal,g.dispatch_journal.c.attempt_id=="tq",{"snapshot_id":"wrong"}),
            (applications,applications.c.client_order_key==client,{"applied_notional":Decimal("212.80")}),
            (evidence,sa.and_(evidence.c.client_order_key==client,evidence.c.confirmed_cumulative_qty==4),{"execution_price":Decimal("53.01")}),
        )
        for table,where,fields in mutations:
            with self.engine.begin() as db:
                saved=dict(db.execute(sa.select(table).where(where)).mappings().one());db.execute(table.update().where(where).values(**fields))
            denied()
            with self.engine.begin() as db:db.execute(table.update().where(where).values(**{k:saved[k] for k in fields}))
            self.assertEqual(before,snapshot())
        # A genuinely unrelated physical account is not our retained actor.
        with self.engine.begin() as db:db.execute(rec.insert().values(**(extra|{"account":"foreign","attempt_id":"foreign"})))
        before_foreign=snapshot()
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",attempt())
        self.assertEqual(("NO_ORDER","US_TQQQ_NATIVE_RISK_OFF_BLOCK_BOTH",None),(self.event(c)["state"],self.event(c)["no_order_reason"],self.event(c)["coverage_proof"]))
        self.assertEqual(before_foreign,snapshot())
        print("TQQQ705_VALID_HISTORY "+canonical(dict(previous_buy=4,holding=33,prior_cash_released=True,current="NO_ORDER",unchanged_all_economic_state=True,new_orders=0,corruptions_denied=10,foreign_unchanged=True)))

if __name__=="__main__":unittest.main(verbosity=2)
