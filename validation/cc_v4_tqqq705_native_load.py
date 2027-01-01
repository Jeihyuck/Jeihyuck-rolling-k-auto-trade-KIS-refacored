"""Exact paired native-shaped TQQQ705 load with a common old success path.
The active joint block is not functionally equivalent in the old source:
its old retained claim is intentionally never cleared to manufacture a TP.
No real orders or external source.
"""
import math,os,statistics,time
import sqlalchemy as sa
from dataclasses import replace
from decimal import Decimal
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
import test_us_pb1_hold_runtime as pb1
import test_tqqq705_v4_candidate as f

class Load(f.RiskOff705Candidate):
    def setup_load(self,n,kind):
        self.start(day=f.DAY)
        self.now=f.us.at(10,15,1,day=f.DAY) if kind=="block" else f.us.at(12,40,1,day=f.DAY)
        self.symbols=("A",)+tuple("SX"+chr(65+i) for i in range(n-1))
        self.work=replace(self.work,pb1_holdings=frozenset(self.symbols))
        # Actual original setup owns A. Other test-only physical rows enter the
        # same current immutable workset before the new runtime is constructed.
        with self.engine.begin() as db:
            # Generic gateway fixture seeds intentionally ambiguous A
            # ownership for unrelated KR/US competition tests. In this new
            # pre-admission US native fixture, assert its exact identities
            # and absence of all authority/economic rows; retain one actual
            # intended current binding. No live lifecycle is removed.
            b=self.g.binding;scope=sa.and_(b.c.market=="US",b.c.account==self.account,b.c.symbol=="A",b.c.epoch==self.us.epoch)
            self.assertCountEqual([("PB1","life1"),("KR_INFINITE","life2"),("TQQQ_INFINITE","life4"),("US_STANDARD","newA"),("US_STANDARD","cycle")],
                [tuple(row) for row in db.execute(sa.select(b.c.owner,b.c.lifecycle).where(scope))])
            for table in (self.g.actions,self.g.attempts,self.g.reservations,self.buy.reserved,self.g.ack_bindings,self.g.receipts,self.g.dispatch_journal,f.applications,f.evidence):
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one())
            for owner,life in (("PB1","life1"),("KR_INFINITE","life2"),("TQQQ_INFINITE","life4"),("US_STANDARD","newA")):
                self.assertEqual(1,db.execute(b.delete().where(scope,b.c.owner==owner,b.c.lifecycle==life)).rowcount)
            self.assertEqual(1,db.execute(b.update().where(scope,b.c.owner=="US_STANDARD",b.c.lifecycle=="cycle").values(lifecycle="cycle-A")).rowcount)
            self.assertEqual([("US_STANDARD","cycle-A")],[tuple(x) for x in db.execute(sa.select(b.c.owner,b.c.lifecycle).where(scope))])
            for sym in self.symbols[1:]:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=sym,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="cycle-"+sym,symbol=sym))
            if kind=="block":
                db.execute(self.g.binding.update().where(self.g.binding.c.market=="US",self.g.binding.c.account==self.account,
                    self.g.binding.c.symbol=="TQQQ",self.g.binding.c.owner=="TQQQ_INFINITE").values(lifecycle="owned"))
        # Replace fixture-only pre-admission lane initialization. No event or
        # prior claim exists and no operating membership is modified.
        inbox=self.runtime._inbox;key=inbox.key(self.us,f.Lane.PB1_PROTECTION)
        with self.engine.begin() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(inbox.events)).scalar_one())
            db.execute(inbox.symbols.delete().where(inbox.symbols.c.lane_key==key))
            self.assertEqual(1,db.execute(inbox.lanes.delete().where(inbox.lanes.c.key==key)).rowcount)
        self.runtime=self.reopen()
        self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.wire_start(self.runtime,[f.NativeSubscription(sym,"NASDAQ") for sym in (*self.symbols,"TQQQ")])
        self.hp=f.verify_holdings(scope=self.us,broker_rows=tuple(f.BrokerHolding(self.us,sym,10,10) for sym in self.symbols),
            ledger_rows=tuple(f.OwnershipWitness(self.us,sym,"US_STANDARD","cycle-"+sym,10) for sym in self.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.h=f.verify_holdings(scope=self.us,broker_rows=(f.BrokerHolding(self.us,"TQQQ",29,29),),
            ledger_rows=(f.OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","owned" if kind=="block" else "tqqq-life",29),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        calls=[]
        def get(scope):
            calls.append(scope)
            return witness(scope,self.account,self.now,tuple(CustodyRow(s,10,10) for s in self.symbols)+(CustodyRow("TQQQ",29,29),))
        balances=self.runtime.refresh_pb1_balance_source(read_balance=get)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",balances.source_status)
        self.assertEqual(1,len(calls));self.snapshots=dict(balances.snapshots);self.assertEqual(set(self.symbols),set(self.snapshots))
        if kind=="common":
            self.state=f.InfiniteState(cycle_id="tqqq-life",status=f.Status.ACTIVE,anchor_price=59.355,
                core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})

    def operate(self,n,kind,arm):
        statements=[]
        def count(conn,cursor,sql,params,context,executemany):statements.append(sql.strip().split(None,1)[0].upper())
        sa.event.listen(self.engine,"before_cursor_execute",count)
        start=time.perf_counter_ns()
        try:
            if kind=="block":
                native=f.unpack(f.DATA["block"]);c=self.quote("51.0");w=self.witness(native)
            else:c=self.quote("50.70")
            ds=len(statements);t=time.perf_counter_ns()
            if kind=="block":
                out=self.run_native(c,native,w)
                self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED" if arm=="candidate" else "TQQQ_PROTECTION_NOT_TRIGGERED",out.status)
            else:
                out=f.orig.TQQQProtectionHold.reserve(self,c,"50.70")
                self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",out.status)
            dedicated_ms=(time.perf_counter_ns()-t)/1e6;dedicated_sql=len(statements)-ds
            self.assertEqual("CLAIMED" if kind=="block" and arm=="old" else "NO_ORDER",self.event(c)["state"])
            ds=len(statements);t=time.perf_counter_ns()
            for sym in self.symbols:
                held=self.quote("100",symbol=sym)
                # Original pure synthetic policy helper embeds an irrelevant
                # Dec24 dummy quote. Invoke it in its exact declared date,
                # discard that dummy event (never routed/relabelled), and
                # bind only the fixture's timeless policy/position fields to
                # the actual independently received Dec28 native quote and
                # exact current synthetic held scope.
                template_scope=replace(self.us,trading_date=f.date(2026,12,24))
                unused,args=pb1.fixture(template_scope,mark=100,symbol=sym,cycle="cycle-"+sym)
                self.assertEqual(template_scope,unused.event.scope)
                self.assertEqual((self.us.epoch,"cycle-"+sym,sym),(args["position"]["trading_epoch_id"],args["position"]["position_cycle_id"],args["position"]["symbol"]))
                args["evidence"]=dict(args["evidence"],scope=self.us);args["holdings"]=self.hp;args.pop("now")
                self.assertEqual(self.us,held.item.event.scope)
                risk=dict(scope=self.us,symbol=sym,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
                runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                    partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.runtime.complete_pb1_hold(held,**args,risk_witness=risk,
                    runner_evidence=runner,custody_snapshot_id=self.snapshots[sym]))
            siblings_ms=(time.perf_counter_ns()-t)/1e6;siblings_sql=len(statements)-ds
            # Old active BLOCK is deliberately retained. New candidate and
            # common successful old/new path evaluate fresh TP after prior HOLD.
            self.now+=f.timedelta(seconds=1);self.quote("53.245",claim=False)
            q=self.bridge.claim_protection(f.Lane.INFINITE_PROTECTION,term=1)
            if kind=="block" and arm=="old":
                self.assertEqual("EMPTY_OR_BUSY",q.status)
            else:self.assertEqual("CLAIMED",q.status)
            wave_ms=(time.perf_counter_ns()-start)/1e6;wave_sql=len(statements)
            tp_ms=None;tp_sql=None;fake_count=0;gross="0"
            if q.status=="CLAIMED":
                ds=len(statements);t=time.perf_counter_ns()
                if kind=="block":self.finish_tp(q.claim);gross="1064.80"
                else:
                    out=f.orig.TQQQProtectionHold.reserve(self,q.claim,"53.245",attempt="sell")
                    self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
                    from trader.compact_core_v4.preio_fence import FakeTransport
                    permit=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id="sell",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
                    self.assertIsNotNone(permit);fake=FakeTransport("lost_ack")
                    self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True));self.assertEqual(["sell"],fake.requests)
                    client=f"TQQQ_INF_V3:tqqq-life:{f.DAY.isoformat()}:TP1_DEFENSE";broker="000555"
                    self.assertEqual("ACK_BOUND_NO_DISPATCH",f.us.ack(self.runtime,out.identity,"TQQQ","sell",client,broker,"SELL"))
                    digests=[]
                    for qty in (10,20,20):
                        obs=f.us.receipt(out.identity,client,broker,"SELL",20,qty,"53.24")
                        d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id="sell",observation=obs,authoritative_fill=True)
                        self.assertEqual("APPLIED",self.runtime.receipts.drain(d));digests.append(d)
                    self.assertEqual(digests[1],digests[2]);self.assertNotEqual(digests[0],digests[1])
                    with self.engine.connect() as db:
                        app=db.execute(sa.select(f.applications.c.applied_qty,f.applications.c.applied_notional,f.applications.c.priced_qty)).one()
                        self.assertEqual((20,Decimal("1064.80"),20),tuple(app))
                        self.assertEqual([10,20],sorted(db.execute(sa.select(f.evidence.c.confirmed_cumulative_qty)).scalars()))
                        self.assertEqual((9,9,True),tuple(db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable,self.g.custody.c.uncertain).where(self.g.custody.c.symbol=="TQQQ")).one()))
                    gross="1064.80"
                fake_count=1;tp_ms=(time.perf_counter_ns()-t)/1e6;tp_sql=len(statements)-ds
            whole_ms=(time.perf_counter_ns()-start)/1e6
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(fake_count,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(fake_count,self.count(f.applications))
        with self.engine.connect() as db:
            self.assertEqual(n,db.execute(sa.select(sa.func.count()).select_from(self.runtime._inbox.events).where(self.runtime._inbox.events.c.symbol.in_(self.symbols),self.runtime._inbox.events.c.state=="NO_ORDER")).scalar_one())
            self.assertEqual([10]*n,sorted(db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol.in_(self.symbols))).scalars()))
        return dict(holdings=n,kind=kind,arm=arm,dedicated_ms=dedicated_ms,dedicated_sql=dedicated_sql,siblings_ms=siblings_ms,siblings_sql=siblings_sql,
            wave_ms=wave_ms,wave_sql=wave_sql,tp_ms=tp_ms,tp_sql=tp_sql,whole_ms=whole_ms,fake=fake_count,gross=gross,duplicate=0)

if __name__=="__main__":
    n=int(os.environ["TQQQ_LOAD"]);arm=os.environ["TQQQ_ARM"];index=int(os.environ["TQQQ_PAIR"])
    assert n in (5,10,15) and arm in ("old","candidate") and index in range(6)
    for kind in ("block","common"):
        t=Load();t.setUp()
        try:
            t.setup_load(n,kind);result=t.operate(n,kind,arm)
            print("TQQQ705_LOAD "+f.canonical(result|{"pair":index}),flush=True)
        finally:t.tearDown()
