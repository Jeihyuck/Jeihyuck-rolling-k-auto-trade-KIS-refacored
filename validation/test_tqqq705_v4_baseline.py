"""Current exact compact-core isolated native TQQQ #705 parity baseline.
No product edits, no forced claim release, all broker effects fake."""
import copy,json,os,sys,unittest
from dataclasses import asdict,replace
from datetime import date,timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"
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

class RiskOff705(source.BridgeFixture,unittest.TestCase):
    setUp=orig.TQQQProtectionHold.setUp
    tearDown=orig.TQQQProtectionHold.tearDown
    start=orig.TQQQProtectionHold.start
    reopen=orig.TQQQProtectionHold.reopen
    count=orig.TQQQProtectionHold.count
    event=orig.TQQQProtectionHold.event
    def prepare(self):
        # All temporary rows are in the actual disposable current V4 fixture.
        self.start(day=DAY);self.now=us.at(10,15,1,day=DAY)
        with self.engine.begin() as db:
            db.execute(self.g.binding.update().where(self.g.binding.c.market=="US",self.g.binding.c.account==self.account,
                self.g.binding.c.symbol=="TQQQ",self.g.binding.c.owner=="TQQQ_INFINITE",self.g.binding.c.lifecycle=="tqqq-life").values(lifecycle="owned"))
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")])
        self.h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",29,29),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","owned",29),),broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(self.runtime._gate.allows_buy(self.us,infinite=True))
    def quote(self,price,claim=True):
        p=Decimal(price);local=self.now-timedelta(seconds=1);kst=local.astimezone(ZoneInfo("Asia/Seoul"))
        raw=wire.trade(("HDFSCNT0","DNASTQQQ"));fields=raw.split("|",3)[3].split("^")
        fields[2]=local.strftime("%Y%m%d");fields[3]=local.strftime("%Y%m%d");fields[4]=local.strftime("%H%M%S")
        fields[5]=kst.strftime("%Y%m%d");fields[6]=kst.strftime("%H%M%S");fields[10]=str(p);fields[14]=str(p-Decimal(".005"));fields[15]=str(p+Decimal(".005"))
        frame="0|HDFSCNT0|1|"+"^".join(fields)
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one("TQQQ"))
        if claim:
            result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1);self.assertEqual("CLAIMED",result.status)
            c=result.claim;self.assertEqual((ClockSource.NATIVE_EXCHANGE,local,self.now),(c.item.event.clock_source,c.item.event.source_at,c.item.event.observed_at));return c
    def witness(self,native):
        w=TQQQBuyWitness(self.us,native["config"],native["state"],native["position"],native["overlay"],
            native["pending_buy"],native["pending_sell"],Decimal(str(native["daily_filled_buy_notional"])),Decimal(0),Decimal(100),"cash","snap",self.now,"",True)
        return replace(w,native_source_digest=witness_digest(w))
    def run_native(self,c,native,witness=None,attempt="hold"):
        return self.runtime.reserve_tqqq_native_tp(c,native=native,holdings=self.h,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
            attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True,buy_witness=witness,max_cash_age=timedelta(seconds=20))
    def test_actual_risk_off_block_strands_next_positive_tp(self):
        self.prepare();block=unpack(DATA["block"]);held=self.quote("51.0");w=self.witness(block)
        d=evaluate_tqqq_protection(held.item,scope=self.us,**block)
        self.assertEqual((Action.BLOCK,"defense_risk_off_wait",0,0),(d.native_action,d.native_reason,d.native_qty,d.advisory_sell_qty))
        proposal=propose_tqqq_native_buy(held.item,scope=self.us,now=self.now,holdings=self.h,witness=w,fee_buffer=Decimal(0),max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),native_price_field="last",verified_quote_owner=True)
        self.assertEqual(("TQQQ_NATIVE_BLOCK","BLOCK","defense_risk_off_wait",0,None),(proposal.status,proposal.native_action,proposal.native_reason,proposal.native_qty,proposal.proof))
        out=self.run_native(held,block,w);self.assertEqual("TQQQ_PROTECTION_NOT_TRIGGERED",out.status)
        old=self.event(held);self.assertEqual(("CLAIMED",held.token,held.term),(old["state"],old["token"],old["term"]))
        self.assertEqual((0,0,0,0),(self.count(self.g.reservations),self.count(self.buy.reserved),self.count(self.g.actions),self.count(applications)))
        self.now+=timedelta(seconds=1);self.quote("53.245",claim=False)
        result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1);self.assertEqual("EMPTY_OR_BUSY",result.status)
        e=self.runtime._inbox.events
        with self.engine.connect() as db:
            pending=db.execute(sa.select(e).where(e.c.symbol=="TQQQ",e.c.state=="PENDING")).mappings().one()
        item=decode(pending["payload"],pending["digest"])
        tp=unpack(DATA["tp"]);later=evaluate_tqqq_protection(item,scope=self.us,**tp)
        self.assertEqual((Action.SELL,"TAKE_PROFIT_TP1_DEFENSE",20,20),(later.native_action,later.native_reason,later.native_qty,later.advisory_sell_qty))
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,item.event.clock_source)
        self.assertEqual(dict(old),dict(self.event(held)))
        self.assertEqual((0,0,0,0),(self.count(self.g.reservations),self.count(self.buy.reserved),self.count(self.g.actions),self.count(applications)))
        print("TQQQ705_V4_STRANDED "+canonical(dict(native_block=d.native_reason,buy_block=proposal.native_reason,recorded_status=out.status,old_claim="CLAIMED",next_claim=result.status,next_native_tp=20,qty=29,average=50.691,cycle="owned",orders=0)))
    def test_same_positive_input_fresh_lane_reserves_dispatches_once(self):
        self.prepare();tp=unpack(DATA["tp"]);c=self.quote("53.245")
        out=self.run_native(c,tp,attempt="sell");self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
        permit=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id="sell",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(permit);fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["sell"],fake.requests)
        self.assertNotEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["sell"],fake.requests)
        client=f"TQQQ_INF_V3:owned:{DAY.isoformat()}:TP1_DEFENSE";broker="000555"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","sell",client,broker,"SELL"))
        digests=[]
        for qty in (10,20,20):
            obs=us.receipt(out.identity,client,broker,"SELL",20,qty,"53.24")
            d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id="sell",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));digests.append(d)
        self.assertEqual(digests[1],digests[2]);self.assertNotEqual(digests[0],digests[1])
        with self.engine.connect() as db:
            app=db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional).where(applications.c.market=="US",applications.c.account_scope==self.account,applications.c.trading_epoch_id==self.us.epoch,applications.c.strategy_owner=="TQQQ_INFINITE",applications.c.position_cycle_id=="owned",applications.c.client_order_key==client,applications.c.broker_trade_date==DAY,applications.c.side=="SELL")).one()
            self.assertEqual((20,Decimal("1064.80")),tuple(app))
            h=db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable,self.g.custody.c.uncertain).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).one()
            self.assertEqual(9,h.holding);self.assertTrue(h.uncertain);self.assertTrue(0<=h.orderable<=9)
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(2,self.count(evidence))
        print("TQQQ705_V4_POSITIVE "+canonical(dict(native_tp=20,fake_requests=len(fake.requests),applied_qty=20,gross="1064.80",custody=9,orderable=h.orderable,custody_uncertain=h.uncertain,duplicate=0,cycle="owned")))
if __name__=="__main__":unittest.main(verbosity=2)
