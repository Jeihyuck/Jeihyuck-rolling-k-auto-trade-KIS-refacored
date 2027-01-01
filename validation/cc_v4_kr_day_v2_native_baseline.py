"""#422 existing frozen DAY_TRADE V2 vs current isolated native-shaped V4.
Validation only: original DA fixture and selected pure vectors, no authentic archived BUY,
no change to any strategy or order authority. Each scenario fresh disposable fixture.
"""
import os,sys,json,hashlib,unittest
from datetime import datetime,date,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from pathlib import Path
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.kr.day_trade_v2 import decide,freeze_plan,frozen_plan,policy
DATE=date(2026,12,24); KST=ZoneInfo("Asia/Seoul")
# Fixed before either arm. Original policy uses actual-fill average100, initial qty10,
# no synthetic prior fills; optional evidence is the explicit original evaluator input.
VECTORS=(
 ("profit",10,30,0,"102.13",0,True),
 ("hold",10,31,0,"100.82",0,True),
 ("unproven_profit",10,32,0,"108.00",0,False),
 ("day_stop",10,33,0,"98.00",0,False),
 ("hard_stop",10,34,0,"94.00",0,False),
 ("before_close",15,4,59,"99.70",0,False),
 ("force_close",15,5,0,"99.70",0,False),
 ("prior_day",9,0,5,"100.00",1,False),
)
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def original(v):
    name,h,m,s,mark,days,has=v
    now=datetime(DATE.year,DATE.month,DATE.day,h,m,s,tzinfo=KST)
    ent=DATE-timedelta(days=days)
    ret=float(Decimal(mark)-100)
    inp=dict(qty=10,orderable=10,ret_pct=ret,peak_pct=max(0,ret),now=now,entry_day=ent,stop_hit=False,
             evidence=(10,(0,0,0)) if has else None)
    out=decide(**inp)
    return dict(vector=list(v),input={**inp,"now":now.isoformat(),"entry_day":ent.isoformat()},decision=out)
def source():
    plan=freeze_plan(dict(trade_horizon="DAY_TRADE",exit_policy_family="INTRADAY_PROFIT_PROTECT",
                        risk_plan=dict(risk_R=8.0,initial_stop=92.0),code="005930"))
    assert frozen_plan(dict(entry_exit_plan_json=plan))==plan and plan["day_trade_v2"]==policy()
    rows=[original(v) for v in VECTORS]
    expected=[("EXIT_DAY_TP1",3),("DAY_V2_HOLD",0),("DAY_V2_NATIVE_FILL_EVIDENCE_PENDING",0),("EXIT_DAY_STOP_LOSS",10),("EXIT_DAY_STOP_LOSS",10),("DAY_V2_NATIVE_FILL_EVIDENCE_PENDING",0),("EXIT_DAY_FORCE_CLOSE",10),("EXIT_DAY_FORCE_CLOSE",10)]
    assert [(x["decision"]["reason"],x["decision"]["qty"]) for x in rows]==expected
    body=json.loads(canonical(dict(plan=plan,rows=rows)))
    return dict(body=body,sha256=sha(body))
if sys.argv[1]=="da":
    out=source();Path(sys.argv[2]).write_text(canonical(out))
    print("KR422_DA_VECTORS "+canonical(out),flush=True)
    sys.exit(0)
from trader.compact_core_v4.decision_payload import event_identity
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.schema import applications,evidence
from test_kr_session_runtime import KRRuntimeProtection
from test_kr_session_gate import at
import sqlalchemy as sa
archive=json.loads(Path(sys.argv[2]).read_text())
assert archive==source() and sha(archive["body"])==archive["sha256"]
class Scenario(KRRuntimeProtection):
    def check(self,row):
        name,h,m,s,mark,days,has=row["vector"]
        self.now=at(h,m,s)
        owner="afternoon" if h>=13 else "am"
        self.restart(owner)
        assert self.scope.trading_date==DATE
        plan=archive["body"]["plan"]
        p=self.position("005930")
        # Fresh independent synthetic DAY position context from shared original frozen policy;
        # no existing live or V4 staged position converted or persisted.
        p.update(position_book="DAY_BOOK",exit_policy_family="INTRADAY_PROFIT_PROTECT",
                 trade_horizon="DAY_TRADE",entry_exit_plan_json=plan,
                 entry_ts=datetime.combine(DATE-timedelta(days=days),datetime.min.time(),KST).isoformat())
        assert frozen_plan(p)==plan
        def target():
            with self.engine.connect() as c:
                q=dict(c.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol="005930")).mappings().one())
                return q
        before=target()
        c=self.claim("005930",Decimal(mark),1)
        ev=event_identity(c.item)
        self.assertEqual(Decimal(mark),c.item.quote.bid)
        out=self.reserve(c,"day-"+name,position=p,contract=None,verified_stage_state=has)
        self.assertEqual(("KR_NATIVE_POSITION_IDENTITY_UNPROVEN",None,0),(out.status,out.identity,out.qty))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertEqual(0,self.count(self.g.attempts));self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual(0,self.count(self.rt._sell.outcomes))
        self.assertEqual(before,target())
        self.restart(owner)
        with self.engine.connect() as db:
            retained=db.execute(sa.select(self.rt._inbox.events).filter_by(identity=ev)).mappings().one()
        self.assertEqual(("NO_ORDER","KR_NATIVE_POSITION_IDENTITY_UNPROVEN",None,None),
                         (retained["state"],retained["no_order_reason"],retained["token"],retained["term"]))
        # Independent untouched SWING sibling: real canonical hard-stop/fake permit,
        # raw native-shaped ACK and partial/full amount, exact duplicate replay.
        self.now+=timedelta(seconds=1); now=self.now
        stop=self.reserve(self.claim("086280",94,2),"healthy",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(stop.status,stop.qty))
        f=FakeTransport(); token=self.arm(stop,"086280");self.assertIsNotNone(token)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(token,f,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(token,f,verified_fresh_quote=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).filter_by(attempt_id="healthy")).mappings().one()
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"521"}})
        args=dict(identity=stop.identity,symbol="086280",attempt_id="healthy",client_key="client-healthy")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=receipt))
        raw=dict(pdno="086280",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty="10",tot_ccld_qty="4",tot_ccld_amt="376",avg_prvs="94",odno="0000000521",
            ord_tmd=now.strftime("%H%M%S"),market="J",rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")
        for native in (raw,raw|dict(tot_ccld_qty="10",tot_ccld_amt="940",rmn_qty="0")):
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture422",1,(native,),raw_rows_digest((native,)))
            d=self.rt.receipts.receive_sell(**args,broker_order_no="0000000521",book=book)
            self.restart(owner)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        with self.engine.connect() as db:
            app=db.execute(sa.select(applications)).mappings().one()
            self.assertEqual((10,Decimal(940)),(app["applied_qty"],app["applied_notional"]))
            sib=db.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol="086280")).mappings().one()
            self.assertEqual((0,0),(sib["holding"],sib["orderable"]))
        self.assertEqual(2,self.count(evidence));self.assertEqual(2,self.count(self.g.receipts));self.assertEqual(before,target())
        self.assertEqual(["healthy"],f.requests);self.assertEqual(1,self.count(self.g.reservations))
        print("KR422_V4_BASELINE "+canonical(dict(backend=self.engine.dialect.name,case=name,
            original=row["decision"],native_bid=mark,actual_status=out.status,day_fake=0,swing_fake=1,
            sibling_qty=10,sibling_gross="940",duplicate=0,day_custody_unchanged=True,
            same_pure_policy_hash=archive["sha256"],synthetic_position=True,no_active_strategy_switch=True,
            authenticated_original_buy=False,order_authority=False)),flush=True)
class Baseline(unittest.TestCase):
    def test_vectors(self):
        for row in archive["body"]["rows"]:
            with self.subTest(name=row["vector"][0]):
                t=Scenario();t.setUp()
                try:t.check(row)
                finally:t.tearDown();t.doCleanups()
if __name__=="__main__":
    sys.argv=[sys.argv[0],"Baseline.test_vectors"]
    unittest.main()
