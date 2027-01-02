"""Synthetic policy arms and actual unchanged native WS->HOLD gap diagnostic.
No real credentials/network/order, no historical raw data committed.
"""
from dataclasses import replace
from datetime import datetime,date,timedelta,timezone
from decimal import Decimal as D
import json,unittest,os
from unittest.mock import patch
from hashlib import sha256
from time import perf_counter_ns

from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity,build_profit_capture_intents
from trader.compact_core_v4.us_tp1_policy_review import (ReviewScope,ReviewContract,PriorDaily,FirstObservation,GivebackObservation,
  freeze_new_cycle_review,verify_review,first_tp_review,giveback_review,choose_review,Advisory)

NOW=datetime(2026,12,30,15,0,1,tzinfo=timezone.utc)
DAY=date(2026,12,29)
CLOSE=datetime(2026,12,29,21,tzinfo=timezone.utc)
SCOPE=ReviewScope("fixture-account","fixture-epoch","XYZ","fixture-cycle","fixture-life")
BAR=PriorDaily("XYZ",DAY,D("120"),D("100"),D("115"),"KIS_US_DAILY",True,"same-basis","a"*64,CLOSE)

def base(style="entry_pullback",v=3):
    env={"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE" if v==3 else "LEGACY_V2",
         "US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice"}
    x=dict(symbol="XYZ",strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY")
    if style is not None:x["entry_style_selected"]=style
    with patch.dict(os.environ,env,clear=True):return build_us_entry_exit_contract(x)

def review(b,mode="SELECTIVE",giveback=False,scope=SCOPE):
    return freeze_new_cycle_review(base_contract=b,scope=scope,new_position_action="NEW_POSITION_BUY",
                                   mode=mode,giveback_enabled=giveback)

def obs(r,qty=10,mark="103",**changes):
    return replace(FirstObservation(SCOPE,r.digest,"fixture-event","b"*64,NOW,
        NOW-timedelta(seconds=1),NOW,D(mark),D("100"),qty,qty,"same-basis",
        DAY,CLOSE,timedelta(seconds=5),"NOT_TRIGGERED","CLEAR",True,True,True),**changes)

def calc(b,r,**kw):
    daily=kw.pop("daily",BAR)
    return first_tp_review(review=r,base_contract=b,observation=obs(r,**kw),prior_daily=daily)

def gb_obs(r,**kw):
    end=NOW.replace(second=0)
    return replace(GivebackObservation(SCOPE,r.digest,NOW,end,D("96"),D("96"),end,NOW,end-timedelta(minutes=5),
        D("30"),D("1000"),D("300"),D("20"),3,3,3,True,True,True,True,"NOT_TRIGGERED","CLEAR",
        "same-basis","fixture-event","b"*64,"c"*64,"d"*64),**kw)

class PolicyReview(unittest.TestCase):
    def test_legacy_exact_baseline_and_boundary_grid(self):
        for version in (2,3):
            b=base(v=version);before=json.dumps(b,sort_keys=True)
            r=review(b,"BASELINE")
            for q in range(1,41):
                self.assertEqual(resolve_profit_capture_stage_quantity(holding_qty=q,sell_fraction=.25,runner_min_remain_pct=.40),calc(b,r,qty=q).target_qty)
            for mode,expected in (("BASELINE",[0,1,1,2]),("FULL",[1,2,3,10]),("SELECTIVE",[0,1,2,7])):
                r=review(b,mode)
                self.assertEqual(expected,[calc(b,r,qty=q).target_qty for q in (1,2,3,10)])
                self.assertEqual("TP1_BELOW_THRESHOLD",calc(b,r,mark="102.9999").status)
            r=review(b)
            self.assertEqual(7,calc(b,r,mark="103.9999").target_qty)
            self.assertEqual(10,calc(b,r,mark="104.0000").target_qty)
            self.assertEqual(10,calc(b,r,daily=replace(BAR,close=D("114.9999"))).target_qty)
            self.assertEqual(7,calc(b,r,daily=replace(BAR,close=D("115.0000"))).target_qty)
            self.assertEqual(before,json.dumps(b,sort_keys=True));self.assertTrue(verify_us_entry_exit_contract(b))
            self.assertFalse(verify_us_entry_exit_contract(json.loads(r.body)))

    def test_selective_input_fallback_not_safety_bypass(self):
        b=base();r=review(b)
        for bad in (None,replace(BAR,high=D("100")),replace(BAR,close=D("121")),
                    replace(BAR,source="UNKNOWN"),replace(BAR,completed=False),replace(BAR,basis="different"),
                    replace(BAR,symbol="PEER"),replace(BAR,trade_date=date(2026,12,28)),
                    replace(BAR,known_at=CLOSE-timedelta(seconds=1)),replace(BAR,known_at=NOW+timedelta(seconds=1))):
            result=calc(b,r,daily=bad)
            self.assertEqual(2,result.target_qty)
            self.assertEqual("CLASSIFICATION_UNPROVEN_BASELINE",json.loads(result.evidence_body)["reason"])
        for changed in (dict(ownership_proven=False),dict(cost_proven=False),dict(quote_proven=False),
                        dict(orderable=11),dict(event_digest="bad"),dict(observed_at=NOW+timedelta(seconds=1)),
                        dict(source_at=NOW-timedelta(seconds=6)),dict(max_age=timedelta(seconds=60)),
                        dict(mark=D("NaN")),dict(entry=D("0")),dict(scope=replace(SCOPE,cycle="different"))):
            o=replace(obs(r),**changed)
            self.assertEqual("TP1_SAFETY_UNPROVEN",first_tp_review(review=r,base_contract=b,observation=o,prior_daily=BAR).status)
        for status in ("ACTIVE","UNKNOWN","PARTIAL","PENDING"):
            self.assertEqual("TP1_STAGE_OR_EXIT_BLOCKED",calc(b,r,stage_state=status).status)
        for mode in ("BASELINE","FULL","SELECTIVE"):
            m=base("entry_momentum");rr=review(m,mode)
            self.assertEqual(2 if mode=="BASELINE" else 10,calc(m,rr,daily=None).target_qty)
        for style in (None,"entry_breakout","entry_vcp"):
            unknown=base(style)
            for mode in ("FULL","SELECTIVE"):
                rr=review(unknown,mode)
                self.assertEqual(2,calc(unknown,rr).target_qty)

    def test_scope_frozen_hash_new_cycle_only(self):
        b=base();r=review(b)
        for scope in (replace(SCOPE,symbol="TQQQ"),replace(SCOPE,owner="TQQQ_INFINITE"),
                      replace(SCOPE,market="KR"),replace(SCOPE,cycle="UNKNOWN")):
            with self.assertRaises(ValueError):review(b,scope=scope)
        with self.assertRaises(ValueError):
            freeze_new_cycle_review(base_contract=b,scope=SCOPE,new_position_action="HELD_ADD",mode="FULL")
        corrupt=json.loads(r.body);corrupt["tp1_floor_exception"]=False
        body=json.dumps(corrupt,sort_keys=True,separators=(",",":"))
        self.assertIsNone(verify_review(ReviewContract(body,sha256(body.encode()).hexdigest()),base_contract=b,scope=SCOPE))
        bad=dict(b);bad["sha256"]="a"*64
        self.assertIsNone(verify_review(r,base_contract=bad,scope=SCOPE))
        out=calc(b,r,qty=10,mark="103.08",orderable=4);body=json.loads(out.evidence_body)
        self.assertEqual((7,4,"103.08","fixture-event"),(out.target_qty,body["orderable_at_decision"],body["first_decision_price"],body["first_event_id"]))
        # The journal must carry this first target; a later mark does NOT
        # authorize a new target on an already active/unknown stage.
        self.assertEqual(0,calc(b,r,mark="105",stage_state="ACTIVE").target_qty)
        self.assertEqual("TP1_DONE_CONFIRMED",calc(b,r,stage_state="DONE_CONFIRMED").status)
        self.assertEqual(0,calc(b,r,qty=0).target_qty)

    def test_five_arms_STR05_cycle_vs_price_and_shared_capacity(self):
        b=base()
        for mode,enabled,tq in (("BASELINE",False,2),("BASELINE",True,2),("FULL",False,10),
                                 ("SELECTIVE",False,7),("SELECTIVE",True,7)):
            r=review(b,mode,enabled);t=calc(b,r)
            g=giveback_review(review=r,base_contract=b,observation=gb_obs(r,completed_close=D("103"),fresh_mark=D("103"),
                initial_cost=D("1300"),remaining_cost=D("1000"),realized_pnl=D("-25"),peak_cycle_profit=D("39"),
                holding=10,orderable=10,shared_remaining=10))
            self.assertEqual(tq,t.target_qty)
            self.assertEqual(5 if enabled else 0,g.target_qty)
            if enabled:self.assertEqual(t.context,g.context)
            self.assertEqual(t,choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=t,giveback=g))
            self.assertEqual("US_REVIEW_ORIGINAL_EXIT_PRIORITY",choose_review(original_exit_active=True,original_exit_state="CLEAR",tp1=t,giveback=g).status)
            self.assertEqual("US_REVIEW_EXISTING_EXIT_UNPROVEN",choose_review(original_exit_active=False,original_exit_state="UNKNOWN",tp1=t,giveback=g).status)
        r=review(b,"SELECTIVE",True)
        done=calc(b,r,qty=3,mark="96",stage_state="DONE_CONFIRMED")
        g=giveback_review(review=r,base_contract=b,observation=gb_obs(r))
        self.assertEqual(g,choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=done,giveback=g))
        self.assertEqual("US_REVIEW_INPUT_UNPROVEN",choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=calc(b,r,qty=4,mark="96",stage_state="DONE_CONFIRMED"),giveback=g).status)
        self.assertEqual("US_REVIEW_INPUT_UNPROVEN",choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=done,giveback=replace(g,target_qty=2)).status)
        self.assertEqual("US_REVIEW_NO_NEW_TARGET",choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=calc(b,r,qty=0,mark="96",stage_state="DONE_CONFIRMED"),giveback=g).status)
        for changes,status in ((dict(fresh_mark=D("98")),"STR05_NOT_TRIGGERED_OR_RECOVERED"),
            (dict(peak_cycle_profit=D("29.9999")),"STR05_NOT_TRIGGERED_OR_RECOVERED"),
            (dict(holding=0,orderable=0,shared_remaining=0,remaining_cost=D("0")),"STR05_NO_PARTIAL_QUANTITY"),
            (dict(holding=1,orderable=1,shared_remaining=1,remaining_cost=D("100")),"STR05_NO_PARTIAL_QUANTITY"),
            (dict(shared_remaining=0),"STR05_SHARED_CAPACITY_BLOCKED"),
            (dict(stage_state="ACTIVE"),"STR05_STAGE_OR_EXIT_BLOCKED"),
            (dict(single_initial_buy_proven=False),"STR05_SAFETY_UNPROVEN"),
            (dict(peak_observed_at=NOW),"STR05_SAFETY_UNPROVEN")):
            self.assertEqual(status,giveback_review(review=r,base_contract=b,observation=gb_obs(r,**changes)).status)

# Exact unchanged native V4 fixture. This proves the baseline gap only; the
# policy advisory is NOT wired through the real V4 reservation/receipt path.
import sqlalchemy as sa
import test_us_runner_quote_refresh as native
from test_balance_poll import witness
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode

class NativeTP1Gap(native.RunnerRefresh):
    def test_actual_native_hold_missing_standard_tp1(self):
        n=int(os.environ["CC_V4_TP1_LOAD"])
        self.start(n)
        try:
            scope=self.rt._scope
            snapshots=dict(self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(
                s,self.account,self.now,tuple(CustodyRow(x,10,10) for x in self.symbols))).snapshots)
            self.assertEqual(n,len(snapshots))
            c=self.claim("103.5");mark=c.item.quote.bid;self.assertEqual(D("103.5"),mark)
            a=self.inputs
            p=a["position"]
            risk=dict(scope=scope,symbol=self.sym,contract_sha=a["evidence"]["contract_sha"],
                    verified_native_risk_row=True,pilot_enabled=False)
            runner=a["evidence"]|dict(verified_high=103.5,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
            # Shared exact original DA policy code. Same cost/mark/qty and
            # untouched V3 contract; synthetic authoritative cost source only.
            original=dict(p,current_price=float(mark),broker_avg_price=100,broker_avg_price_source="kis_pchs_avg_pric",
                broker_avg_price_currency="USD",broker_avg_price_asof=self.now.isoformat(),
                balance_source="kis_balance_authoritative",authoritative_positions=True,
                resolved_quote_asof=c.item.event.source_at.isoformat(),resolved_quote_source="KIS_WEBSOCKET_COLLECTOR")
            intents=build_profit_capture_intents([original],{"profit_capture_enabled":True},now=self.now,
                profit_capture_state={self.sym:{}},defer_pending_until_claim=True,decision_clock=lambda:self.now)
            self.assertEqual([("TAKE_PROFIT_TP1",2)],[(i["reason"],i["qty"]) for i in intents])
            begin=perf_counter_ns()
            hold=self.rt.complete_pb1_hold(c,holdings=self.hp,position=p,evidence=a["evidence"],
                risk_witness=risk,runner_evidence=runner,max_quote_age=timedelta(seconds=5),
                native_price_field="bid",custody_snapshot_id=snapshots[self.sym])
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold)
            with self.engine.connect() as db:
                e=self.rt._inbox.events
                self.assertEqual("NO_ORDER",db.execute(sa.select(e.c.state).where(e.c.identity==c.identity)).scalar_one())
                for table in (self.g.reservations,self.buy.reserved,self.g.dispatch_journal):
                    self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one())
            self.assertFalse(hasattr(self.rt,"reserve_native_standard_tp1"))
            print("US_NATIVE_TP1_GAP",dict(holdings=n,original_qty=2,v4=hold,source=c.item.event.source_id,
                exact_event_digest=encode(c.item)[1],elapsed_ms=(perf_counter_ns()-begin)/1e6,
                orders=0,scope="isolated_fixture_not_operating"),flush=True)
        finally:self.end()
