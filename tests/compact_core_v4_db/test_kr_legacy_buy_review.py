"""Sanitized #486 legacy already-applied BUY snapshots, no import or writes."""
from copy import deepcopy
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
import unittest

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.kr_legacy_buy_review import (
    LegacyBuySnapshot,legacy_snapshot_digest,review_legacy_kr_buy,_entry_hash,_digest,
)
from trader.execution_state import SemanticActionIdentity


class KRLegacyBuyReview(unittest.TestCase):
    def snapshot(self,qty=9,amount=2108000,display="234222",stored="234222"):
        self.scope=Scope("KR","practice:fake:01",date(2026,12,24),"epoch")
        account=sha256(self.scope.account.encode()).hexdigest()
        self.ident=SemanticActionIdentity("practice",account,"KR","epoch","PB1","cycle","BUY_ENTRY:ENTRY",self.scope.trading_date)
        self.qty=qty;self.symbol="086280";self.odno="0000000042"
        plan={"entry_style_selected":"ENTRY_PULLBACK","exit_policy_family":"SWING_STAGED_EXIT",
              "trade_horizon":"SWING","eod_action":"CARRY","profit_plan":{"tp1_sell_pct":0.33,"tp1_profit_pct":12.0}}
        req=dict(entry_exit_plan=plan,entry_contract_version="kr_buy_entry_contract_v1",strategy_owner="PB1",
            pre_order_holding_qty=0,requested_qty=qty,submitted_qty=qty,client_order_key="client",
            position_cycle_id="cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch")
        contract=_entry_hash(req);req["entry_contract_sha256"]=contract
        fid=f"KR_KIS_CUM:{account}:20261224:{self.odno}:{self.symbol}:BUY"
        raw=dict(odno=self.odno,ord_dt="20261224",ord_tmd="100000",pdno=self.symbol,sll_buy_dvsn_cd="02",
                   tot_ccld_qty=str(qty),tot_ccld_amt=str(amount),avg_prvs=display)
        bookraw=raw|dict(ord_qty=str(qty),market="J")
        self.book=NativeKRBuyBook(account,"epoch",self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture",1,(bookraw,),raw_rows_digest((bookraw,)))
        scope=dict(env="practice",market="KOSPI",code=self.symbol,trading_epoch_id="epoch",portfolio_epoch_id="portfolio",position_cycle_id="cycle")
        order=dict(**scope,order_id="order",side="BUY",kis_odno=self.odno,broker_order_id=self.odno,strategy="pb1_pullback_close",
            status="FILLED",qty=qty,client_order_key="client",submitted_at="2026-12-24T10:00:00+09:00",request_json=req,
            response_json=dict(broker_cumulative_evidence_type=None,confirmed_fill_qty=qty,confirmed_fill_notional=amount,
                confirmed_fill_price=str(Decimal(amount)/qty),applied_broker_fill_ids=[fid],_kr_buy_entry_contract={"entry_contract_sha256":contract}))
        f=dict(**scope,order_id="order",side="BUY",kis_odno=self.odno,qty=qty,price=stored,fee=0,tax=0,trade_id=fid,broker_fill_id=fid,
            fill_meta_json=dict(evidence_kind="KIS_ORDER_CUMULATIVE_EXECUTION",fill_source="daily_ccld_order_cumulative"),
            raw_json={"kis_response":raw})
        pos=dict(**scope,strategy="pb1_pullback_close",position_origin="SYSTEM",qty=qty-1,entry_exit_plan_json=plan,
            entry_meta_json=dict(entry_contract_sha256=contract,entry_exit_plan_sha256=_digest(plan),source_buy_order_id="order",
                broker_truth_buy_applied_orders={"order":dict(qty=qty,notional=amount,fee=0,tax=0)}))
        ep=dict(env="practice",account_id=self.scope.account,status="ACTIVE",trading_epoch_id="epoch")
        s=LegacyBuySnapshot(self.scope,"portfolio",True,(order,),(f,),(pos,),ep,
              ep|dict(portfolio_epoch_id="portfolio",strategy="pb1_pullback_close"),"")
        return replace(s,digest=legacy_snapshot_digest(s))

    def review(self,s,**kw):
        return review_legacy_kr_buy(**(dict(scope=self.scope,identity=self.ident,symbol=self.symbol,order_id="order",
           client_key="client",broker_order_no=self.odno,requested_qty=self.qty,book=self.book,snapshot=s)|kw))

    def changed(self,s,part,path,value):
        s=deepcopy(s)
        current=getattr(s,part)
        if isinstance(current,tuple):current=current[0]
        for k in path[:-1]:current=current[k]
        if value is None:current.pop(path[-1])
        else:current[path[-1]]=value
        return replace(s,digest=legacy_snapshot_digest(s))

    def case(self,qty,amount,display,stored):
        s=self.snapshot(qty,amount,display,stored);before=deepcopy(s)
        for _ in range(41):
            r=self.review(s);self.assertEqual("ALREADY_APPLIED_READ_ONLY",r.state,r)
            self.assertEqual((qty,Decimal(amount),Decimal(0),Decimal(0)),(r.quantity,r.notional,r.fee,r.tax))
        self.assertEqual(before,s)

    def test_9_shares(self):self.case(9,2108000,"234222","234222")
    def test_19_shares(self):self.case(19,2629800,"138410","138411")
    def test_34_shares(self):self.case(34,2386700,"70197","70197.1")

    def test_explicit_null_and_canonical_identity_required(self):
        s=self.snapshot()
        for args in (("orders",["response_json","broker_cumulative_evidence_type"],None),
                ("orders",["response_json","broker_cumulative_evidence_type"],"UNKNOWN"),
                ("orders",["response_json","applied_broker_fill_ids"],["wrong"]),
                ("orders",["broker_order_id"],"other"),("fills",["trade_id"],"other"),("fills",["raw_json","kis_response","ord_tmd"],"100001"),
                ("orders",["submitted_at"],"2026-12-24T10:00:00")):
            self.assertEqual("REVIEW_REQUIRED",self.review(self.changed(s,*args)).state)

    def test_no_amount_or_quantity_correction_even_one_won(self):
        s=self.snapshot()
        for part,path,bad in (("orders",["response_json","confirmed_fill_notional"],2108001),
                ("fills",["raw_json","kis_response","tot_ccld_amt"],"2108001"),
                ("positions",["entry_meta_json","broker_truth_buy_applied_orders","order","notional"],2108001),
                ("positions",["entry_meta_json","broker_truth_buy_applied_orders","order","qty"],8),
                ("positions",["entry_meta_json","broker_truth_buy_applied_orders","order","fee"],1),
                ("fills",["fee"],None),("fills",["price"],"123")):
            r=self.review(self.changed(s,part,path,bad));self.assertEqual("REVIEW_REQUIRED",r.state,r)
            self.assertEqual(0,r.quantity)

    def test_scope_contract_and_duplication_fail_closed(self):
        s=self.snapshot()
        for b in (self.changed(s,"portfolio",["status"],"CLOSED"),self.changed(s,"positions",["position_origin"],"IMPORTED"),
                self.changed(s,"positions",["position_cycle_id"],"other"),self.changed(s,"orders",["request_json","entry_exit_plan","eod_action"],"EXIT"),
                self.changed(s,"fills",["market"],"KOSDAQ"), replace(s,verified_complete=False),replace(s,digest="bad")):
            self.assertEqual("REVIEW_REQUIRED",self.review(b).state)
        for field in ("orders","fills","positions"):
            b=replace(s,**{field:getattr(s,field)*2});b=replace(b,digest=legacy_snapshot_digest(b))
            self.assertEqual("REVIEW_REQUIRED",self.review(b).state)

    def test_original_book_must_be_complete_and_match_legacy(self):
        s=self.snapshot()
        for book in (replace(self.book,complete=False),replace(self.book,account_scope="other"),
                     replace(self.book,rows_sha256="bad")):
            self.assertEqual("REVIEW_REQUIRED",self.review(s,book=book).state)
        row=self.book.rows[0]|dict(tot_ccld_amt="2108001")
        self.assertEqual("REVIEW_REQUIRED",self.review(s,book=replace(self.book,rows=(row,),rows_sha256=raw_rows_digest((row,)))).state)
