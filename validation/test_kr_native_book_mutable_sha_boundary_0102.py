"""Deterministic mutable native raw receipt source SHA boundary diagnostic.
Exact d232 existing code, synthetic source + actual isolated native fake and ACK.
No runtime change, no real order/source, no repair or operating inference.
"""
import os,json
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from unittest.mock import patch
import sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
from test_kr_session_runtime import KRRuntimeBuy
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4 import kr_sell_native_amount as smod,kr_buy_native_amount as bmod
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence,metadata as settlement_metadata

def row_hash(row):return raw_rows_digest((row,))
def run_receive(module,book,row,changes,mode,receive):
    old_book=book.rows_sha256;old_row=row_hash(row);old_contents=dict(row);calls=[];failure=None;digest=None
    assert raw_rows_digest(book.rows)==old_book
    original=module.raw_rows_digest
    def digest_then_mutate(rows):
        value=original(rows)
        if rows is book.rows:
            calls.append(value)
            assert value==old_book and len(calls)==1
            row.update(changes)  # same mutable source objects, after actual original SHA
        return value
    if mode=="prehash":row.update(changes)
    try:
        if mode in ("gross","clock"):
            with patch.object(module,"raw_rows_digest",digest_then_mutate):
                digest=receive()
        else:digest=receive()
    except SettlementConflict as exc:failure=str(exc)
    if mode in ("gross","clock"):
        assert calls==[old_book] and row!=old_contents and raw_rows_digest(book.rows)!=old_book
    elif mode=="prehash":
        assert not calls and row!=old_contents and raw_rows_digest(book.rows)!=old_book
        assert digest is None and failure
    else:assert not calls and row==old_contents and raw_rows_digest(book.rows)==old_book and digest
    assert (digest is None)!=(failure is None)
    return digest,failure,dict(old_book=old_book,new_book=raw_rows_digest(book.rows),old_row=old_row,new_row=row_hash(row),
        old_fields=old_contents,new_fields=dict(row),hash_boundary_calls=len(calls))

class MutableSell(ActualProfile):
    def test_mutable_source(self):
        mode=os.environ["KR_BOOK_MUTATION_MODE"]
        self.setup_case(5)
        try:self.exercise_mutation(mode)
        finally:self.wire_end();self.cleanup_case()
    def exercise_mutation(self,mode):
        self.refresh();self.wire_start(self.rt,[NativeSubscription(s) for s in self.symbols])
        fake=FakeTransport();bound=[];day=self.scope.trading_date.strftime("%Y%m%d")
        for i,symbol in enumerate(self.symbols[:2],1):
            link=self.reserve(self.claim_native(symbol,i));p=self.arm(link)
            assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)=="FAKE_ACK_OBSERVED"
            assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
            ident,attempt,client,symbol=link;broker=f"{200+i:010d}"
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
            assert self.rt.receipts.bind_sell_ack(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,receipt=ack)=="ACK_BOUND_NO_DISPATCH"
            t=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")
            bound.append((dict(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,broker_order_no=broker),
                dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty="4",
                    tot_ccld_amt="376",avg_prvs="94",odno=broker,ord_dt=day,ord_tmd=t,market="J",
                    rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")))
        assert len(fake.requests)==2
        k,row=bound[0];original=dict(row);healthy,healthy_row=bound[1]
        def book(rows,tag):return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,tag,1,rows,raw_rows_digest(rows))
        b=book((row,healthy_row),"mutable-fixture")
        changes={"ord_tmd":"130000"} if mode=="clock" else {"tot_ccld_amt":"377"}
        d,deny,w=run_receive(smod,b,row,changes,mode,lambda:self.rt.receipts.receive_sell(**k,book=b))
        applied=False;gross=None;retained=None
        if d is not None:
            with self.engine.connect() as c:record=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one()
            proof=record["native_kr_book_proof"];obs=record["body"]["observation"]
            assert proof["data"]["book_rows_sha256"]==w["old_book"]
            assert proof["data"]["stable"]["row_digest"]==obs["evidence_digest"]==w["new_row"]
            retained=proof["data"]["book_rows_sha256"]
            assert self.rt.receipts.drain_sell(d)==self.rt.receipts.drain_sell(d)=="APPLIED"
            applied=True
            with self.engine.connect() as c:gross=c.execute(sa.select(applications.c.applied_notional)).scalar_one()
            assert gross==Decimal(row["tot_ccld_amt"])
        else:
            with self.engine.connect() as c:
                assert c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
                assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one()==0
        # Fresh independent coherent source for a healthy symbol; target evidence is never repaired.
        for q in (4,10):
            good=dict(healthy_row,tot_ccld_qty=str(q),tot_ccld_amt=str(q*94),rmn_qty=str(10-q))
            clean=book((dict(original),good),"new-healthy-"+str(q))
            f=self.rt.receipts.receive_sell(**healthy,book=clean)
            assert self.rt.receipts.drain_sell(f)==self.rt.receipts.drain_sell(f)=="APPLIED"
        with self.engine.connect() as c:
            rows=c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all()
            assert sorted(rows)==sorted(([(4,gross)] if applied else [])+[(10,Decimal(940))])
            good=c.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol=healthy["symbol"])).mappings().one()
            h=c.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol=k["symbol"])).mappings().one()
            assert (good["holding"],good["orderable"])==(0,0)
            assert h["holding"]==(6 if applied else 10)
            ev=c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one();assert ev==2+int(applied)
        print("KR_MUTABLE_BOOK_BASELINE "+json.dumps(dict(market="KR",side="SELL",mode=mode,accepted=d is not None,
            applied=applied,deny=deny,gross=str(gross) if gross is not None else None,whole_retained=retained,
            healthy_qty=10,healthy_gross=940,duplicate=0,fake=2,witness=w,auth=False)),flush=True)

class MutableBuy(KRRuntimeBuy):
    def test_mutable_source(self):
        mode=os.environ["KR_BOOK_MUTATION_MODE"]
        rt,ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine);self._settlement_created=True
        assert rt.reserve_verified_entry(self.claim,**args).status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        p=rt.arm_buy(**arm);fake=FakeTransport()
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        assert rt.dispatch_buy_fake(p,fake,**checks)=="FAKE_ACK_OBSERVED"
        assert rt.dispatch_buy_fake(p,fake,**checks)=="PERMIT_INVALID_OR_SPENT" and fake.requests==["a"]
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        k=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a")
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        assert rt.receipts.bind_buy_ack(**k,receipt=ack)=="BUY_ACK_BOUND_NO_DISPATCH"
        row=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="2",tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",
            ord_dvsn_cd="00",ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
        rows=(row,);b=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"mutable-fixture",1,rows,raw_rows_digest(rows))
        changes={"ord_tmd":"130000"} if mode=="clock" else {"tot_ccld_amt":"25","avg_prvs":"25"}
        d,deny,w=run_receive(bmod,b,row,changes,mode,lambda:rt.receipts.receive_buy(**k,broker_order_no="0000000123",book=b))
        gross=None;retained=None;raw_retained=None
        if d is not None:
            with self.engine.connect() as c:r=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one()
            proof=r["native_kr_book_proof"];obs=r["body"]["observation"]
            assert proof["data"]["book_rows_sha256"]==w["old_book"]
            assert proof["data"]["row"]==row and proof["data"]["stable"]["row_digest"]==obs["evidence_digest"]==w["new_row"]
            retained=proof["data"]["book_rows_sha256"];raw_retained=row_hash(proof["data"]["row"])
            assert rt.receipts.drain_buy(d)==rt.receipts.drain_buy(d)=="APPLIED"
            with self.engine.connect() as c:gross=c.execute(sa.select(applications.c.applied_notional)).scalar_one()
            assert gross==Decimal(row["tot_ccld_amt"]) and self.count(evidence)==self.count(self.g.receipts)==1
        else:assert self.count(applications)==self.count(evidence)==self.count(self.g.receipts)==0
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
            assert h["holding"]==int(d is not None)
        print("KR_MUTABLE_BOOK_BASELINE "+json.dumps(dict(market="KR",side="BUY",mode=mode,accepted=d is not None,
            applied=gross is not None,deny=deny,gross=str(gross) if gross is not None else None,
            whole_retained=retained,raw_retained=raw_retained,duplicate=0,fake=1,witness=w,auth=False)),flush=True)
