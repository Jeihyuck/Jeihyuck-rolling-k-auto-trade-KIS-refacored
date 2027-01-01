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
    old_book=book.rows_sha256;old_row=row_hash(row);old_contents=json.loads(json.dumps(row));calls=[];copy_calls=[];failure=None;digest=None
    assert raw_rows_digest(book.rows)==old_book
    original=smod._canonical_native_bytes
    copy=smod._copy_native_rows
    objcopy=smod._copy_native_object
    selected=smod._select_native_record
    private_ids=set();private_trees=[]
    def mutate():
        if mode in ("nested","during-copy"):row["fixture_extra"]["array"][0]["raw"]="changed"
        else:row.update(changes)
    def independent(a,b):
        if type(a) is dict:
            assert type(b) is dict and a is not b and a.keys()==b.keys()
            for k in a:independent(a[k],b[k])
        elif type(a) is list:
            assert type(b) is list and a is not b and len(a)==len(b)
            for x,y in zip(a,b):independent(x,y)
        else:assert type(a) is type(b) and a==b
    def copied(rows):
        if rows is not book.rows:return copy(rows)
        if mode=="before-copy":mutate()
        private=copy(rows);private_ids.add(id(private));private_trees.append(private);copy_calls.append(len(private))
        for a,b in zip(rows,private):independent(a,b)
        # For all unmodified native JSON inputs, bytes are exactly original
        # canonical including nested arrays/objects, empty containers, Unicode,
        # negative zero, ints and nulls. No mutable node shared with caller.
        if mode not in ("before-copy","during-copy","prehash"):
            assert original(private)==original(rows)
        if mode=="after-copy":mutate()
        return private
    def during(value):
        if mode=="during-copy" and "fixture_extra" in row and value is row["fixture_extra"]["array"][0]:
            mutate()
        return objcopy(value)
    def capture_bytes(rows):
        if id(rows) not in private_ids:return original(rows)
        if mode=="serialize-error":raise RuntimeError("simulated serialization failure after private capture")
        if mode=="before-bytes":mutate()
        value=original(rows);calls.append(value)
        if mode in ("gross","clock","alias","quantity","nested"):mutate()
        return value
    def selected_record(captured,private_rows,number):
        item=selected(captured,private_rows,number)
        if captured.rows_sha256==old_book and mode=="post-selection" and id(private_rows) in private_ids:
            mutate()
        return item
    if mode=="prehash":mutate()
    try:
        with patch.object(smod,"_copy_native_rows",copied),patch.object(smod,"_copy_native_object",during),patch.object(smod,"_canonical_native_bytes",capture_bytes),patch.object(smod,"_select_native_record",selected_record):
            digest=receive()
    except SettlementConflict as exc:failure=str(exc)
    mutated=mode in ("before-copy","during-copy","after-copy","before-bytes","gross","clock","alias","quantity","nested","post-selection","prehash")
    if mutated:assert row!=old_contents and raw_rows_digest(book.rows)!=old_book
    accepted_expected=mode in ("normal","after-copy","before-bytes","gross","clock","alias","quantity","nested","post-selection")
    assert (digest is not None)==accepted_expected,(mode,failure)
    if accepted_expected:assert failure is None and len(copy_calls)==1
    else:assert failure
    if mode!="serialize-error" and mode!="unsupported-shape":
        assert len(calls)==1
        if mode in ("before-copy","during-copy","prehash"):assert smod.sha256(calls[0]).hexdigest()!=old_book
        else:assert smod.sha256(calls[0]).hexdigest()==old_book
    return digest,failure,dict(old_book=old_book,new_book=raw_rows_digest(book.rows),old_row=old_row,new_row=row_hash(row),
        old_fields=old_contents,new_fields=json.loads(json.dumps(row)),hash_boundary_calls=len(calls),private_copy_calls=len(copy_calls))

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
        k,row=bound[0];healthy,healthy_row=bound[1]
        row["fixture_extra"]={"array":[{"raw":"original"},[],{},"한글\u2028\"\\", 1.25,12345678901234567890],"bool":True,"null":None}
        if mode=="badclock-valid":row["ord_tmd"]="130000"
        if mode=="badgross-valid":row["tot_ccld_amt"]="0"
        if mode=="unsupported-shape":row["fixture_extra"]["tuple"]=(1,2)
        original=json.loads(json.dumps(row))
        def book(rows,tag):return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,tag,1,rows,raw_rows_digest(rows))
        b=book((row,healthy_row),"mutable-fixture")
        changes=({"ord_tmd":"130000"} if mode=="clock" else {"odno":"0000000999"} if mode=="alias" else {"ord_qty":"9","rmn_qty":"5"} if mode=="quantity" else {"tot_ccld_amt":"377"})
        d,deny,w=run_receive(smod,b,row,changes,mode,lambda:self.rt.receipts.receive_sell(**k,book=b))
        applied=False;gross=None;retained=None
        if d is not None:
            with self.engine.connect() as c:record=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one()
            proof=record["native_kr_book_proof"];obs=record["body"]["observation"]
            assert proof["data"]["book_rows_sha256"]==w["old_book"]
            assert proof["data"]["stable"]["row_digest"]==obs["evidence_digest"]==w["old_row"]
            retained=proof["data"]["book_rows_sha256"]
            assert self.rt.receipts.drain_sell(d)==self.rt.receipts.drain_sell(d)=="APPLIED"
            applied=True
            with self.engine.connect() as c:gross=c.execute(sa.select(applications.c.applied_notional)).scalar_one()
            assert gross==Decimal(w["old_fields"]["tot_ccld_amt"])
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
        print("KR_MUTABLE_BOOK_FIXED "+json.dumps(dict(market="KR",side="SELL",mode=mode,accepted=d is not None,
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
        row["fixture_extra"]={"array":[{"raw":"original"},[],{},"한글\u2028\"\\", 1.25,12345678901234567890],"bool":True,"null":None}
        if mode=="badclock-valid":row["ord_tmd"]="130000"
        if mode=="badgross-valid":row["tot_ccld_amt"]="0"
        if mode=="unsupported-shape":row["fixture_extra"]["tuple"]=(1,2)
        rows=(row,);b=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"mutable-fixture",1,rows,raw_rows_digest(rows))
        changes=({"ord_tmd":"130000"} if mode=="clock" else {"odno":"0000000999"} if mode=="alias" else {"ord_qty":"3","rmn_qty":"2"} if mode=="quantity" else {"tot_ccld_amt":"25","avg_prvs":"25"})
        d,deny,w=run_receive(bmod,b,row,changes,mode,lambda:rt.receipts.receive_buy(**k,broker_order_no="0000000123",book=b))
        gross=None;retained=None;raw_retained=None
        if d is not None:
            with self.engine.connect() as c:r=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one()
            proof=r["native_kr_book_proof"];obs=r["body"]["observation"]
            assert proof["data"]["book_rows_sha256"]==w["old_book"]
            assert proof["data"]["row"]==w["old_fields"] and proof["data"]["stable"]["row_digest"]==obs["evidence_digest"]==w["old_row"]
            retained=proof["data"]["book_rows_sha256"];raw_retained=row_hash(proof["data"]["row"])
            assert rt.receipts.drain_buy(d)==rt.receipts.drain_buy(d)=="APPLIED"
            with self.engine.connect() as c:gross=c.execute(sa.select(applications.c.applied_notional)).scalar_one()
            assert gross==Decimal(w["old_fields"]["tot_ccld_amt"]) and self.count(evidence)==self.count(self.g.receipts)==1
        else:assert self.count(applications)==self.count(evidence)==self.count(self.g.receipts)==0
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
            assert h["holding"]==int(d is not None)
        if mode=="normal":
            from trader.compact_core_v4.kr_buy_native_amount import native_kr_buy_observation,linked_native_buy_book_proof
            original_row=json.loads(json.dumps(w["old_fields"]))
            clean_rows=(original_row,)
            clean=replace(b,rows=clean_rows,rows_sha256=raw_rows_digest(clean_rows))
            args=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a",
                broker_order_no="0000000123",requested_qty=2)
            obs=native_kr_buy_observation(**args,book=clean)
            old_proof=linked_native_buy_book_proof(identity=ident,symbol="005930",obs=obs,book=clean)
            assert old_proof["data"]["stable"]["notional"]=="24"
            # Standalone API has no shared in-call record: independently verify
            # current complete bytes AND exact prior observation before proof.
            for mutate in ("amount","nested"):
                changed=json.loads(json.dumps(original_row))
                if mutate=="amount":changed.update(tot_ccld_amt="25",avg_prvs="25")
                else:changed["fixture_extra"]["array"][0]["raw"]="changed-standalone"
                stale=replace(clean,rows=(changed,))
                with self.assertRaises(SettlementConflict):native_kr_buy_observation(**args,book=stale)
                with self.assertRaises(SettlementConflict):linked_native_buy_book_proof(identity=ident,symbol="005930",obs=obs,book=stale)
                altered=replace(stale,rows_sha256=raw_rows_digest(stale.rows))
                distinct=native_kr_buy_observation(**args,book=altered)
                assert distinct!=obs
                with self.assertRaises(SettlementConflict):linked_native_buy_book_proof(identity=ident,symbol="005930",obs=obs,book=altered)
            assert linked_native_buy_book_proof(identity=ident,symbol="005930",obs=obs,book=clean)==old_proof
            assert self.count(evidence)==1 and self.count(self.g.receipts)==1
            print("KR_IMMUTABLE_BUY_STANDALONE "+json.dumps(dict(wrong_sha=4,coherent_mismatch=2,restored=True,auth=False)),flush=True)
        print("KR_MUTABLE_BOOK_FIXED "+json.dumps(dict(market="KR",side="BUY",mode=mode,accepted=d is not None,
            applied=gross is not None,deny=deny,gross=str(gross) if gross is not None else None,
            whole_retained=retained,raw_retained=raw_retained,duplicate=0,fake=1,witness=w,auth=False)),flush=True)

from test_kr_native_sell_amount import NativeKRSellAmountContract
from test_kr_infinite_protection import KRInfiniteProtection
from trader.compact_core_v4.kr_receipt_runtime import IsolatedKRReceiptRuntime

class StandaloneSell(NativeKRSellAmountContract):
    def test_immutable_direct(self):
        self.make()
        d,deny,w=run_receive(smod,self.book,self.raw,{"tot_ccld_amt":"2108001"},"gross",self.receive)
        assert d and not deny and w["old_book"]!=w["new_book"]
        assert self.inbox.drain(d)==self.inbox.drain(d)=="APPLIED"
        assert self.snapshot()==((9,Decimal(2108000)),0)
        with self.engine.connect() as c:r=c.execute(sa.select(self.g.receipts)).mappings().one()
        assert r["native_kr_book_proof"]["data"]["book_rows_sha256"]==w["old_book"]
        assert r["body"]["observation"]["evidence_digest"]==w["old_row"]
        print("KR_IMMUTABLE_STANDALONE "+json.dumps(dict(gross=2108000,qty=9,source_changed=True,original_exact=True,auth=False)),flush=True)

class CapturedKODEX(KRInfiniteProtection):
    def test_original_with_external_mutation(self):
        original=IsolatedKRReceiptRuntime.receive_sell
        seen=[]
        def receive(rt,*,identity,symbol,attempt_id,client_key,broker_order_no,book):
            args=dict(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,broker_order_no=broker_order_no,book=book)
            if symbol!="122630" or not isinstance(book,NativeKRSellBook) or not book.complete or len(book.rows)!=1:
                return original(rt,**args)
            row=book.rows[0]
            if (row.get("pdno")!="122630" or row.get("sll_buy_dvsn_cd")!="01" or row.get("ord_dvsn_cd")!="01"
                or row.get("ord_tmd")!="125700" or int(row["tot_ccld_qty"])+int(row["rmn_qty"])!=33):
                return original(rt,**args)
            before=dict(row);old=book.rows_sha256
            d,deny,w=run_receive(smod,book,row,{"tot_ccld_amt":str(int(row["tot_ccld_amt"])+1)},"gross",
                lambda:original(rt,**args))
            assert d and not deny and w["old_book"]==old!=w["new_book"]
            with rt.engine.connect() as c:
                p=c.execute(sa.select(rt.g.receipts.c.native_kr_book_proof).where(rt.g.receipts.c.digest==d)).scalar_one()
            assert p["data"]["row"]==before and p["data"]["book_rows_sha256"]==old
            seen.append(int(before["tot_ccld_qty"]))
            return d
        with patch.object(IsolatedKRReceiptRuntime,"receive_sell",receive):
            self.test_kodex_original_partial_then_final_after_close_restart()
        assert seen==[12,12,33]
        print("KR_IMMUTABLE_KODEX "+json.dumps(dict(partial_final=seen,original_gross=1913999,original_raw=True,after_close=True,auth=False)),flush=True)

import unittest
class CanonicalBytes(unittest.TestCase):
    def test_exact_private_native_json_bytes(self):
        from datetime import date
        first={"odno":"0000000123","native":{"unicode":"한글\u2028\"\\","array":[[],{},-0.0,0,1.25,12345678901234567890,True,False,None],"empty":{}}}
        second={"odno":"124","other":{"x":[1.25,"0",[],{}]}}
        rows=(first,second)
        source=NativeKRSellBook("synthetic-account","synthetic-epoch",date(2026,12,24),"kis_authenticated_order_book",True,True,"synthetic-query",1,rows,raw_rows_digest(rows))
        canonical=json.dumps(rows,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        target=json.dumps(first,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        rec=smod._capture_native_book(source,NativeKRSellBook,"0000000123")
        assert rec.source.canonical==canonical and rec.canonical==target
        assert smod.sha256(canonical).hexdigest()==source.rows_sha256
        assert json.dumps(rec.raw(),sort_keys=True,separators=(",",":"),allow_nan=False).encode()==target
        # This is canonical byte proof only, not a claim PostgreSQL JSONB
        # preserves negative-zero or arbitrary numeric display lexemes.
        first["native"]["array"][2]=0.0
        assert rec.canonical==target and rec.source.canonical==canonical
        with self.assertRaises(ValueError):smod._capture_native_book(source,NativeKRSellBook,"0000000123")
        print("KR_IMMUTABLE_CANONICAL_BYTES "+json.dumps(dict(whole_exact=True,row_exact=True,negative_zero=True,nested=True,auth=False)),flush=True)
