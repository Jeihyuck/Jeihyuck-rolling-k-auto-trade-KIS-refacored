"""Exact approved KR original/historical ACK mutable-source evidence baseline.

All records are isolated synthetic original-intent fake lost ACK, not actual HMM,
Nano or any operating history. No native credentials, physical request or economic apply.
"""
import os,json,copy
from dataclasses import replace
from unittest.mock import patch
from contextlib import nullcontext
from datetime import timedelta
import sqlalchemy as sa
from trader.compact_core_v4 import kr_ack_evidence as mod,kr_sell_native_amount as smod
from trader.compact_core_v4.kr_ack_evidence import KRHistoricalAckBundle,amendment_history_digest
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
from test_kr_receipt_runtime import KRReceiptRuntimeTest
from test_kr_session_gate import at

class ImmutableAckCandidate(KRReceiptRuntimeTest):
    def test_raw_source(self):
        mode=os.environ["KR_ACK_MUTATION_MODE"]
        self.pending()
        self.now=at(15,31);self.restart()
        bound=dict(identity=self.ident,symbol=self.symbol,attempt_id="tp",client_key="client-tp")
        assert self.qty==2 and self.t.requests==["tp"] and self.count(self.g.ack_bindings)==0
        direct=mode.startswith("direct-")
        partial=mode.startswith("partial-")
        amend=mode.startswith("amend-")
        response=mode.startswith("direct-response") or mode.startswith("historical-response")
        intent_mode=mode.endswith("intent-after")
        b=self.book() if partial else self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        row=b.rows[0]
        hs=({"original_order_no":self.odno},) if amend else ()
        bundle=KRHistoricalAckBundle(self.ack,b,True,hs,amendment_history_digest(hs))
        self.ack.response["native_extra"]={"nested":[{"raw":"original"},[],{},"한글\u2028",1.25,-0.0,True,None]}
        old_row=copy.deepcopy(row);old_history=copy.deepcopy(hs);old_response=copy.deepcopy(self.ack.response);old_intent=copy.deepcopy(self.ack.intent)
        old_sha=b.rows_sha256;old_hsha=bundle.amendment_history_sha256
        original_digest=mod._digest
        def receipt_digest(resp,intent=None):
            return original_digest(dict(intent=self.ack.intent if intent is None else intent,dispatch_token_digest=self.ack.dispatch_token_digest,
                received_at=mod._clock(self.ack.received_at),response=resp))
        old_receipt=receipt_digest(old_response);calls=[]
        def snapshot():
            with self.engine.connect() as c:
                tables=(self.g.custody,self.buy.cash,self.g.reservations,self.g.dispatch_journal,self.g.actions,self.g.attempts)
                return {t.name:[dict(r) for r in c.execute(sa.select(t)).mappings().all()] for t in tables}
        before=snapshot();econ=self.economic();assert econ==(10,0,False,False,0,None)
        def change_partial():
            row.update(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        def change_amend():
            hs[0]["original_order_no"]="0000000999"
        def change_response():
            if mode.endswith("number"):self.ack.response["output"]["ODNO"]="0000000999"
            else:self.ack.response["rt_cd"]="1"
        if mode=="partial-before-sha":change_partial()
        if mode=="amend-before-sha":change_amend()
        if mode=="direct-pre-status":self.ack.response["rt_cd"]="1"
        if mode in ("direct-pre-odno","historical-pre-odno"):self.ack.response["output"]["ODNO"]="0000000999"
        if mode=="direct-int-status":self.ack.response["rt_cd"]=0
        if mode=="direct-unsupported":self.ack.response["native_extra"]["bad_tuple"]=(1,2)
        expected_response=copy.deepcopy(self.ack.response);expected_intent=copy.deepcopy(self.ack.intent)
        expected_receipt=receipt_digest(expected_response,expected_intent)
        expected_odno="0000000999" if mode=="direct-pre-odno" else self.odno
        old_rows_capture=mod._capture_verified_native_rows
        def rows_capture(rows,expected_sha):
            private=old_rows_capture(rows,expected_sha)
            assert private is not rows or not rows
            if mode=="partial-after-sha" and rows is b.rows:
                assert raw_rows_digest(private)==old_sha
                calls.append("book");change_partial()
            if mode=="amend-after-sha" and rows is hs:
                assert amendment_history_digest(private)==old_hsha
                calls.append("amendment");change_amend()
            if mode=="historical-between-response" and rows is b.rows:
                calls.append("response-after-original");self.ack.response["output"]["ODNO"]="0000000999"
            return private
        old_copy=mod._copy_ack_json
        def during_copy(value):
            if mode=="partial-during-copy" and value is row:
                calls.append("book-copy");change_partial()
            if mode=="amend-during-copy" and hs and value is hs[0]:
                calls.append("amend-copy");change_amend()
            if mode=="direct-during-response" and value is self.ack.response:
                calls.append("response-copy");self.ack.response["rt_cd"]="1"
            return old_copy(value)
        old_capture=mod._capture_original_ack
        def captured(receipt):
            result=old_capture(receipt)
            if intent_mode:
                calls.append("intent");receipt.intent["portfolio_epoch_id"]="foreign";receipt.intent["requested_qty"]=99
            return result
        response_ids=[]
        def response_sha(value):
            if isinstance(value,dict) and "response" in value and isinstance(value["response"],dict):
                private=value["response"]
                assert private is not self.ack.response and private==expected_response
                response_ids.append(id(private))
                if response and not calls:
                    calls.append("response")
                    if mode.endswith("nested"):self.ack.response["native_extra"]["nested"][0]["raw"]="changed"
                    else:change_response()
            return original_digest(value)
        def invoke():
            if direct:return self.rt.receipts.bind_sell_ack(**bound,receipt=self.ack)
            return self.rt.receipts.recover_sell_ack(**bound,bundle=bundle)
        from contextlib import ExitStack
        hook=ExitStack()
        hook.enter_context(patch.object(mod,"_capture_verified_native_rows",rows_capture))
        hook.enter_context(patch.object(mod,"_copy_ack_json",during_copy))
        hook.enter_context(patch.object(mod,"_capture_original_ack",captured))
        hook.enter_context(patch.object(mod,"_digest",response_sha))
        status=None;deny=None
        try:
            with hook:status=invoke()
        except SettlementConflict as exc:deny=str(exc)
        accepted=status=="ACK_BOUND_NO_DISPATCH"
        assert (accepted and deny is None) or (status is None and deny)
        expected_ok=mode in ("historical-full","direct-normal","direct-response-number","direct-response-status","direct-response-nested",
                             "historical-response-number","historical-response-status","historical-response-nested","direct-intent-after",
                             "historical-intent-after","historical-between-response","direct-pre-odno","direct-int-status")
        assert accepted==expected_ok,(mode,status,deny)
        if mode in ("partial-after-sha","partial-during-copy"):
            assert row!=old_row and raw_rows_digest(b.rows)!=old_sha and calls
        elif mode in ("amend-after-sha","amend-during-copy"):
            assert hs!=old_history and amendment_history_digest(hs)!=old_hsha and calls
        elif response or mode=="historical-between-response" or mode=="direct-during-response":
            assert self.ack.response!=old_response and receipt_digest(self.ack.response,expected_intent)!=old_receipt
        elif intent_mode:assert self.ack.intent!=old_intent and calls
        if not direct and expected_ok:assert len(response_ids)==2 and response_ids[0]==response_ids[1]
        if direct and expected_ok:assert len(response_ids)==1
        persisted=None
        with self.engine.connect() as c:
            ack=c.execute(sa.select(self.g.ack_bindings)).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="tp")).mappings().one()
            action=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==self.ident.action_key)).mappings().one()
            assert c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
            assert c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==0
            assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one()==0
            if accepted:
                assert ack is not None and t["attempt_state"]=="ACKED" and t["authoritative"] is True and t["cumulative_filled_qty"]==0
                assert (action["action_state"],action["active_attempt_id"],action["cumulative_filled_qty"],action["remaining_target_qty"])==("IN_FLIGHT","tp",0,2)
                # Identifier remains parsed before digest, even when nested response mutated.
                assert ack["broker_order_no"]==expected_odno and ack["attempt_id"]=="tp"
                current_receipt=expected_receipt
                assert ack["native_receipt_digest"]==expected_receipt
                expected_proof=current_receipt if direct else original_digest(dict(intent=expected_intent,
                    dispatch_token_digest=self.ack.dispatch_token_digest,received_at=mod._clock(self.ack.received_at),
                    response=expected_response,original_row=old_row))
                assert ack["proof_digest"]==expected_proof
                persisted=dict(broker_no=ack["broker_order_no"],native_receipt_digest=ack["native_receipt_digest"],proof_digest=ack["proof_digest"],attempt_state=t["attempt_state"])
            else:assert ack is None and t["attempt_state"]=="UNRESOLVED"
        after=snapshot()
        assert self.economic()==econ and self.t.requests==["tp"]
        # Only actual isolated ACK/action attempt state may change, never cash/custody,
        # receipt, economic projection or original send journal.
        for table in (self.g.custody,self.buy.cash,self.g.reservations,self.g.dispatch_journal):
            assert after[table.name]==before[table.name],table.name
        if not accepted:assert after==before
        if mode in ("historical-full","direct-normal","direct-int-status"):
            assert invoke()=="ACK_ALREADY_BOUND" and self.count(self.g.ack_bindings)==1
        assert self.count(applications)==self.count(evidence)==self.count(self.g.receipts)==0
        print("KR_IMMUTABLE_ACK_FIXED "+json.dumps(dict(mode=mode,path="direct" if direct else "historical",
            status=status,deny=deny,accepted=accepted,ack=persisted,source_original_book=old_sha,source_current_book=raw_rows_digest(b.rows),
            source_original_amendment=old_hsha,source_current_amendment=amendment_history_digest(hs),
            source_original_receipt=old_receipt,source_current_receipt=receipt_digest(self.ack.response),
            original_row=old_row,current_row=row,original_history=old_history,current_history=hs,
            original_response=old_response,current_response=self.ack.response,mutation_boundary=calls,
            economics_unchanged=True,fake=1,additional_fake=0,auth=False)),flush=True)

from test_kr_session_runtime import KRRuntimeBuy
from test_kr_infinite_add import KRInfiniteAdd
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import metadata as settlement_metadata

def actual_buy_ack(test,rt,ident,symbol,attempt,client,broker,ack,fake,qty,mode):
    bound=dict(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client)
    original_intent=copy.deepcopy(ack.intent);original_response=copy.deepcopy(ack.response)
    expected=mod._digest(dict(intent=original_intent,dispatch_token_digest=ack.dispatch_token_digest,
        received_at=mod._clock(ack.received_at),response=original_response))
    def immutable_economics():
        with test.engine.connect() as c:
            tables=(test.g.custody,test.buy.cash,test.buy.reserved,test.g.dispatch_journal)
            return {t.name:[dict(x) for x in c.execute(sa.select(t)).mappings().all()] for t in tables}
    before=immutable_economics();calls=[];original_capture=mod._capture_original_ack
    def capture(receipt):
        result=original_capture(receipt)
        if mode!="normal":
            calls.append(mode)
            if mode=="number":ack.response["output"]["ODNO"]="999"
            elif mode=="status":ack.response["rt_cd"]="1"
            elif mode=="intent":ack.intent["portfolio_epoch_id"]="other";ack.intent["requested_qty"]=999
        return result
    with patch.object(mod,"_capture_original_ack",capture):
        status=rt.receipts.bind_buy_ack(**bound,receipt=ack)
    assert status=="BUY_ACK_BOUND_NO_DISPATCH" and calls==([] if mode=="normal" else [mode])
    assert immutable_economics()==before and fake.requests==[attempt]
    with test.engine.connect() as c:
        d=c.execute(sa.select(test.g.ack_bindings).where(test.g.ack_bindings.c.attempt_id==attempt)).mappings().one()
        a=c.execute(sa.select(test.g.actions).where(test.g.actions.c.action_key==ident.action_key)).mappings().one()
        t=c.execute(sa.select(test.g.attempts).where(test.g.attempts.c.attempt_id==attempt)).mappings().one()
        assert d["broker_order_no"]==broker and d["side"]=="BUY" and d["native_receipt_digest"]==expected and d["proof_digest"]==expected
        assert (a["action_state"],a["active_attempt_id"],a["cumulative_filled_qty"],a["remaining_target_qty"])==("IN_FLIGHT",attempt,0,qty)
        assert (t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"])==("ACKED",True,0)
    if mode=="normal":assert rt.receipts.bind_buy_ack(**bound,receipt=ack)=="BUY_ACK_ALREADY_BOUND"
    assert test.count(applications)==test.count(evidence)==test.count(test.g.receipts)==0
    print("KR_IMMUTABLE_ACK_BUY "+json.dumps(dict(owner=ident.strategy_owner,mode=mode,attempt=attempt,qty=qty,
        retained_original=True,economics_unchanged=True,fake=1,additional_fake=0,auth=False)),flush=True)

class ImmutablePB1Buy(KRRuntimeBuy):
    def test_original_ack(self):
        mode=os.environ["KR_ACK_BUY_MODE"]
        rt,ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine);self._settlement_created=True
        assert rt.reserve_verified_entry(self.claim,**args).status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        permit=rt.arm_buy(**arm);fake=FakeTransport("lost_ack")
        assert rt.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)=="FAKE_ACK_LOST"
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(milliseconds=500),
            {"rt_cd":"0","output":{"ODNO":"123"},"nested":{"a":[True,None,{},[]]}})
        actual_buy_ack(self,rt,ident,"005930","a","key-a","0000000123",ack,fake,2,mode)

class ImmutableKODEXBuy(KRInfiniteAdd):
    def tearDown(self):
        settlement_metadata.drop_all(self.engine);super().tearDown()
    def test_original_ack(self):
        mode=os.environ["KR_ACK_BUY_MODE"]
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self.now=at(10);self.fund();w,c=self.witnesses()
        assert self.reserve(self.quote_claim(52000,1),w,c).status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.restart();p=self.rt.arm_infinite_add(**arm);fake=FakeTransport("lost_ack")
        assert self.rt.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)=="FAKE_ACK_LOST"
        self.restart();assert self.rt.arm_infinite_add(**arm) is None
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
        assert (j["kr_native_intent"]["unit_no"],j["kr_native_intent"]["prior_holding"],j["kr_native_intent"]["requested_qty"])==(6,66,14)
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(seconds=1),
            {"rt_cd":"0","output":{"ODNO":"987"},"nested":{"a":[True,None,{},[]]}})
        actual_buy_ack(self,self.rt,ident,"122630","add","client-add","0000000987",ack,fake,14,mode)

import unittest
class ImmutableAckCanonical(unittest.TestCase):
    def test_private_canonical(self):
        from datetime import datetime,timezone
        value={"nested":[{"한글":"a\u2028","num":-0.0,"large":2**55+1},[],{},True,None]}
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,{"x":value},"a"*64,datetime(2026,12,24,tzinfo=timezone.utc),{"rt_cd":0,"output":{"ODNO":"123"},"x":value})
        raw=json.dumps({"intent":receipt.intent,"response":receipt.response},sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        captured=mod._capture_original_ack(receipt);assert captured.canonical==raw
        value["nested"][0]["num"]=1.0
        a=captured.private();assert mod._digest(dict(intent=a.intent,response=a.response))==mod.sha256(raw).hexdigest()
        rows=({"odno":"123","x":a.response["x"]},)
        full=mod._capture_verified_native_rows(rows,raw_rows_digest(rows))
        rows[0]["x"]["nested"][0]["large"]=0
        assert full[0]["x"]["nested"][0]["large"]==2**55+1
        cyc=[];cyc.append(cyc)
        for bad in ((1,2),cyc,{1:"bad"},float("nan")):
            with self.assertRaises(ValueError):mod._capture_original_ack(replace(receipt,response={"x":bad}))
        print("KR_IMMUTABLE_ACK_CANONICAL 1",flush=True)
