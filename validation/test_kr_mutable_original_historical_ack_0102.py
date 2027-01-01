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

class MutableAckBaseline(KRReceiptRuntimeTest):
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
        b=self.book() if partial else self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        row=b.rows[0]
        hs=({"original_order_no":self.odno},) if amend else ()
        bundle=KRHistoricalAckBundle(self.ack,b,True,hs,amendment_history_digest(hs))
        old_row=copy.deepcopy(row);old_history=copy.deepcopy(hs);old_response=copy.deepcopy(self.ack.response)
        old_sha=b.rows_sha256;old_hsha=bundle.amendment_history_sha256
        original_digest=mod._digest
        def receipt_digest(resp):
            return original_digest(dict(intent=self.ack.intent,dispatch_token_digest=self.ack.dispatch_token_digest,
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
        old_hash=smod.raw_rows_digest
        def book_sha(rows):
            value=old_hash(rows)
            if rows is b.rows:
                assert value==old_sha
                calls.append("book")
                change_partial()
            return value
        old_history_hash=mod.amendment_history_digest
        def history_sha(rows):
            value=old_history_hash(rows)
            if rows is hs:
                assert value==old_hsha
                calls.append("amendment")
                change_amend()
            return value
        def response_sha(value):
            if isinstance(value,dict) and value.get("response") is self.ack.response and not calls:
                assert receipt_digest(value["response"])==old_receipt
                calls.append("response")
                change_response()
            return original_digest(value)
        def invoke():
            if direct:return self.rt.receipts.bind_sell_ack(**bound,receipt=self.ack)
            return self.rt.receipts.recover_sell_ack(**bound,bundle=bundle)
        hook=(patch.object(smod,"raw_rows_digest",book_sha) if mode=="partial-after-sha" else
              patch.object(mod,"amendment_history_digest",history_sha) if mode=="amend-after-sha" else
              patch.object(mod,"_digest",response_sha) if response else nullcontext())
        status=None;deny=None
        try:
            with hook:status=invoke()
        except SettlementConflict as exc:deny=str(exc)
        accepted=status=="ACK_BOUND_NO_DISPATCH"
        assert (accepted and deny is None) or (status is None and deny)
        if mode in ("historical-full","direct-normal"):assert accepted
        if mode in ("partial-control","partial-before-sha","amend-control","amend-before-sha","direct-pre-status"):assert not accepted
        if mode=="partial-after-sha":assert calls==["book"] and row!=old_row and raw_rows_digest(b.rows)!=old_sha
        elif mode=="amend-after-sha":assert calls==["amendment"] and hs!=old_history and amendment_history_digest(hs)!=old_hsha
        elif response:assert calls==["response"] and self.ack.response!=old_response and receipt_digest(self.ack.response)!=old_receipt
        else:assert not calls
        persisted=None
        with self.engine.connect() as c:
            ack=c.execute(sa.select(self.g.ack_bindings)).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="tp")).mappings().one()
            assert c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
            assert c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==0
            assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one()==0
            if accepted:
                assert ack is not None and t["attempt_state"]=="ACKED" and t["authoritative"] is True
                # Identifier remains parsed before digest, even when nested response mutated.
                assert ack["broker_order_no"]==self.odno and ack["attempt_id"]=="tp"
                current_receipt=receipt_digest(self.ack.response)
                assert ack["native_receipt_digest"]==current_receipt
                expected_proof=current_receipt if direct else original_digest(dict(intent=self.ack.intent,
                    dispatch_token_digest=self.ack.dispatch_token_digest,received_at=mod._clock(self.ack.received_at),
                    response=self.ack.response,original_row=row))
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
        if mode in ("historical-full","direct-normal"):
            assert invoke()=="ACK_ALREADY_BOUND" and self.count(self.g.ack_bindings)==1
        assert self.count(applications)==self.count(evidence)==self.count(self.g.receipts)==0
        print("KR_MUTABLE_ACK_BASELINE "+json.dumps(dict(mode=mode,path="direct" if direct else "historical",
            status=status,deny=deny,accepted=accepted,ack=persisted,source_original_book=old_sha,source_current_book=raw_rows_digest(b.rows),
            source_original_amendment=old_hsha,source_current_amendment=amendment_history_digest(hs),
            source_original_receipt=old_receipt,source_current_receipt=receipt_digest(self.ack.response),
            original_row=old_row,current_row=row,original_history=old_history,current_history=hs,
            original_response=old_response,current_response=self.ack.response,mutation_boundary=calls,
            economics_unchanged=True,fake=1,additional_fake=0,auth=False)),flush=True)
