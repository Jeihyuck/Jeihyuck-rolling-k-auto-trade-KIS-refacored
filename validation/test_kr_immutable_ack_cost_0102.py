"""Actual same-load KR native current ACK / historical retained ACK proof cost.
No fills, native order authority or live I/O. Shared source history is synthetic.
"""
import os,json,sqlalchemy as sa
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from time import perf_counter_ns,thread_time_ns
from collections import Counter
from test_native_final_send_profile import ActualProfile
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,KRHistoricalAckBundle,amendment_history_digest
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.schema import applications,evidence

class AckPaired(ActualProfile):
    def test_paired(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["KR_ACK_COST_MODE"]
        extra=int(os.environ["KR_ACK_NOISE"]);arm=os.environ["KR_ACK_ARM"];slot=int(os.environ["KR_ACK_SLOT"])
        assert mode in ("direct","historical") and arm in ("old","candidate")
        assert mode=="historical" or extra==0
        self.setup_case(n)
        try:self.exercise_ack(n,mode,extra,arm,slot)
        finally:self.wire_end();self.cleanup_case()
    def exercise_ack(self,n,mode,extra,arm,slot):
        self.refresh();self.wire_start(self.rt,[NativeSubscription(s) for s in self.symbols])
        fake=FakeTransport("lost_ack") if mode=="historical" else FakeTransport()
        entries=[];day=self.scope.trading_date.strftime("%Y%m%d");counts=Counter();phase=["pre"]
        elapsed=[];replay=[]
        def sql(c,cur,stmt,params,ctx,many):
            counts[phase[0]+"_sql"]+=1
            counts[phase[0]+"_lock"]+=int("FOR UPDATE" in stmt.upper())
            counts[phase[0]+"_dml"]+=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))
        def econ():
            with self.engine.connect() as c:
                tables=(self.g.custody,self.buy.cash,self.g.reservations,self.g.dispatch_journal)
                return {t.name:[dict(r) for r in c.execute(sa.select(t)).mappings().all()] for t in tables}
        sa.event.listen(self.engine,"before_cursor_execute",sql)
        start=perf_counter_ns();cpu=thread_time_ns()
        try:
            for i,symbol in enumerate(self.symbols,1):
                link=self.reserve(self.claim_native(symbol,i))
                p=self.arm(link)
                assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)==("FAKE_ACK_LOST" if mode=="historical" else "FAKE_ACK_OBSERVED")
                assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
                ident,attempt,client,symbol=link;broker=f"{200+i:010d}"
                with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
                ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                    self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker},"native_extra":{"nested":[True,None,{},[]]}})
                row=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                    tot_ccld_qty="10",tot_ccld_amt="940",avg_prvs="94",odno=broker,ord_dt=day,
                    ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                    market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
                entries.append((dict(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client),ack,row))
            assert len(fake.requests)==len(set(fake.requests))==n
            if mode=="historical":
                old=tuple(dict(pdno=str(300000+i%1000),sll_buy_dvsn_cd="02" if i%2 else "01",ord_dvsn_cd="00" if i%2 else "01",
                    ord_qty="3",tot_ccld_qty="3",tot_ccld_amt="300",avg_prvs="100",odno=f"{10000+i:010d}",ord_dt=day,ord_tmd="091000",
                    market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0") for i in range(extra))
                assert all(r["ord_tmd"]<e[2]["ord_tmd"] for r in old for e in entries)
                rows=old+tuple(e[2] for e in entries)
                book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "fixture-complete-original",max(1,(len(rows)+99)//100),rows,raw_rows_digest(rows))
                history=({"original_order_no":"0000009999","fixture":"unrelated"},)
                history_sha=amendment_history_digest(history)
            before=econ()
            for args,ack,row in entries:
                if mode=="direct":call=lambda:self.rt.receipts.bind_sell_ack(**args,receipt=ack)
                else:
                    bundle=KRHistoricalAckBundle(ack,book,True,history,history_sha)
                    call=lambda:self.rt.receipts.recover_sell_ack(**args,bundle=bundle)
                phase[0]="bind";t=perf_counter_ns();cp=thread_time_ns()
                assert call()=="ACK_BOUND_NO_DISPATCH"
                elapsed.append(((perf_counter_ns()-t)/1e6,(thread_time_ns()-cp)/1e6))
                phase[0]="replay";t=perf_counter_ns();cp=thread_time_ns()
                assert call()=="ACK_ALREADY_BOUND"
                replay.append(((perf_counter_ns()-t)/1e6,(thread_time_ns()-cp)/1e6))
            phase[0]="readback"
            assert econ()==before
            with self.engine.connect() as c:
                acks=c.execute(sa.select(self.g.ack_bindings)).mappings().all()
                assert len(acks)==n
                for args,ack,row in entries:
                    d=next(x for x in acks if x["attempt_id"]==args["attempt_id"])
                    assert d["broker_order_no"]==row["odno"] and d["native_receipt_digest"]
                    a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==args["identity"].action_key)).mappings().one()
                    t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==args["attempt_id"])).mappings().one()
                    assert (a["action_state"],a["active_attempt_id"],a["cumulative_filled_qty"],a["remaining_target_qty"])==("IN_FLIGHT",args["attempt_id"],0,10)
                    assert (t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"])==("ACKED",True,0)
                assert c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
                assert c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==0
                assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one()==0
            whole=(perf_counter_ns()-start)/1e6;whole_cpu=(thread_time_ns()-cpu)/1e6
        finally:sa.event.remove(self.engine,"before_cursor_execute",sql)
        assert fake.requests==[e[0]["attempt_id"] for e in entries]
        print("KR_ACK_PAIRED "+json.dumps(dict(arm=arm,mode=mode,n=n,extra=extra,slot=slot,whole_ms=whole,whole_cpu=whole_cpu,
            bind_ms=sum(v[0] for v in elapsed),replay_ms=sum(v[0] for v in replay),bind_cpu=sum(v[1] for v in elapsed),
            replay_cpu=sum(v[1] for v in replay),bind_raw=elapsed,replay_raw=replay,sql=dict(counts),ack_count=n,fake=n,duplicate=0,econ_unchanged=True,auth=False)),flush=True)
