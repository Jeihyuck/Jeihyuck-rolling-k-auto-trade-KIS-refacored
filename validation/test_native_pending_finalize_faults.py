"""Real isolated native pending-delta finalize faults and original replay.

Fault SQL is injected only into the exact synthetic transaction after the
economic application UPDATE. No external broker, production schema or order.
"""
from datetime import datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from unittest.mock import patch
from threading import Event
from concurrent.futures import ThreadPoolExecutor
import os
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import applications,evidence
from trader.settlement.core import SettlementConflict
from test_native_final_send_profile import ActualProfile
import test_us_session_runtime as us

class PendingFinalizeNegative(ActualProfile):
    def source_order(self,symbol,i):
        ident,attempt,client,s=self.reserve(self.claim_native(symbol,i))
        link=(ident,attempt,client,s);p=self.arm(link)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        broker=f"{400+i:010d}"
        if self.scope.market=="KR":
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=ident,symbol=symbol,
                attempt_id=attempt,client_key=client,receipt=ack))
        else:
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.rt,ident,symbol,attempt,client,broker,"SELL"))
            j=None
        def receive(qty):
            if self.scope.market=="KR":
                row=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                    tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*94),avg_prvs="94",odno=broker,
                    ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
                    ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                    market="J",rmn_qty=str(10-qty),cncl_cfrm_qty="0",rjct_qty="0")
                book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "fixture-native-complete",1,(row,),raw_rows_digest((row,)))
                return self.rt.receipts.receive_sell(identity=ident,symbol=symbol,attempt_id=attempt,
                    client_key=client,broker_order_no=broker,book=book)
            return self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                observation=us.receipt(ident,client,broker,"SELL",10,qty,"93"),authoritative_fill=True)
        return link,receive,self.rt.receipts.drain_sell if self.scope.market=="KR" else self.rt.receipts.drain
    def snapshot(self):
        g=self.g;tables=(g.writer,g.custody,g.actions,g.attempts,g.reservations,g.dispatch_journal,g.ack_bindings,
            self.buy.cash,applications,evidence,g.receipts)
        with self.engine.connect() as c:
            return {t.name:sorted((repr(tuple(sorted(dict(row).items()))) for row in c.execute(sa.select(t)).mappings())) for t in tables}
    def apply_fault(self,link,digest,drain,mode):
        g=self.g;symbol=link[3]
        key=dict(market=self.scope.market,account=self.account);physical={**key,"symbol":symbol}
        before=self.snapshot();injected=[];tx=[]
        def inject(conn,cur,stmt,params,ctx,many):
            if not stmt.lstrip().upper().startswith("UPDATE SETTLEMENT_APPLICATIONS") or injected:return
            self.assertTrue(conn.in_transaction());injected.append(mode);tx.append(conn.get_transaction())
            if mode=="writer_epoch":
                self.assertEqual(1,conn.execute(g.writer.update().where(g._where(g.writer,key)).values(epoch="synthetic-corrupt-epoch")).rowcount)
            elif mode=="writer_delete":
                self.assertEqual(1,conn.execute(g.writer.delete().where(g._where(g.writer,key))).rowcount)
            elif mode=="custody_delete":
                self.assertEqual(1,conn.execute(g.custody.delete().where(g._where(g.custody,physical))).rowcount)
            elif mode=="receipt_body":
                self.assertEqual(1,conn.execute(g.receipts.update().where(g.receipts.c.digest==digest).values(body={})).rowcount)
            else:raise AssertionError(mode)
        sa.event.listen(self.engine,"after_cursor_execute",inject)
        try:
            with self.assertRaisesRegex(SettlementConflict,"RECEIPT_FINALIZATION_CONFLICT" if mode=="receipt_body" else "ISOLATED_WRITER_OR_CUSTODY_SCOPE_UNPROVEN"):
                drain(digest)
        finally:sa.event.remove(self.engine,"after_cursor_execute",inject)
        self.assertEqual([mode],injected);self.assertFalse(tx[0].is_active)
        self.assertEqual(before,self.snapshot())
    def check_lock(self,link,digest,drain):
        g=self.g;physical=dict(market=self.scope.market,account=self.account,symbol=link[3])
        key={k:v for k,v in physical.items() if k!="symbol"}
        before=self.snapshot();injected=[]
        # Existing #747 lock timeout is retained. Actual held receipt row
        # causes failure after new economic delta and fresh scope assertion.
        with self.engine.begin() as holder:
            holder.execute(sa.select(g.receipts).where(g.receipts.c.digest==digest).with_for_update()).one()
            def probe(conn,cur,stmt,params,ctx,many):
                if not stmt.lstrip().upper().startswith("UPDATE SETTLEMENT_APPLICATIONS") or injected:return
                injected.append("scope")
                for table,where in ((g.writer,g._where(g.writer,key)),(g.custody,g._where(g.custody,physical))):
                    try:
                        with self.engine.begin() as other:other.execute(sa.select(table).where(where).with_for_update(nowait=True)).one()
                        self.fail("economic scope lock released")
                    except sa.exc.DBAPIError as err:self.assertEqual("55P03",getattr(err.orig,"pgcode",None) or getattr(err.orig,"sqlstate",None))
            sa.event.listen(self.engine,"after_cursor_execute",probe)
            try:
                with self.assertRaises(sa.exc.DBAPIError) as cm:drain(digest,lock_timeout_ms=50)
                self.assertEqual("55P03",getattr(cm.exception.orig,"pgcode",None) or getattr(cm.exception.orig,"sqlstate",None))
            finally:sa.event.remove(self.engine,"after_cursor_execute",probe)
        self.assertEqual(["scope"],injected);self.assertEqual(before,self.snapshot())
    def legacy_pending_replay(self,digest,drain):
        # Exact already-applied evidence + retained PENDING row models former
        # split commit. Existing replay finalizer must still use original lock
        # order, not reuse an absent apply witness.
        with self.engine.begin() as db:self.assertEqual(1,db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==digest,
            self.g.receipts.c.state=="APPLIED").values(state="PENDING")).rowcount)
        before=self.snapshot();scope_calls=[]
        original=IsolatedSettlementInbox._locked_scope
        def checked(owner,conn,physical,epoch):
            scope_calls.append(id(conn));return original(owner,conn,physical,epoch)
        with patch.object(IsolatedSettlementInbox,"_locked_scope",checked):
            if hasattr(IsolatedSettlementInbox,"_recheck_final_locked_scope"):
                with patch.object(IsolatedSettlementInbox,"_recheck_final_locked_scope",side_effect=AssertionError("replayed evidence used positive apply scope proof")):
                    self.assertEqual("APPLIED",drain(digest))
            else:self.assertEqual("APPLIED",drain(digest))
        self.assertEqual(1 if self.scope.market=="KR" else 2,len(scope_calls))
        after=self.snapshot()
        for k in before:
            if k!=self.g.receipts.name:self.assertEqual(before[k],after[k])
        with self.engine.connect() as c:self.assertEqual("APPLIED",c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==digest)).scalar_one())
    def exercise_faults(self,n):
        self.refresh()
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US" else NativeSubscription(s) for s in self.symbols])
        self.fake=FakeTransport()
        modes=("writer_epoch","writer_delete","custody_delete","receipt_body","lock")
        for i,symbol in enumerate(self.symbols,1):
            link,receive,drain=self.source_order(symbol,i)
            d=receive(4)
            if i<=len(modes):
                mode=modes[i-1]
                if mode=="lock":self.check_lock(link,d,drain)
                else:self.apply_fault(link,d,drain,mode)
            self.assertEqual("APPLIED",drain(d));self.assertEqual("APPLIED",drain(d))
            if i==1:self.legacy_pending_replay(d,drain)
            d=receive(10);self.assertEqual("APPLIED",drain(d));self.assertEqual("APPLIED",drain(d))
        self.assertEqual(n,len(set(self.fake.requests)));self.assertEqual(n,len(self.fake.requests))
        with self.engine.connect() as c:
            self.assertEqual([(10,Decimal(940 if self.scope.market=="KR" else 930))]*n,c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(2*n,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
            self.assertEqual(2*n,c.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(self.g.receipts.c.state=="APPLIED")).scalar_one())
        print("NATIVE_PENDING_FINALIZE_NEGATIVE",dict(market=self.scope.market,n=n,actual_mutations=4,actual_lock55p03=True,
            prior_scope_locks_retained=True,legacy_pending_replay=True,rollback_exact=True,orders=n,duplicate=0),flush=True)
    def run_fault(self,market):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        (self.setup_case if market=="KR" else self.setup_us)(n)
        try:self.exercise_faults(n)
        finally:self.wire_end();self.cleanup_case()
    def test_kr_fault(self):self.run_fault("KR")
    def test_us_fault(self):self.run_fault("US")


from test_settlement_inbox import SettlementInboxContract
class LegacyNormalizedKR(SettlementInboxContract):
    def test_original_legacy_normalized_partial_full(self):
        if hasattr(IsolatedSettlementInbox,"_recheck_final_locked_scope"):
            with patch.object(IsolatedSettlementInbox,"_recheck_final_locked_scope",side_effect=AssertionError("legacy normalized KR entered native exact finalizer")):
                self.test_partial_then_full_and_replay_atomic()
        else:self.test_partial_then_full_and_replay_atomic()
        print("NATIVE_PENDING_LEGACY_KR_UNCHANGED",dict(partial_full=True,gross=1100,joined_scope=False),flush=True)
