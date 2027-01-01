"""Actual existing KR balance-denial hard-stop rearm, original ACK and raw receipt."""
from datetime import datetime,timedelta
from time import perf_counter
from statistics import mean,median
from math import ceil
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from decimal import Decimal
from zoneinfo import ZoneInfo
import os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
from test_balance_denial_rearm import KRBalanceDenialRearm

class KRBalanceNativeCurrent(unittest.TestCase):
    setUp=KRBalanceDenialRearm.setUp
    tearDown=KRBalanceDenialRearm.tearDown
    connect=KRBalanceDenialRearm.connect
    restart=KRBalanceDenialRearm.restart
    count=KRBalanceDenialRearm.count
    position=KRBalanceDenialRearm.position
    contract=KRBalanceDenialRearm.contract
    claim=KRBalanceDenialRearm.claim
    reserve=KRBalanceDenialRearm.reserve
    refresh=KRBalanceDenialRearm.refresh
    retire=KRBalanceDenialRearm.retire
    rearm=KRBalanceDenialRearm.rearm

    def start(self):
        self.retire();out=self.rearm()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(self.old.identity,out.identity);self.assertEqual(10,out.qty)
        self.restart()
        p=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id="new",writer_term=1,
            custody_snapshot_id=self.fresh,verified_fresh_quote=True)
        self.assertIsNotNone(p);self.fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        self.assertEqual(["new"],self.fake.requests)
        self.ident=out.identity
        self.bound=dict(identity=self.ident,symbol="005930",attempt_id="new",client_key="client-new")
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="new")).mappings().one()
            prior=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="old")).mappings().one()
            p=c.execute(sa.select(self.g.local_no_send).where(self.g.local_no_send.c.attempt_id=="old")).mappings().one()
        self.assertEqual((prior["status"],p["reason"]),("PROVEN_NO_TRANSPORT_BALANCE","BALANCE_PRE_TRANSPORT_DENIED"))
        self.assertNotEqual(prior["snapshot_id"],j["snapshot_id"]);self.assertEqual("MARKET",j["kr_native_intent"]["order_type"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**self.bound,receipt=ack))
        self.raw=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
            ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty="4",tot_ccld_amt="376",avg_prvs="94",odno="0000000123",
            ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")
    def book(self,full=False):
        r=self.raw|({"tot_ccld_qty":"10","tot_ccld_amt":"940","rmn_qty":"0"} if full else {})
        return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-complete-native",1,(r,),raw_rows_digest((r,)))
    def receive(self,full=False):
        return self.rt.receipts.receive_sell(**self.bound,broker_order_no="0000000123",book=self.book(full))
    def state(self):
        tabs=(self.g.actions,self.g.attempts,self.g.reservations,self.g.local_no_send,self.g.dispatch_journal,
              self.g.ack_bindings,self.g.receipts,self.g.custody,self.buy.cash,self.rt.receipts.outcomes,self.rt.receipts.events,applications,evidence)
        with self.engine.connect() as c:return tuple(tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(t)).mappings())) for t in tabs)
    def check_replay(self,d,full,expected):
        before=self.state()
        if expected=="reject":
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(full)
        else:self.assertEqual(d,self.receive(full))
        self.assertEqual(before,self.state())
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(before,self.state())
    def test_real_rearm_original_current_partial_and_full_after_restart(self):
        self.start();p=self.receive();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
        mode=os.getenv("CC_V4_KR_BALANCE_RECEIPT_EXPECT","accept")
        self.check_replay(p,False,mode)
        if mode=="accept":self.replay_cost(p,False)
        f=self.receive(True);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        self.restart();self.check_replay(f,True,mode)
        if mode=="accept":self.replay_cost(f,True)
        # Historical lower watermark and explicit APPLIED drain must stay readable.
        self.check_replay(p,False,"accept")
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="005930")).mappings().one()
        self.assertEqual((a["applied_qty"],a["applied_notional"],h["holding"]),(10,Decimal(940),0))
        self.assertEqual(2,self.count(evidence));self.assertEqual(["new"],self.fake.requests)
        print("V4_KR_BALANCE_REARM_CURRENT",dict(mode=mode,partial=4,full=10,gross=940,orders=1,duplicate=0,history=True))

    def replay_cost(self,d,full):
        before=self.state();values=[];sql=[];mut=[]
        for i in range(22):
            statements=[]
            def count(c,cur,stmt,params,ctx,many):statements.append(stmt)
            sa.event.listen(self.engine,"before_cursor_execute",count)
            try:
                q=perf_counter();self.assertEqual(d,self.receive(full));elapsed=(perf_counter()-q)*1000
            finally:sa.event.remove(self.engine,"before_cursor_execute",count)
            if i>=2:
                values.append(elapsed);sql.append(len(statements));mut.append(sum(x.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for x in statements))
        self.assertEqual(before,self.state());self.assertEqual(["new"],self.fake.requests)
        xs=sorted(values);print("V4_KR_BALANCE_REARM_REPLAY_COST",dict(full=full,mean=mean(xs),p50=median(xs),
            p95=xs[ceil(.95*len(xs))-1],max=xs[-1],sql=sum(sql),dml=sum(mut),duplicate=0))

    def test_actual_current_balance_rearm_prior_contradictions(self):
        self.start();p=self.receive();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
        f=self.receive(True);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        self.restart();self.check_replay(f,True,"accept");before=self.state()
        g=self.g;j=g.dispatch_journal;o=self.rt.receipts.outcomes;e=self.rt.receipts.events
        with self.engine.connect() as c:
            old=c.execute(sa.select(o).where(o.c.attempt_id=="old")).mappings().one()
            old_j=c.execute(sa.select(j).where(j.c.attempt_id=="old")).mappings().one()
            new_j=c.execute(sa.select(j).where(j.c.attempt_id=="new")).mappings().one()
        alterations=(
            (g.local_no_send,g.local_no_send.c.attempt_id=="old",dict(reason="KR_PB1_SELL_PRETRADE_DENIED")),
            (g.local_no_send,g.local_no_send.c.attempt_id=="old",dict(order_http_attempted=True)),
            (j,j.c.attempt_id=="old",dict(status="POSSIBLE_SEND")),
            (j,j.c.attempt_id=="old",dict(snapshot_id=new_j["snapshot_id"])),
            (j,j.c.attempt_id=="old",dict(token_digest="bad")),
            (j,j.c.attempt_id=="old",dict(kr_native_intent=dict(old_j["kr_native_intent"],client_key="other"))),
            (j,j.c.attempt_id=="old",dict(kr_native_intent=dict(old_j["kr_native_intent"],submitted_at="invalid"))),
            (e,e.c.identity==old["identity"],dict(digest="bad")),
            (o,o.c.attempt_id=="old",dict(native_kr_proof=dict(old["native_kr_proof"],native_lifecycle="foreign"),
                 native_kr_proof_digest=kr_proof_digest(dict(old["native_kr_proof"],native_lifecycle="foreign")))),
            (g.reservations,g.reservations.c.attempt_id=="old",dict(filled=1)),
        )
        for table,where,values in alterations:
            with self.subTest(table=table.name,fields=tuple(values)):
                with self.engine.begin() as c:
                    prior=c.execute(sa.select(table).where(where)).mappings().one()
                    saved={k:prior[k] for k in values};c.execute(table.update().where(where).values(**values))
                try:self.check_replay(f,True,"reject")
                finally:
                    with self.engine.begin() as c:c.execute(table.update().where(where).values(**saved))
                self.assertEqual(before,self.state());self.check_replay(f,True,"accept")
        with self.engine.connect() as c:
            app=dict(c.execute(sa.select(applications)).mappings().one())
            ev=dict(c.execute(sa.select(evidence).where(evidence.c.confirmed_cumulative_qty==10)).mappings().one())
        insertions=(
            (g.ack_bindings,dict(attempt_id="old",market="KR",account=self.account,symbol="005930",side="SELL",
                trade_date=self.scope.trading_date,exchange="KRX",broker_order_no="0000000777",client_key="client-old",proof_digest="orphan"),g.ack_bindings.c.attempt_id=="old"),
            (g.receipts,dict(digest="orphan",market="KR",account=self.account,symbol="005930",attempt_id="old",body={},state="APPLIED"),g.receipts.c.digest=="orphan"),
            (g.cancel_proofs,dict(attempt_id="old",market="KR",account=self.account,trade_date=self.scope.trading_date,exchange="KRX",
                cancel_order_no="orphan-cancel",proof_digest="orphan",filled=0,cancelled=10),g.cancel_proofs.c.attempt_id=="old"),
            (applications,dict(app,settlement_key="orphan-old",client_order_key="client-old",trading_epoch_id="old-epoch"),applications.c.settlement_key=="orphan-old"),
            (evidence,dict(ev,evidence_id="orphan-old",settlement_key="orphan-old",client_order_key="client-old",trading_epoch_id="old-epoch"),evidence.c.evidence_id=="orphan-old"),
        )
        for table,values,where in insertions:
            with self.subTest(table=table.name):
                with self.engine.begin() as c:c.execute(table.insert().values(**values))
                try:self.check_replay(f,True,"reject")
                finally:
                    with self.engine.begin() as c:c.execute(table.delete().where(where))
                self.assertEqual(before,self.state());self.check_replay(f,True,"accept")
        self.check_replay(p,False,"accept")
        self.assertEqual(["new"],self.fake.requests)
        print("V4_KR_BALANCE_REARM_ADVERSE",dict(adverse=len(alterations)+len(insertions),history=True,orders=1,duplicate=0))

    def test_current_rearm_client_collision_after_native_settlement(self):
        self.start();f=self.receive(True);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        self.restart();self.check_replay(f,True,"accept");before=self.state()
        g=self.g;prior=os.getenv("CC_V4_KR_BALANCE_CLIENT_BASELINE")=="1"
        with self.engine.connect() as c:
            act=dict(c.execute(sa.select(g.actions).where(g.actions.c.action_key==self.ident.action_key)).mappings().one())
            at=dict(c.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id=="new")).mappings().one())
        # Same account, distinct epoch/cycle/action, same current client. This
        # is a contradictory stored orphan, not a new reservation/send.
        with self.engine.begin() as c:
            c.execute(g.actions.insert().values(**dict(act,action_key="e"*64,trading_epoch_id="other-epoch",
                lifecycle_id="other-cycle",active_attempt_id=None)))
            c.execute(g.attempts.insert().values(**dict(at,attempt_id="other-current-attempt",action_key="e"*64)))
        try:self.check_replay(f,True,"accept" if prior else "reject")
        finally:
            with self.engine.begin() as c:
                c.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="other-current-attempt"))
                c.execute(g.actions.delete().where(g.actions.c.action_key=="e"*64))
        self.assertEqual(before,self.state());self.check_replay(f,True,"accept")
        with self.engine.begin() as c:
            c.execute(g.ack_bindings.insert().values(attempt_id="other-current-ack",market="KR",account=self.account,
                symbol="086280",side="SELL",trade_date=self.scope.trading_date,exchange="KRX",
                broker_order_no="0000000888",client_key="client-new",proof_digest="orphan"))
        try:self.check_replay(f,True,"accept" if prior else "reject")
        finally:
            with self.engine.begin() as c:c.execute(g.ack_bindings.delete().where(g.ack_bindings.c.attempt_id=="other-current-ack"))
        self.assertEqual(before,self.state());self.check_replay(f,True,"accept")
        # Foreign account coincidence is not current scope.
        with self.engine.begin() as c:
            c.execute(g.actions.insert().values(**dict(act,action_key="e"*64,account_id="d"*64,
                trading_epoch_id="other-epoch",lifecycle_id="other-cycle",active_attempt_id=None)))
            c.execute(g.attempts.insert().values(**dict(at,attempt_id="foreign-current-attempt",action_key="e"*64)))
            c.execute(g.ack_bindings.insert().values(attempt_id="foreign-current-ack",market="KR",account="d"*64,
                symbol="086280",side="SELL",trade_date=self.scope.trading_date,exchange="KRX",
                broker_order_no="0000000888",client_key="client-new",proof_digest="foreign"))
        try:self.check_replay(f,True,"accept")
        finally:
            with self.engine.begin() as c:
                c.execute(g.ack_bindings.delete().where(g.ack_bindings.c.attempt_id=="foreign-current-ack"))
                c.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="foreign-current-attempt"))
                c.execute(g.actions.delete().where(g.actions.c.action_key=="e"*64))
        self.assertEqual(before,self.state());self.check_replay(f,True,"accept")
        self.assertEqual(["new"],self.fake.requests)
        print("V4_KR_BALANCE_REARM_CLIENT",dict(prior_false_certificates=prior,scope_conflicts=2,foreign_untouched=True,duplicate=0))
