"""Validation-only local KR accepted native volume watermark; no BUY consumer change."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json,os,threading,time,unittest
from unittest.mock import patch
import sqlalchemy as sa

from test_kr_native_cumulative_owner_continuity import KRVolumeContinuity
from tests.compact_core_v4.test_native_ws_ingress import ack,kr_trade
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.native_ws_trade import NativeTradeParser
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness
from trader.compact_core_v4 import buy_decision_handoff as handoff
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence

class LocalContinuity(KRVolumeContinuity):
    def current(self,s=None):
        return self.gate._read_kr_volume_observation(self.owner,s or self.target,
            now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),
            require_two_sided=True,require_exchange_clock=True)

    def exact_read(self,q,state,prior=None):
        w=self.current(q.event.symbol);self.assertIsNotNone(w)
        self.assertIs(q,w.quote);self.assertEqual(state,w.state)
        if prior is None:self.assertIsNone(w.prior_high)
        else:self.assertIs(prior,w.prior_high)
        return w

    def replay_exact(self,q,volume):
        # Exercise original SharedQuoteStore exact same event identity and
        # adapted native raw quote. Normal ingress generates fresh sequence;
        # this is the exact replay seam, not a new native event.
        f=kr_trade(q.event.symbol).split("^")
        f[1]=q.event.source_at.strftime("%H%M%S");f[2]="25";f[6]="19";f[10]="25";f[11]="24"
        f[13]=str(volume);f[33]=q.event.scope.trading_date.strftime("%Y%m%d")
        row=NativeTradeParser.parse_kr_trade("^".join(f))
        row.update(requested_symbol=q.event.symbol,source_identity="KIS_WS_PARSED_SYMBOL",
            received_at=q.event.observed_at.timestamp(),source="KIS_WEBSOCKET",shared_generation=self.owner.generation,
            acml_vol=f[13],wghn_avrg_stck_prc=f[6])
        before=self.current(q.event.symbol)
        duplicate=self.gate.publish_native_snapshot(self.owner,q.event.symbol,row,local_sequence=q.event.sequence)
        self.assertEqual(q,duplicate);self.assertIsNot(q,duplicate)
        self.assertIs(before,self.current(q.event.symbol))
        self.assertIs(q,self.current(q.event.symbol).quote)

    def advance(self):
        self.now+=timedelta(seconds=1)

    def base_case(self):
        n=int(os.environ["KR_VOLUME_LOAD"])
        self.extend(n);claim=self.opening()
        self.gate=ScopedWSOwner();self.owner_start(1)
        return n,claim

    def args(self):
        daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","new","BUY_ENTRY:ENTRY",self.scope.trading_date)
        return dict(identity=ident,attempt_id="volume",client_order_key="key-volume",qty=2,limit_price=Decimal(25),
            fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",
            verified_fresh_cash=True,verified_entry_authorized=True,gate=self.gate,bars=daily,style="ENTRY_PULLBACK",
            daily_source="fixture-native-prior",verified_daily_source=True,pivot=40.0,trigger_ok=True,setup_ok=True,
            max_quote_age=timedelta(seconds=3),policy_witness="fixture-policy-v1",kr_order_witness=KRBuyOrderWitness("portfolio-A","LIMIT",True))

    def test_local_only(self):
        n,claim=self.base_case()
        self.assertIsNone(self.current())
        first=self.read_trade(self.target,13000)
        w=self.exact_read(first,"NO_COMPARABLE_PRIOR")
        self.assertIs(first,w.high)
        self.replay_exact(first,13000)
        self.assertEqual("NO_COMPARABLE_PRIOR",self.current().state)
        self.advance();lower=self.read_trade(self.target,12345)
        w=self.exact_read(lower,"KNOWN_REGRESSION",first);self.assertIs(first,w.high)
        self.replay_exact(lower,12345)
        self.assertEqual("KNOWN_REGRESSION",self.current().state)
        self.assertTrue(self.gate.is_event_current(self.owner,first.event))
        # No price or SELL effect: existing gate.read sees exact latest price.
        self.assertIs(lower,self.gate.read(self.scope,self.target,now=self.now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True))
        self.advance();missing=self.read_trade(self.target,0)
        w=self.exact_read(missing,"CURRENT_VOLUME_UNPROVEN",first);self.assertIs(first,w.high)
        self.advance()
        # Wrong native day is rejected by original actual ingress and cannot
        # overwrite current diagnostic state/high.
        r=self.frame(self.target,99000,day=self.scope.trading_date-timedelta(days=1))
        self.assertEqual("NO_VERIFIED_TRADE",r.status);self.assertIs(missing,self.current().quote)
        self.advance()
        r=self.ingress.ingest(self.owner,ack("H0STCNT0",self.target,"1"),received_at=self.now)
        self.assertEqual("SUBSCRIPTION_REJECTED",r.status);self.assertIsNone(self.current())
        self.assertTrue(self.ingress.record_sent(self.owner,"H0STCNT0",self.target))
        self.assertEqual("ACK",self.ingress.ingest(self.owner,ack("H0STCNT0",self.target),received_at=self.now).status)
        self.assertIsNone(self.current()) # no new trade yet
        self.advance();again=self.read_trade(self.target,12345)
        self.exact_read(again,"KNOWN_REGRESSION",first)
        self.advance();recovered=self.read_trade(self.target,13000)
        self.exact_read(recovered,"NOT_LOWER_THAN_RETAINED_HIGH",first)
        self.advance();higher=self.read_trade(self.target,13500)
        self.assertIs(higher,self.exact_read(higher,"NOT_LOWER_THAN_RETAINED_HIGH",first).high)
        # Exact raw Decimal comparison beyond IEEE float integer precision.
        s=self.candidates[2];big=self.read_trade(s,9007199254740993)
        self.exact_read(big,"NO_COMPARABLE_PRIOR")
        self.advance();one_less=self.read_trade(s,9007199254740992)
        self.assertEqual(Decimal("9007199254740992"),one_less.native_cumulative_volume)
        self.exact_read(one_less,"KNOWN_REGRESSION",big)
        self.assertIs(higher,self.current().quote) # other symbol separate
        # Same runtime/pool reopen retaining local actual gate preserves state.
        self.restart();self.assertTrue(self.rt._native_quote_fence.bind(self.gate,self.owner))
        self.assertIs(higher,self.current().quote)
        old=self.owner;oldgate=self.gate
        self.assertTrue(self.gate.retire(old,verified_disconnect=True))
        self.assertIsNone(oldgate._read_kr_volume_observation(old,self.target,now=self.now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True))
        self.owner_start(2);self.advance()
        self.assertIsNone(self.current());new=self.read_trade(self.target,12345)
        self.exact_read(new,"NO_COMPARABLE_PRIOR")
        # New scope/date native feed has its own state, not inferred from old
        # day. Local synthetic source only, no holiday/session claim.
        next_scope=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=1))
        next_now=self.now+timedelta(days=1)
        next_owner=WSOwner(next_scope,"fixture","g-next-day",1)
        self.assertTrue(self.gate.acquire(next_owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        ing=NativeWSIngress(self.gate,next_owner,[NativeSubscription(self.target)])
        self.assertTrue(ing.record_sent(next_owner,"H0STCNT0",self.target))
        self.assertEqual("ACK",ing.ingest(next_owner,ack("H0STCNT0",self.target),received_at=next_now).status)
        f=kr_trade(self.target).split("^");f[1]=next_now.strftime("%H%M%S");f[13]="100";f[33]=next_scope.trading_date.strftime("%Y%m%d")
        r=ing.ingest(next_owner,"0|H0STCNT0|1|"+"^".join(f),received_at=next_now)
        self.assertEqual("TRADE",r.status)
        wn=self.gate._read_kr_volume_observation(next_owner,self.target,now=next_now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
        self.assertEqual("NO_COMPARABLE_PRIOR",wn.state);self.assertIsNone(wn.prior_high)
        # An entirely new local gate without native source is not proof.
        self.assertIsNone(ScopedWSOwner()._read_kr_volume_observation(next_owner,self.target,now=next_now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3)))
        self.assertEqual([0,0,0,0],[len(x) for x in self.target_rows()])
        sibling_ms=self.sibling_fill()
        print("KR_LOCAL_VOLUME_PREREQUISITE "+json.dumps(dict(mode="local",load=n,candidates=8,
            known_regression=True,exact_duplicate_retained=True,invalid_not_clear=True,wrong_day_rejected=True,same_gen_reack_retained=True,
            recovery_at_high=True,decimal_one_unit=True,other_symbol_separate=True,runtime_reopen_same_gate=True,
            new_generation_unknown=True,new_date_unknown=True,new_gate_unknown=True,
            target_post=0,target_reserved=0,sibling_qty=10,sibling_gross=940,sibling_ms=sibling_ms),sort_keys=True))

    def test_race(self):
        n,claim=self.base_case();mode=os.environ["KR_LOCAL_VOLUME_MODE"]
        self.assertIn(mode,("writer-wait","post-reserve"))
        self.read_trade(self.target,12000);self.advance()
        oldq=self.read_trade(self.target,13000)
        self.assertEqual("NOT_LOWER_THAN_RETAINED_HIGH",self.current().state)
        current_read=threading.Event();captured=[];worker_threads=[]
        original_proof=handoff.native_volume_proof
        def observe(*a,**k):
            result=original_proof(*a,**k)
            self.assertIs(oldq,result[0]);self.assertEqual("VERIFIED",result[1]["confirmation_state"])
            captured.append(result[0]);worker_threads.append(threading.get_ident());current_read.set()
            return result
        old_seq=oldq.event.sequence
        def regression():
            self.advance();lower=self.read_trade(self.target,12345)
            w=self.exact_read(lower,"KNOWN_REGRESSION",oldq)
            self.assertGreater(lower.event.sequence,old_seq)
            self.assertTrue(self.gate.is_event_current(self.owner,oldq.event))
            return w
        blocker_edge=False
        with patch.object(handoff,"native_volume_proof",observe):
            if mode=="writer-wait":
                writer_entered=threading.Event();worker_pids=[]
                def actual_writer(conn,cursor,statement,params,context,many):
                    if (worker_threads and threading.get_ident()==worker_threads[0]
                            and self.g.writer.name in statement and "FOR UPDATE" in statement.upper()
                            and not worker_pids):
                        worker_pids.append(cursor.connection.get_backend_pid());writer_entered.set()
                sa.event.listen(self.engine,"before_cursor_execute",actual_writer)
                try:
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        with self.engine.begin() as lock:
                            blocker=lock.execute(sa.text("SELECT pg_backend_pid()")).scalar_one()
                            self.assertIsNotNone(self.g._locked(lock,self.g.writer,dict(market="KR",account=self.account),"term"))
                            future=pool.submit(self.rt.reserve_verified_entry,claim,**self.args())
                            self.assertTrue(current_read.wait(3));self.assertTrue(writer_entered.wait(3))
                            self.assertNotEqual(blocker,worker_pids[0])
                            deadline=time.monotonic()+3
                            with self.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as monitor:
                                while time.monotonic()<deadline:
                                    blocker_edge=monitor.execute(sa.text("SELECT :b=ANY(pg_blocking_pids(:w))"),
                                        dict(b=blocker,w=worker_pids[0])).scalar_one()
                                    if blocker_edge:break
                                    time.sleep(.01)
                            self.assertTrue(blocker_edge)
                            regression()
                        out=future.result(timeout=10)
                finally:
                    sa.event.remove(self.engine,"before_cursor_execute",actual_writer)
            else:
                original_reserve=self.buy.reserve_initial_buy
                events=[]
                def after_reserve(*a,**k):
                    out=original_reserve(*a,**k)
                    self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
                    self.assertTrue(current_read.is_set())
                    self.assertIsNotNone(k.get("_conn"))
                    events.append(True);regression()
                    return out
                with patch.object(self.buy,"reserve_initial_buy",after_reserve):
                    out=self.rt.reserve_verified_entry(claim,**self.args())
                self.assertEqual([True],events)
        self.assertEqual([oldq],captured)
        self.assertEqual("KNOWN_REGRESSION",self.current().state)
        # Current approved BUY consumer is deliberately unchanged; this is
        # the observed reserve-only race prerequisite, not a correction.
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        target=self.target_rows()
        self.assertEqual([1,1,0,0],[len(x) for x in target])
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        sibling_ms=self.sibling_fill()
        self.assertEqual(target,self.target_rows())
        print("KR_LOCAL_VOLUME_PREREQUISITE "+json.dumps(dict(mode=mode,load=n,candidates=8,actual_writer_block=blocker_edge,
            original_source_captured=True,newer_known_regression=True,old_event_generation_current=True,
            unchanged_reserve=out.status,target_reserved=1,target_post=0,sibling_qty=10,sibling_gross=940,
            sibling_ms=sibling_ms),sort_keys=True))
