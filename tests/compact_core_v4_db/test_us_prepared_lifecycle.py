"""Real composed isolated V4 PREP -> native entry -> receipt -> protection -> close."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import perf_counter
import unittest
from unittest.mock import patch
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
from trader.compact_core_v4.us_prep_freeze import freeze_us_prep
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.us_atr_evidence import USATRSelection
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate,_micros
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.settlement.schema import metadata as settlement_md,applications
from tests.compact_core_v4.test_us_prep_freeze import fixture as prep_fixture,commitments
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
import test_us_verified_entry_policy as entry_fixture
from test_us_session_runtime import ack,receipt,at,plan


class PreparedLifecycle(unittest.TestCase):
    setUp=entry_fixture.VerifiedPolicyEntry.setUp
    count=entry_fixture.VerifiedPolicyEntry.count
    make=entry_fixture.VerifiedPolicyEntry.make

    def tearDown(self):
        settlement_md.drop_all(self.engine)
        if hasattr(self,"journal"):self.journal.metadata.drop_all(self.engine)
        entry_fixture.VerifiedPolicyEntry.tearDown(self)

    def holdings(self,with_buy=False):
        rows=tuple((s,"cycle-"+s,10) for s in self.held)
        if with_buy:rows+=((self.symbol,"newAMGN",2),)
        return verify_holdings(scope=self.us,
            broker_rows=tuple(BrokerHolding(self.us,s,q,q) for s,_,q in rows),
            ledger_rows=tuple(OwnershipWitness(self.us,s,"US_STANDARD",life,q) for s,life,q in rows),
            broker_snapshot_complete=True,ledger_scope_verified=True)

    def prepare(self,n=5,invalid=False,observe=False,partial=False,reselect=False):
        self.make()
        self.held=tuple("HELD%02d"%i for i in range(n))
        with self.engine.begin() as db:
            for sym in self.held:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=sym,
                    snapshot_id="held",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,
                    owner="US_STANDARD",lifecycle="cycle-"+sym,symbol=sym))
        self.inbox.metadata.drop_all(self.engine);settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.journal=IsolatedUSPrepJournal(self.engine);self.journal.metadata.drop_all(self.engine);self.journal.metadata.create_all(self.engine)
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            source,syms,daily,lock=prep_fixture(self.us,invalid=invalid)
            new=(self.symbol if s=="S2" else s for s in syms);syms=tuple(new)
            daily[self.symbol]=[dict(r,symbol=self.symbol) for r in daily.pop("S2")]
            if partial:daily[self.symbol][-1]["complete"]=False
            final=syms[:21]
            lock=replace(lock,hot=syms[:4],warm=syms[4:8],entry_candidates=frozenset() if observe else frozenset(syms[:8]))
            if reselect:
                # Native score rows predate the contradictory completion
                # marker. A valid replacement must be selected by the actual
                # existing selector, not by weakening its quality contract.
                from tests.compact_core_v4.test_us_prep_selector import rows_for,CLUSTERS,CONSTRAINTS
                from trader.compact_core_v4.us_atr_daily_source import build_pool_from_daily
                from trader.compact_core_v4.us_prep_selector import select_us_prep,bind_selected_us_prep
                daily["S21"]=[dict(row,symbol="S21") for row in daily["S1"]]
                original=build_pool_from_daily(source,syms,daily)
                daily["S0"][-1]["complete"]=False
                pool=build_pool_from_daily(source,syms,daily)
                _,rows=rows_for(22)
                for i,row in enumerate(rows):
                    symbol=syms[i]
                    row.update(symbol=symbol,trade_date=self.us.trading_date.isoformat(),
                        theme_cluster="HEALTHCARE" if symbol==self.symbol else CLUSTERS[i%len(CLUSTERS)],
                        atr_pct=original._rows_by_symbol[symbol].value)
                roster=select_us_prep(pool,rows,constraints=CONSTRAINTS,rotation_regime="NEUTRAL",
                     blocked_clusters=frozenset(),standby_capacity_priority=False,verified_native_scores=True)
                self.assertTrue(roster.candidate_quality_ok)
                self.assertNotIn("S0",roster.final_symbols)
                final=roster.final_symbols
                hot,warm=roster.observation_symbols[:4],roster.observation_symbols[4:]
                lock=replace(lock,hot=hot,warm=warm,entry_candidates=frozenset(hot+warm))
                lock=bind_selected_us_prep(pool,roster,lock).source_lock
            self.snapshot=freeze_us_prep(source,syms,daily,final,lock)
            self.expected=commitments(self.snapshot,source.generation)
            self.assertEqual("FROZEN",self.journal.freeze(self.snapshot,**self.expected))
        self.item,self.quote,self.now,_=build(self.us,38,symbol=self.symbol)
        row=next(r for r in self.snapshot.selection.pool.rows if r.symbol==self.symbol)
        self.policy=self.policy|dict(holdings=self.holdings(),prep_lock=self.snapshot.selection.entry_lock,
            atr_selection=self.snapshot.selection,candidate=self.policy["candidate"]|dict(atr_pct=row.value,atr_status=row.status,rank_final30=self.snapshot.selection.final_symbols.index(self.symbol)+1))
        self.inputs=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newAMGN","ENTRY",self.us.trading_date),
            attempt_id="a",client_order_key="a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="USD",writer_term=1,
            cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,quote=self.quote,style="ENTRY_PULLBACK",
            prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        self.runtime=self.open(self.holdings(),self.expected)
        self.inbox=self.runtime._inbox;self.inbox.metadata.create_all(self.engine)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.inbox.initialize(self.us,lane,capacity=8,term=1)
        if n:self.inbox.initialize_pb1_symbols(self.runtime.verified_workset.prep_result.workset,capacity_per_symbol=4,term=1)

    def open(self,holdings,expected):
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            return IsolatedPreparedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.us),
                holdings=holdings,prep_journal=self.journal,commitments=expected,
                clock=lambda:self.now,writer_term=1)

    @staticmethod
    def native_packet(symbol,source_at,mark,bid=None,ask=None,*,malformed=False):
        from zoneinfo import ZoneInfo
        from datetime import timedelta
        local=source_at.astimezone(ZoneInfo("America/New_York"))
        korean=source_at.astimezone(ZoneInfo("Asia/Seoul"))
        if malformed:korean+=timedelta(hours=1)
        day=local.strftime("%Y%m%d");mark=Decimal(str(mark))
        bid=Decimal(str(bid)) if bid is not None else mark
        ask=Decimal(str(ask)) if ask is not None else mark+Decimal(".01")
        fields=["DNAS"+symbol,"4",day,day,local.strftime("%H%M%S"),
            korean.strftime("%Y%m%d"),korean.strftime("%H%M%S"),"100","120","90",
            str(mark),"2","1","0.5",str(bid),str(ask)]+["10"]*9
        assert len(fields)==25
        return "0|HDFSCNT0|1|"+"^".join(fields)

    def native_quote(self,symbol,mark=100,*,bid=None,ask=None,source_age=0,malformed=False):
        from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        import test_isolated_ws_supervisor as wire
        if not hasattr(self,"proof_ingress"):
            self.proof_gate=ScopedWSOwner()
            self.proof_owner=WSOwner(self.us,"fixture-proof-owner","fixture-proof-generation",1)
            self.assertTrue(self.proof_gate.acquire(self.proof_owner,phase=WSPhase.TRADE_AM,
                subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
            subs=tuple(NativeSubscription(sym,"NASDAQ") for sym in sorted(set(self.held)|set(self.runtime._workset.entry_candidates)|{self.symbol}))
            self.proof_ingress=NativeWSIngress(self.proof_gate,self.proof_owner,subs)
            for sub in subs:
                key=sub.key("US")
                self.assertTrue(self.proof_ingress.record_sent(self.proof_owner,*key))
                self.assertEqual("ACK",self.proof_ingress.ingest(self.proof_owner,wire.ack(key),received_at=self.now).status)
        self.assertTrue(self.runtime._native_quote_fence.bind(self.proof_gate,self.proof_owner))
        frame=self.native_packet(symbol,self.now-timedelta(seconds=source_age),mark,bid,ask,malformed=malformed)
        result=self.proof_ingress.ingest(self.proof_owner,frame,received_at=self.now)
        self.assertEqual("TRADE",result.status)
        self.assertEqual(1,len(result.quotes))
        return result.quotes[0]

    def prove_current_protection(self, *, symbols=None, refresh=True, holdings=None,source_age=0,malformed=False):
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from test_balance_poll import witness
        hp=holdings or self.holdings()
        rt=self.runtime
        if refresh:
            def source(scope):
                self.proof_source_calls=getattr(self,"proof_source_calls",0)+1
                return witness(scope,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp.proven))
            if hp.pb1_symbols:
                result=rt.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
                self.protection_snaps=dict(result.snapshots)
            else:
                self.assertEqual("BALANCE_SOURCE_VERIFIED",rt.poll_balance_source(read_balance=source).status)
                self.protection_snaps={}
        if self.symbol not in hp.pb1_symbols:
            self.inputs["quote"]=self.native_quote(self.symbol,self.quote.last,bid=self.quote.bid,ask=self.quote.ask)
        for p in hp.proven:
            if p.owner!="US_STANDARD" or (symbols is not None and p.symbol not in symbols):continue
            self.proof_seq=getattr(self,"proof_seq",0)+1
            q,args=hard_fixture(self.us,100,symbol=p.symbol,cycle=p.cycle_id,qty=p.quantity,orderable=p.orderable)
            quote=self.native_quote(p.symbol,100,source_age=source_age,malformed=malformed)
            args.pop("now");args["holdings"]=hp
            if source_age:args["max_quote_age"]=timedelta(seconds=15)
            if p.symbol==self.symbol:
                # Actual synthetic terminal BUY cost from this lifecycle,
                # not a generic cost from the pre-existing holding fixture.
                args["position"]["entry_price"]=float(self.inputs["limit_price"])
                args["evidence"]["verified_entry_price"]=float(self.inputs["limit_price"])
            risk=dict(scope=self.us,symbol=p.symbol,contract_sha=args["evidence"]["contract_sha"],
                      verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=max(100.,args["position"]["entry_price"]),high_verified=True,trend_state="HEALTHY",
                trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
            self.assertEqual(("QUEUED",),rt.offer_quote(quote))
            claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
            self.assertEqual(p.symbol,claim.item.event.symbol)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(claim,**args,
                risk_witness=risk,runner_evidence=runner,custody_snapshot_id=self.protection_snaps[p.symbol]))
    def reserve(self,rt,claim,policy):
        return rt.reserve_verified_entry(claim,policy=policy,**self.inputs).status

    def restart(self,holdings,expected):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.journal=IsolatedUSPrepJournal(self.engine);self.runtime=self.open(holdings,expected);self.inbox=self.runtime._inbox
        if hasattr(self,"proof_gate"):
            self.assertTrue(self.runtime._native_quote_fence.bind(self.proof_gate,self.proof_owner))

    def test_original_unbound_runtime_accepts_alternate_self_consistent_lock(self):
        self.prepare()
        rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.us),
            workset=self.runtime.verified_workset.prep_result.workset,clock=lambda:self.now,writer_term=1)
        self.assertEqual(("QUEUED",),rt.offer_bars(((self.item.bar,self.item.window),)))
        claim=rt.claim_next(Lane.ENTRY,term=1).claim
        lock=replace(self.snapshot.selection.source_lock,native_lock_digest="f"*64)
        alternative=USATRSelection(self.snapshot.selection.pool,self.snapshot.selection.final_symbols,lock)
        alt=self.policy|dict(prep_lock=alternative.entry_lock,atr_selection=alternative)
        self.assertEqual("US_PREP_JOURNAL_COMMITMENT_UNPROVEN",self.reserve(self.runtime,claim,alt))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(rt,claim,alt))
        # Existing raw fixture route is not claimed to be removed; the bound
        # adapter may not arm its divergent reservation.
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=2,**alt)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,self.g.custody.c.revision,
                self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        proof=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(self.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        arm=dict(identity=self.inputs["identity"],symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof,entry_style=self.inputs["style"])
        self.assertIsNone(self.runtime.arm_buy(**arm,prep_policy=alt))
        self.assertIsNone(self.runtime.arm_buy(**arm,prep_policy=self.policy))

    def test_missing_corrupt_stale_and_observe_only_prep_preserves_protection(self):
        self.prepare(observe=True)
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        old=self.expected|{"expected_scope":replace(self.us,trading_date=self.us.trading_date-timedelta(days=1))}
        for expected in (None,old,self.expected|{"expected_digest":"f"*64}):
            rt=self.open(self.holdings(),expected)
            self.assertEqual((),rt.offer_bars(((self.item.bar,self.item.window),)))
            self.assertEqual(frozenset(self.held),rt.verified_workset.prep_result.workset.pb1_holdings)
        with self.engine.begin() as db:db.execute(self.journal.snapshots.update().values(payload="corrupt"))
        rt=self.open(self.holdings(),self.expected)
        self.assertEqual((),rt.offer_bars(((self.item.bar,self.item.window),)))
        q,args=hard_fixture(self.us,93,symbol=self.held[0],cycle="cycle-"+self.held[0])
        ev=replace(q.event,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),rt.offer_quote(replace(q.quote,event=ev)))
        c=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now");args["holdings"]=self.holdings()
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle-"+self.held[0],"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(c,**args,identity=ident,
            attempt_id="existing-stop",client_order_key="existing-stop",writer_term=1,custody_snapshot_id="held",verified_fresh_custody=True).status)

    def test_invalid_atr_keeps_observation_only(self):
        self.prepare(invalid=True)
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.assertEqual(0,self.count(self.buy.reserved))

    def test_partial_prior_daily_bar_fails_closed_across_prep_restart_and_protection(self):
        self.prepare(partial=True)
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertEqual("INVALID_DAILY_SOURCE",self.snapshot.selection.pool._rows_by_symbol[self.symbol].status)
        self.assertIn("S0",self.snapshot.selection.pool.valid_symbols)
        self.restart(self.holdings(),self.expected)
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.actions))
        q,args=hard_fixture(self.us,93,symbol=self.held[0],cycle="cycle-"+self.held[0])
        ev=replace(q.event,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(q.quote,event=ev)))
        c=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now");args["holdings"]=self.holdings()
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle-"+self.held[0],"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(c,**args,identity=ident,
            attempt_id="existing-stop",client_order_key="existing-stop",writer_term=1,custody_snapshot_id="held",verified_fresh_custody=True).status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.g.actions))

    def test_native_reselection_excludes_partial_bar_and_valid_sibling_can_reserve(self):
        self.prepare(reselect=True)
        self.assertEqual(21,len(self.snapshot.selection.final_symbols))
        self.assertEqual("PREP_VERIFIED",self.runtime.prep_state)
        self.restart(self.holdings(),self.expected)
        self.prove_current_protection()
        partial,_,_,_=build(self.us,38,symbol="S0")
        self.assertEqual((),self.runtime.offer_bars(((partial.bar,partial.window),)))
        self.assertEqual(("QUEUED",),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve(self.runtime,claim,self.policy))
        self.assertEqual(1,self.count(self.buy.reserved))

    def exercise(self,n):
        start=perf_counter();self.prepare(n)
        self.prove_current_protection()
        self.assertEqual("PREP_VERIFIED",self.runtime.prep_state)
        self.assertEqual(("QUEUED",),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual("US_NATIVE_SESSION_ENTRY_BLOCK",self.reserve(self.runtime,claim,self.policy|dict(session_execution_mode="EXIT_ONLY")))
        self.assertEqual("US_PREP_CONTRACT_ENTRY_BLOCK",self.reserve(self.runtime,claim,self.policy|dict(prep_contract=self.policy["prep_contract"]|{"cluster_contract_ok":False})))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=2,**self.policy)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,self.g.custody.c.revision,
                self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(self.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        ident=self.inputs["identity"]
        arm=dict(identity=ident,symbol=self.symbol,attempt_id="a",writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        self.assertIsNone(self.runtime.arm_buy(**arm))
        permit=self.runtime.arm_buy(**arm,prep_policy=self.policy,entry_style=self.inputs["style"]);self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,self.symbol,"a","a","92","BUY"))
        for q in (1,2):
            d=self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",2,q,str(self.inputs["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        cost=self.inputs["limit_price"]*2
        cashproof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,Decimal("0.25"),
            Decimal(500)-cost-Decimal("0.25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,
            symbol=self.symbol,attempt_id="a",client_key="a",proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=self.symbol,
            expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.restart(self.holdings(True),self.expected)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.now+=timedelta(minutes=2)
        q,args=hard_fixture(self.us,93,qty=2,orderable=2,symbol=self.symbol,cycle="newAMGN")
        args.pop("now");args["holdings"]=self.holdings(True)
        args["position"]["entry_price"]=float(self.inputs["limit_price"]);args["evidence"]["verified_entry_price"]=float(self.inputs["limit_price"])
        quote=self.native_quote(self.symbol,93)
        event=quote.event
        self.assertEqual(("LANE_UNPROVEN" if n==0 else "SYMBOL_UNPROVEN",),self.runtime.offer_quote(quote))
        roster=dict(identity=ident,symbol=self.symbol,attempt_id="a",client_key="a",receipt_digest=d,
                    custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_EVIDENCE_UNPROVEN",self.runtime.activate_settled_pb1_holding(**(roster|{"custody_snapshot_id":"snap"})))
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=cost+1))
        self.assertEqual("US_PB1_ROSTER_EVIDENCE_UNPROVEN",self.runtime.activate_settled_pb1_holding(**roster))
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=cost))
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=2) as pool:
            result=list(pool.map(lambda _:self.runtime.activate_settled_pb1_holding(**roster),range(2)))
        self.assertCountEqual(["US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY","US_PB1_ROSTER_ALREADY_ACTIVE"],result)
        # The actual terminal BUY/receipt and new runtime roster invalidate
        # the prior full-account coverage; a newly activated member requires
        # its own exact proof, not an inherited old aggregate.
        hp=self.holdings(True)
        def coverage_current():
            with self.engine.begin() as db:
                self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
                return self.runtime._prepared_protection.current(db,hp,1)
        self.assertIsNone(coverage_current())
        self.prove_current_protection(symbols=self.held,holdings=hp)
        self.assertIsNone(coverage_current())
        self.prove_current_protection(symbols=(self.symbol,),refresh=False,holdings=hp)
        self.assertIsNotNone(coverage_current())
        quote=self.native_quote(self.symbol,93)
        event=quote.event
        sell_snapshot=self.protection_snaps[self.symbol]
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote))
        c=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        sell=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newAMGN","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        res=dict(identity=sell,attempt_id="sell",client_order_key="sell",writer_term=1,custody_snapshot_id=sell_snapshot,verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(c,**args,**res).status)
        permit=self.runtime.arm_sell(identity=sell,symbol=self.symbol,attempt_id="sell",writer_term=1,custody_snapshot_id=sell_snapshot,verified_fresh_quote=True)
        fake_sell=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake_sell,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake_sell,verified_fresh_quote=True))
        # Retain one pending advisory for the subsequently closed symbol.
        pending=self.native_quote(self.symbol,93)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(pending))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,sell,self.symbol,"sell","sell","93","SELL"))
        for q in (1,2):
            sd=self.runtime.receipts.receive(identity=sell,symbol=self.symbol,attempt_id="sell",
                observation=receipt(sell,"sell","93","SELL",2,q,"93.00"),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(sd))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(sd))
        with self.engine.connect() as db:
            rev=db.execute(sa.select(self.g.custody.c.revision).where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.symbol)).scalar_one()
            cashrev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=self.symbol,
            expected_revision=rev,previous_snapshot_id=sell_snapshot,new_snapshot_id="postsell-holding",
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.restart(self.holdings(),self.expected)
        if n:
            other,_=hard_fixture(self.us,100,symbol=self.held[0],cycle="cycle-"+self.held[0])
            other_quote=self.native_quote(self.held[0],100)
            self.assertEqual(("QUEUED",),self.runtime.offer_quote(other_quote))
            fresh=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
            self.assertEqual(self.held[0],fresh.item.event.symbol)
        with self.engine.connect() as db:
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.inbox.events).where(
                self.inbox.events.c.symbol==self.symbol,self.inbox.events.c.state=="PENDING")).scalar_one())
        self.now=at(13,0)
        broker=FinalBrokerSnapshot(self.us,self.now,"c"*64,True,True,"USD",cashproof.spendable+Decimal("185.75"),
            tuple(FinalBrokerHolding(s,10,10) for s in self.held))
        orders=FinalOrderSnapshot(self.us,self.now,"d"*64,True,(
            FinalOrder(self.symbol,"NASD","92","BUY",2,2,0,0,cost),
            FinalOrder(self.symbol,"NASD","93","SELL",2,2,0,0,Decimal(186))))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(
            USSellCashProof(self.us,"postbuy","postsell",cashrev,1,orders,broker)))
        self.restart(self.holdings(),self.expected)
        review=dict(expected_holdings=frozenset(self.held),day_exit_symbols=frozenset(),broker_snapshot=broker,original_orders=orders)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.runtime.review_close(**review).state)
        bad=replace(orders,orders=(orders.orders[0],replace(orders.orders[1],notional=Decimal(185))))
        self.assertEqual("REVIEW_REQUIRED",self.runtime.review_close(**(review|{"original_orders":bad})).state)
        self.assertEqual(["a"],fake.requests);self.assertEqual(["sell"],fake_sell.requests)
        with self.engine.connect() as db:
            self.assertCountEqual([(2,cost),(2,Decimal(186))],db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
        print(f"V4_PREPARED_LIFECYCLE holdings={n} native_bars=38 elapsed_ms={(perf_counter()-start)*1000:.3f} duplicate_sends=0")

    def test_full_lifecycle_empty_bootstrap(self):self.exercise(0)
    def test_full_lifecycle_5(self):self.exercise(5)
    def test_full_lifecycle_10(self):self.exercise(10)
    def test_full_lifecycle_15(self):self.exercise(15)
