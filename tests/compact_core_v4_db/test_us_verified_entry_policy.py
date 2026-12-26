from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope,Lane
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.prep_workset import PrepLockEvidence
from trader.compact_core_v4.us_atr_evidence import USATRSelection,build_us_atr_pool
from trader.compact_core_v4.holding_ownership import verify_holdings
from trader.us.market_state_overlay import resolve_market_state_entry_block_reason,apply_intraday_overlay_to_qty
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
import test_buy_cash_gate as fixture

class VerifiedPolicyEntry(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def make(self):
        self.us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.symbol="AMGN"
        with self.engine.begin() as c:
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=500_000_000))
            c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=self.symbol,snapshot_id="snap",holding=0,orderable=0,uncertain=False))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.scope.epoch,owner="US_STANDARD",lifecycle="newAMGN",symbol=self.symbol))
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.inbox.metadata.create_all(self.engine);self.inbox.initialize(self.us,Lane.ENTRY,capacity=4,term=1)
        item,self.quote,self.now,_=build(self.us,38,symbol=self.symbol)
        self.assertEqual("QUEUED",self.inbox.offer(item))
        self.claim=self.inbox.claim_next(self.us,Lane.ENTRY,term=1)
        self.policy=dict(snapshot_at=self.now,max_snapshot_age=timedelta(seconds=15),
            prep_lock=PrepLockEvidence(self.us,(self.symbol,),(),frozenset({self.symbol}),"a"*64,True),
            holdings=verify_holdings(scope=self.us,broker_rows=(),ledger_rows=(),broker_snapshot_complete=True,ledger_scope_verified=True),
            native_guard=dict(entry_can_proceed=True,exit_can_proceed=True,guard_state="READY"),
            prep_contract=dict(contract_version="us_sector_rotation_v3",market_regime_version="us_leading_regime_v1",entry_can_proceed=True,final30_trade_ready=True,cluster_contract_ok=True,allow_new_buy=True,force_entry_block=False,status="OK",cap_violations=[],market_regime="NEUTRAL",effective_max_new_positions=2,score_nonzero_count=21,final30_scored_count=21),
            overlay=dict(market_state="NORMAL",market_regime="NEUTRAL",allow_new_buy=True,allow_ai_tech_buy=False,force_entry_block=False,intraday_market_overlay="NORMAL",intraday_rotation_overlay="NORMAL"),
            cluster_guard=dict(portfolio_cluster_guard_status="OK",blocked_clusters=[]),
            candidate=dict(symbol=self.symbol,entry_style="ENTRY_PULLBACK",position_state="NOT_HELD",theme_cluster="HEALTHCARE",sector="Healthcare",trend_score=.8,score_final=.8,rank_final30=3,atr_pct=.04,atr_status="OK"),
            available_slots=2,original_qty=2,session_execution_mode="NORMAL",timeout_entry_block=False,
            verified_policy_sources=True,original_setup_witness="fixture-native-setup",final_preflight_witness="fixture-projected-risk",
            projected_risk=dict(complete=True,snapshot_at=self.now.isoformat(),source_witness="fixture-projection",
                cluster_exposure={},cluster_caps_usd={},default_cluster_cap_usd=None,ai_combined_cap_usd=None))
        self.final_symbols=("S0","S1","AMGN","HCA",*(f"S{i}" for i in range(4,21)))
        self.atr_pool=build_us_atr_pool(self.us,[dict(symbol=s,atr_pct=.04,atr_status="OK") for s in self.final_symbols],
                                       source_digest="b"*64,verified_source=True)
        self.policy["atr_selection"]=USATRSelection(self.atr_pool,self.final_symbols,self.policy["prep_lock"])
    def refresh_atr_selection(self):
        self.policy["atr_selection"]=USATRSelection(self.atr_pool,self.final_symbols,self.policy["prep_lock"])
    def reserve(self,policy=None,**changes):
        args=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newAMGN","ENTRY",self.us.trading_date),attempt_id="a",client_order_key="a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="USD",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,quote=self.quote,now=self.now,style="ENTRY_PULLBACK",prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))|changes
        return self.handoff.reserve_us_verified_policy(self.claim,policy=policy or self.policy,**args).status
    def test_native_policy_ready_and_changed_evidence(self):
        self.make()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve())
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(self.policy|dict(original_setup_witness="changed")))
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.buy.slot_claims))
        self.assertEqual(1,self.count(self.buy.slot_budget))
    def test_prep_and_observation_and_slot_blocks(self):
        self.make(); p=self.policy
        scenarios=[
          (dict(native_guard=p["native_guard"]|dict(entry_can_proceed=False)),"US_NATIVE_SESSION_ENTRY_BLOCK"),
          (dict(session_execution_mode="EXIT_ONLY"),"US_NATIVE_SESSION_ENTRY_BLOCK"),
          (dict(timeout_entry_block=True),"US_NATIVE_SESSION_ENTRY_BLOCK"),
          (dict(prep_lock=replace(p["prep_lock"],entry_candidates=frozenset())),"US_FROZEN_ENTRY_NOT_ELIGIBLE"),
          (dict(prep_contract=p["prep_contract"]|dict(cap_violations=["HEALTHCARE"])),"US_PREP_CONTRACT_ENTRY_BLOCK"),
          (dict(prep_contract=p["prep_contract"]|dict(score_nonzero_count=20)),"US_PREP_CONTRACT_ENTRY_BLOCK"),
          (dict(prep_contract=p["prep_contract"]|dict(effective_max_new_positions=0)),"US_NEW_POSITION_LIMIT"),
          (dict(overlay=p["overlay"]|dict(effective_max_new_positions=0)),"US_NEW_POSITION_LIMIT"),
          (dict(available_slots=0),"US_NEW_POSITION_LIMIT"),
          (dict(cluster_guard=dict(portfolio_cluster_guard_status="OVER_CAP",blocked_clusters=["HEALTHCARE"])),"BLOCKED_CLUSTER_EXPOSURE"),
          (dict(snapshot_at=self.now-timedelta(seconds=16)),"US_POLICY_EVIDENCE_UNPROVEN"),
          (dict(final_preflight_witness=""),"US_POLICY_EVIDENCE_UNPROVEN")]
        for change,expected in scenarios:
            with self.subTest(change=change):self.assertEqual(expected,self.reserve(p|change))
        self.assertEqual("US_POLICY_EVIDENCE_UNPROVEN",self.reserve(verified_entry_authorized=True))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
    def test_native_market_blocks_and_quantity_parity(self):
        self.make();p=self.policy
        for change in (dict(market_regime="RISK_OFF"),dict(market_state="DEFENSE_CRASH_PENDING"),dict(allow_new_buy=False)):
            ov=p["overlay"]|change
            c=p["candidate"]
            expected=resolve_market_state_entry_block_reason(symbol=self.symbol,cluster=c["theme_cluster"],trend_score=c["trend_score"],score_final=c["score_final"],rank_final30=c["rank_final30"],position_state="NOT_HELD",overlay=ov)
            self.assertEqual(expected,self.reserve(p|dict(overlay=ov)))
        ov=p["overlay"]|dict(intraday_market_overlay="INTRADAY_CAUTION")
        qty,blocked,reason=apply_intraday_overlay_to_qty(4,"HEALTHCARE",ov)
        self.assertEqual((3,False,None),(qty,blocked,reason))
        policy=p|dict(overlay=ov,original_qty=4)
        self.assertEqual("US_NATIVE_OVERLAY_QTY_MISMATCH",self.reserve(policy,qty=4))
        self.assertEqual("US_NATIVE_OVERLAY_QTY_MISMATCH",self.reserve(policy,qty=2))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(policy,qty=qty))

    def test_native_frozen_candidates_contend_for_one_slot(self):
        self.make()
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="HCA",snapshot_id="snap",holding=0,orderable=0,uncertain=False))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="newHCA",symbol="HCA"))
        self.policy=self.policy|dict(available_slots=1,prep_lock=replace(self.policy["prep_lock"],
            hot=("AMGN","HCA"),entry_candidates=frozenset({"AMGN","HCA"})))
        self.refresh_atr_selection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        item,quote,now,_=build(self.us,38,symbol="HCA")
        self.assertEqual("QUEUED",self.inbox.offer(item))
        self.claim=self.inbox.claim_next(self.us,Lane.ENTRY,term=1)
        self.quote=quote;self.now=now
        policy=self.policy|dict(candidate=self.policy["candidate"]|dict(symbol="HCA",rank_final30=4))
        self.assertEqual("US_NEW_POSITION_SLOTS_RESERVED",self.reserve(policy,
            identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newHCA","ENTRY",self.us.trading_date),
            attempt_id="b",client_order_key="b"))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual(1,self.count(self.buy.slot_claims))

    def test_native_frozen_candidates_contend_for_cluster_dollars(self):
        self.make()
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="HCA",snapshot_id="snap",holding=0,orderable=0,uncertain=False))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="newHCA",symbol="HCA"))
        self.policy=self.policy|dict(prep_lock=replace(self.policy["prep_lock"],
            hot=("AMGN","HCA"),entry_candidates=frozenset({"AMGN","HCA"})),
            projected_risk=self.policy["projected_risk"]|dict(cluster_exposure={"HEALTHCARE":10},
                cluster_caps_usd={"HEALTHCARE":str(Decimal(10)+self.quote.ask*2)}))
        self.refresh_atr_selection()
        self.assertEqual("US_PROJECTED_EXPOSURE_UNPROVEN",self.reserve(self.policy|dict(projected_risk=None)))
        self.assertEqual("US_PROJECTED_EXPOSURE_UNPROVEN",self.reserve(self.policy|dict(projected_risk=self.policy["projected_risk"]|dict(complete=False))))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        item,quote,now,_=build(self.us,38,symbol="HCA")
        self.assertEqual("QUEUED",self.inbox.offer(item))
        self.claim=self.inbox.claim_next(self.us,Lane.ENTRY,term=1)
        self.quote=quote;self.now=now
        policy=self.policy|dict(candidate=self.policy["candidate"]|dict(symbol="HCA",rank_final30=4))
        args=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newHCA","ENTRY",self.us.trading_date),attempt_id="b",client_order_key="b")
        self.assertEqual("projected_cluster_cap_exceeded",self.reserve(policy,**args))
        self.assertEqual("US_PROJECTED_EXPOSURE_REFRESH_REQUIRED",self.reserve(policy|dict(projected_risk=policy["projected_risk"]|dict(cluster_caps_usd={"HEALTHCARE":1000})),**args))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.buy.slot_claims))


    def test_atr_invalid_and_mismatched_proof_cannot_reserve(self):
        self.make();p=self.policy
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(atr_selection=None)))
        for bad in (0,-1,None,"bad",float("nan"),float("inf")):
            self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(candidate=p["candidate"]|dict(atr_pct=bad))))
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(candidate=p["candidate"]|dict(atr_status="INSUFFICIENT_VALID_TR"))))
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(candidate=p["candidate"]|dict(atr_pct=.05))))
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(candidate=p["candidate"]|dict(rank_final30=4))))
        pool=build_us_atr_pool(self.us,[dict(symbol=s,atr_pct=0,atr_status="INSUFFICIENT_VALID_TR") for s in self.final_symbols],
                               source_digest="c"*64,verified_source=True)
        invalid=USATRSelection(pool,self.final_symbols,p["prep_lock"])
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(atr_selection=invalid)))
        self.assertEqual("US_FROZEN_ENTRY_NOT_ELIGIBLE",self.reserve(p|dict(atr_selection=invalid,prep_lock=invalid.entry_lock)))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())

    def test_native_daily_source_to_verified_reservation(self):
        from trader.compact_core_v4.us_atr_daily_source import DailyATRSource,build_pool_from_daily,required_completed_sessions
        from unittest.mock import patch
        calendar=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None);calendar.start();self.addCleanup(calendar.stop)
        self.make(); p=self.policy
        days=required_completed_sessions(self.us)
        source=DailyATRSource(self.us,"native-fixture",days,"KIS_US_DAILY",True,.25,.20)
        daily={s:[dict(symbol=s,source="KIS_US_DAILY",market="US",date=d,
                       open=Decimal("100.25")+i,high=Decimal("101.50")+i,
                       low=Decimal("99.25")+i,close=Decimal("100.75")+i)
                   for i,d in enumerate(days)] for s in self.final_symbols}
        for bar in daily[self.symbol]:
            bar["high"]=None
        invalid=USATRSelection(build_pool_from_daily(source,self.final_symbols,daily),
                               self.final_symbols,p["prep_lock"])
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(atr_selection=invalid)))
        self.assertEqual(0,self.count(self.buy.reserved))
        for i,bar in enumerate(daily[self.symbol]):
            bar["high"]=Decimal("101.50")+i
        from trader.compact_core_v4.us_prep_freeze import freeze_us_prep
        from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
        frozen=freeze_us_prep(source,self.final_symbols,daily,self.final_symbols,p["prep_lock"])
        expected=dict(expected_scope=self.us,expected_generation=source.generation,
                      expected_digest=frozen.digest,expected_source_digest=frozen.selection.pool.source_digest,
                      expected_native_lock_digest=p["prep_lock"].native_lock_digest)
        journal=IsolatedUSPrepJournal(self.engine)
        journal.metadata.create_all(self.engine)
        try:
            self.assertEqual("FROZEN",journal.freeze(frozen,**expected))
            self.engine.dispose()
            selection=IsolatedUSPrepJournal(self.engine).restore(**expected).selection
        finally:
            journal.metadata.drop_all(self.engine)
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.reserve(p|dict(atr_selection=selection)))
        candidate=p["candidate"]|dict(atr_pct=selection.pool.rows[2].value)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",
                         self.reserve(p|dict(atr_selection=selection,candidate=candidate)))
        self.assertEqual(1,self.count(self.buy.reserved))

    def test_native_selector_quality_to_verified_reservation(self):
        from tests.compact_core_v4.test_us_prep_selector import rows_for,CLUSTERS,CONSTRAINTS
        from trader.compact_core_v4.us_prep_selector import select_us_prep,bind_selected_us_prep
        from trader.compact_core_v4.us_atr_daily_source import DailyATRSource,build_pool_from_daily,required_completed_sessions
        from unittest.mock import patch
        calendar=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None);calendar.start();self.addCleanup(calendar.stop)
        from trader.compact_core_v4.us_prep_freeze import freeze_us_prep
        from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
        self.make(); p=self.policy
        days=required_completed_sessions(self.us)
        source=DailyATRSource(self.us,"selector-fixture",days,"KIS_US_DAILY",True,.25,.20)
        daily={symbol:[dict(symbol=symbol,source="KIS_US_DAILY",date=d,open=Decimal("100.25")+i,
                            high=Decimal("101.50")+i,low=Decimal("99.25")+i,close=Decimal("100.75")+i)
                       for i,d in enumerate(days)] for symbol in self.final_symbols}
        pool=build_pool_from_daily(source,self.final_symbols,daily)
        _,rows=rows_for(21)
        for i,row in enumerate(rows):
            row.update(symbol=self.final_symbols[i],trade_date=self.us.trading_date.isoformat(),
                       theme_cluster="HEALTHCARE" if self.final_symbols[i]=="AMGN" else CLUSTERS[i%len(CLUSTERS)],atr_pct=pool.rows[i].value)
        args=dict(constraints=CONSTRAINTS,rotation_regime="NEUTRAL",blocked_clusters=frozenset(),
                  standby_capacity_priority=False,verified_native_scores=True)
        below=select_us_prep(pool,rows[:8],**args)
        blocked=bind_selected_us_prep(pool,below,p["prep_lock"])
        self.assertFalse(blocked.entry_lock.entry_candidates)
        self.assertEqual("US_FROZEN_ENTRY_NOT_ELIGIBLE",self.reserve(p|dict(atr_selection=blocked,prep_lock=blocked.entry_lock)))
        self.assertEqual(0,self.count(self.buy.reserved))
        roster=select_us_prep(pool,rows,**args)
        self.assertTrue(roster.candidate_quality_ok)
        self.assertEqual(21,len(roster.final_symbols))
        selection=bind_selected_us_prep(pool,roster,p["prep_lock"])
        frozen=freeze_us_prep(source,self.final_symbols,daily,roster.final_symbols,selection.source_lock)
        self.assertEqual(selection,frozen.selection)
        expected=dict(expected_scope=self.us,expected_generation=source.generation,
                      expected_digest=frozen.digest,expected_source_digest=pool.source_digest,
                      expected_native_lock_digest=selection.source_lock.native_lock_digest)
        journal=IsolatedUSPrepJournal(self.engine)
        journal.metadata.create_all(self.engine)
        try:
            self.assertEqual("FROZEN",journal.freeze(frozen,**expected))
            self.engine.dispose()
            selection=IsolatedUSPrepJournal(self.engine).restore(**expected).selection
        finally:
            journal.metadata.drop_all(self.engine)
        candidate=p["candidate"]|dict(rank_final30=roster.final_symbols.index(self.symbol)+1,
                                      atr_pct=pool._rows_by_symbol[self.symbol].value)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(p|dict(atr_selection=selection,candidate=candidate)))
        self.assertEqual(1,self.count(self.buy.reserved))
