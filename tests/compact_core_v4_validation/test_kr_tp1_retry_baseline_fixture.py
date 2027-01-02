"""KR selected TP1 cancelled-partial baseline: original kernel state only.
Actual isolated native first fill/cancel, no new order or committed retry.
Direct diagnostic acquire/observations are rolled back under original locks;
they are not native receipt, order, or settlement authority.
"""
from decimal import Decimal
from unittest.mock import patch
import json
import sqlalchemy as sa
from test_kr_tp1_selected_cancel_fixture import KRSelectedCancelFixture
from kr_tp1_selected_cancel_fixture import ATTEMPT,CLIENT,PARENT,one
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence

RETRY="fixture-kr-tp1-ordinal2-baseline"
NEW_CLIENT="fixture-kr-tp1-ordinal2-client-baseline"

class KRRetryBaseline(KRSelectedCancelFixture):
    def setup_cancelled_first(self):
        cap=self.prepare_candidate(True);x=self.cancel_audit;e=self.executor
        source=self.make_source(cap)
        with x.installed(),e.installed():
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",x.apply_selected(cap,source))
            native=self.fresh(3)
            a,stage=x.audit(cap,source,balance=native)
        self.assertEqual(("REMAINDER_AUDIT_ONLY",2,3,3,False,False),
            (a.status,a.confirmed_stage_fill,a.remaining_target,a.diagnostic_qty,a.order_authorized,a.stage_completed))
        self.assertEqual("TP1_INCOMPLETE_NO_DOWNSTREAM",stage.status)
        return cap,source,native

    def rows_snapshot(self,c):
        g=self.g;rt=self.rt;e=self.executor;x=self.cancel_audit
        tables=(g.actions,g.attempts,g.reservations,g.custody,g.binding,g.writer,g.balance_poll_state,
            g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs,g.local_no_send,
            g.tqqq_cancel_proofs,g.tqqq_exit_proofs,g.us_runner_proofs,g.us_runner_quote_refresh,
            self.buy.cash,self.buy.reserved,self.buy.cash_refreshes,self.buy.sell_cash_refreshes,
            rt._sell.outcomes,rt._buy.outcomes,rt._inbox.events,applications,evidence,
            e.bindings,x.cancel_source,self.registry.targets,self.probe.table)
        return tuple((tab.name,tuple(sorted((dict(row) for row in c.execute(sa.select(tab)).mappings()),key=repr))) for tab in tables)

    def claim_state(self,c,*,state,total,remaining,active,old_fill=2,attempt_state=None,new_fill=None,authoritative=None):
        g=self.g;e=self.executor
        a=one(c,g.actions,action_key=e.identity.action_key);p=one(c,g.attempts,attempt_id=ATTEMPT)
        self.assertEqual((5,state,total,remaining,active,e.scope.trading_date),
            (a["target_qty"],a["action_state"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["trade_date"]))
        self.assertEqual((1,5,CLIENT,"CANCELLED_PARTIAL_FILL",old_fill,True),
            (p["attempt_no"],p["requested_qty"],p["client_order_key"],p["attempt_state"],p["cumulative_filled_qty"],p["authoritative"]))
        t=one(c,g.attempts,attempt_id=RETRY)
        if attempt_state is None:self.assertIsNone(t)
        else:
            self.assertEqual(2,a["filled_qty_before_attempt"])
            self.assertEqual((2,3,NEW_CLIENT,attempt_state,new_fill,authoritative),
                (t["attempt_no"],t["requested_qty"],t["client_order_key"],t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"]))
        return a

    def test_actual_cancelled_original_retry_baseline_and_rollback(self):
        cap,source,balance=self.setup_cancelled_first();e=self.executor;x=self.cancel_audit;g=self.g;ident=e.identity
        h=self.custody();self.assertEqual((3,3,False),(h["holding"],h["orderable"],h["uncertain"]))
        with self.engine.begin() as c:
            # Same original writer and physical custody scope before diagnostics.
            writer=g._locked(c,g.writer,x.account,"term");custody=g._locked(c,g.custody,x.physical,"holding")
            self.assertEqual((1,h["snapshot_id"]),(writer["term"],custody["snapshot_id"]))
            self.assertEqual(2,x.verify_cancelled(c,cap,source)[4].cumulative_qty)
            before=self.rows_snapshot(c)
            self.claim_state(c,state="PARTIALLY_SATISFIED",total=2,remaining=3,active=None)
            # Actual unmodified gateway always passes fresh_validation=False
            # on this cancelled-partial route. It cannot reserve ordinal2.
            seen=[];acquire=g.claims.acquire
            def observe(*a,**kw):
                result=acquire(*a,**kw)
                seen.append((kw["fresh_validation"],kw["allow_partial_retry"],kw["_conn"] is c,result.reason))
                return result
            save=c.begin_nested()
            try:
                with patch.object(g.claims,"acquire",side_effect=observe):
                    denied=g.reserve_sell(scope=e.scope,identity=ident,symbol=e.symbol,attempt_id=RETRY,
                        client_order_key=NEW_CLIENT,qty=3,writer_term=1,custody_snapshot_id=h["snapshot_id"],
                        verified_fresh_custody=True,_kr_expected_custody=(3,3),_account_balance_clock=lambda:self.now,_conn=c)
                self.assertEqual("SEMANTIC_CLAIM_BLOCKED",denied.status)
                self.assertEqual([(False,False,True,"fresh_validation_required")],seen)
                self.claim_state(c,state="PARTIALLY_SATISFIED",total=2,remaining=3,active=None)
                self.assertIsNone(one(c,g.reservations,attempt_id=RETRY))
            finally:save.rollback()
            self.assertEqual(before,self.rows_snapshot(c))
            # Exact remainder only in the original lower claim kernel.
            # No product code path enables this direct diagnostic flag.
            save=c.begin_nested()
            try:
                wrong=acquire(ident,attempt_id=RETRY,requested_qty=2,client_order_key=NEW_CLIENT,
                    fresh_validation=True,allow_partial_retry=False,_conn=c)
                self.assertEqual((False,"remaining_target_qty_mismatch"),(wrong.acquired,wrong.reason))
                self.assertTrue(acquire(ident,attempt_id=RETRY,requested_qty=3,client_order_key=NEW_CLIENT,
                    fresh_validation=True,allow_partial_retry=False,_conn=c).acquired)
                self.claim_state(c,state="IN_FLIGHT",total=None,remaining=None,active=RETRY,attempt_state="CREATED",new_fill=None,authoritative=False)
                def observed(attempt,state,qty,authoritative=True):
                    return g.claims.record_observation(ident,attempt_id=attempt,state=state,cumulative_filled_qty=qty,authoritative=authoritative,_conn=c)
                observed(RETRY,"UNRESOLVED",None,False)
                self.claim_state(c,state="UNCERTAIN",total=None,remaining=None,active=RETRY,attempt_state="UNRESOLVED",new_fill=None,authoritative=False)
                observed(RETRY,"ACKED",0)
                self.claim_state(c,state="IN_FLIGHT",total=2,remaining=3,active=RETRY,attempt_state="ACKED",new_fill=0,authoritative=True)
                observed(RETRY,"PARTIALLY_FILLED",1)
                part=self.claim_state(c,state="PARTIALLY_SATISFIED",total=3,remaining=2,active=RETRY,attempt_state="PARTIALLY_FILLED",new_fill=1,authoritative=True)
                dup=self.rows_snapshot(c)
                observed(ATTEMPT,"PARTIALLY_FILLED",2)
                self.assertEqual(dup,self.rows_snapshot(c))
                # Novel old authoritative fill must fence, not silently
                # offset this live second attempt. This is claim-only state,
                # not actual settlement or broker fill authority.
                late=c.begin_nested()
                try:
                    observed(ATTEMPT,"PARTIALLY_FILLED",3)
                    self.claim_state(c,state="UNCERTAIN",total=4,remaining=1,active=RETRY,old_fill=3,
                        attempt_state="PARTIALLY_FILLED",new_fill=1,authoritative=True)
                finally:late.rollback()
                self.assertEqual(dup,self.rows_snapshot(c))
                observed(RETRY,"FILLED",3)
                self.claim_state(c,state="SATISFIED",total=5,remaining=0,active=None,attempt_state="FILLED",new_fill=3,authoritative=True)
                late=c.begin_nested()
                try:
                    observed(ATTEMPT,"PARTIALLY_FILLED",3)
                    self.claim_state(c,state="UNCERTAIN",total=6,remaining=None,active=None,old_fill=3,
                        attempt_state="FILLED",new_fill=3,authoritative=True)
                finally:late.rollback()
                self.assertIsNone(one(c,g.reservations,attempt_id=RETRY))
                self.assertIsNone(one(c,g.dispatch_journal,attempt_id=RETRY))
                self.assertIsNone(one(c,g.ack_bindings,attempt_id=RETRY))
                self.assertIsNone(one(c,self.rt._sell.outcomes,attempt_id=RETRY))
                self.assertEqual((3,3,False),(custody["holding"],custody["orderable"],custody["uncertain"]))
            finally:save.rollback()
            self.assertEqual(before,self.rows_snapshot(c))
            self.claim_state(c,state="PARTIALLY_SATISFIED",total=2,remaining=3,active=None)
        # The original native receipt boundary rejects absent ordinal2
        # linkage, and ordinary V2 cannot consume the typed first receipt.
        with self.engine.connect() as c:before=self.rows_snapshot(c)
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"):
            self.rt.receipts.receive_sell(identity=ident,symbol=e.symbol,attempt_id=RETRY,client_key=NEW_CLIENT,
                broker_order_no=PARENT,book=cap.book)
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_NATIVE_INTENT_UNPROVEN"):
            self.rt.receipts.drain_sell(cap.receipt)
        with self.engine.connect() as c:
            self.assertEqual(before,self.rows_snapshot(c))
            legacy=read_stage_ledger(c,g,scope=e.scope,symbol=e.symbol,cycle=ident.lifecycle_id,
                native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
            self.assertNotEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",legacy.status)
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        self.assertEqual(3,self.count(g.attempts))
        self.assertEqual("REMAINDER_AUDIT_ONLY",x.audit(cap,source,balance=balance)[0].status)
        print("KR_TP1_ORDINAL2_BASELINE",json.dumps(dict(target=5,first_partial=2,cancelled=3,remaining=3,
            original_gateway="SEMANTIC_CLAIM_BLOCKED",lower_claim_only_rollback=True,created_base2_total_null=True,
            duplicate_old_observation_nochange=True,novel_old_fill_fences=True,overfill_not_clamped=True,
            ordinal2_native_receipt_unlinked=True,committed_ordinal2_attempts=0,candidate_fake_posts=1,
            actual_real_orders=0,actual_economics_unchanged=True,legacy_stage_status=legacy.status),sort_keys=True))
