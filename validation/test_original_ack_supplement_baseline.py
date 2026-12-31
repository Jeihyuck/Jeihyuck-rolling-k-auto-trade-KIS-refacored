"""Actual prepared native BUY fill -> prior bound SELL ACK; historical evidence gap only."""
from test_us_prepared_lifecycle import *
from trader.compact_core_v4.buy_cash_gate import _micros
from datetime import datetime, timezone
from trader.compact_core_v4.recovery_sources import OriginalOrder,OriginalBook,OriginalBalance,CustodyRow,order_rows_digest,balance_rows_digest
from trader.compact_core_v4.boundary_recovery import RecoveryTarget,IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.original_ack_review import review_original_acks
from trader.settlement.schema import applications,evidence

class ExactOriginalAckSupplementBaseline(PreparedLifecycle):
    def setup_lineage(self,n):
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

        self.assertEqual(["a"],fake.requests)
        self.assertEqual(["sell"],fake_sell.requests)
        self.sell_identity=sell
        self.buy_identity=ident
        self.original_day=self.us.trading_date
        self.current_scope=replace(self.us,trading_date=self.us.trading_date+timedelta(days=4))
        self.review_clock=datetime.combine(self.current_scope.trading_date,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=15)
        self.target=RecoveryTarget(sell,self.symbol,"sell")
        self.cost=cost
        self.source_calls=[]
        self.book_rows=(
            OriginalOrder(self.symbol,"NASD","92","BUY",2,2,0,0,cost),
            OriginalOrder(self.symbol,"NASD","93","SELL",2,0,0,2,Decimal(0)),
        )
        self.balance_rows=tuple(CustodyRow(s,10,10) for s in self.held)+(CustodyRow(self.symbol,2,0),)
        self.assertEqual(1,self.count(applications))
        with self.engine.connect() as c:
            self.assertEqual(("BUY",2,cost),tuple(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).one()))
            self.assertEqual(("ACKED",True),tuple(c.execute(sa.select(self.g.attempts.c.attempt_state,self.g.attempts.c.authoritative).where(self.g.attempts.c.attempt_id=="sell")).one()))
    def original(self,**kw):
        self.source_calls.append(("BOOK",kw))
        self.assertEqual((self.us.market,self.account,self.original_day),(kw["market"],kw["account_scope"],kw["query_date"]))
        return OriginalBook("US",self.account,self.original_day,self.review_clock,"kis_authenticated_order_book",
            True,"source-1",2,True,True,True,True,True,self.book_rows,order_rows_digest(self.book_rows))
    def balance(self,**kw):
        self.source_calls.append(("BALANCE",kw))
        self.assertEqual((self.us.market,self.account,self.us.epoch,self.current_scope.trading_date),
            (kw["market"],kw["account_scope"],kw["epoch"],kw["trade_date"]))
        return OriginalBalance("US",self.account,self.us.epoch,self.current_scope.trading_date,
            self.review_clock,"kis_authenticated_balance",True,True,True,self.balance_rows,balance_rows_digest(self.balance_rows))
    def snap(self):
        tables=(self.g.actions,self.g.attempts,self.g.reservations,self.g.ack_bindings,self.g.dispatch_journal,self.g.custody,
            self.g.binding,self.g.writer,self.g.receipts,self.g.cancel_proofs,self.buy.reserved,self.buy.cash,self.buy.cash_refreshes,applications,evidence)
        with self.engine.connect() as c:
            return tuple(tuple(sorted(repr(dict(row)) for row in c.execute(sa.select(t)).mappings())) for t in tables)
    def prove(self,n):
        self.setup_lineage(n)
        before=self.snap()
        result=review_original_acks(self.g,scope=self.current_scope,targets=(self.target,),read_original=self.original,
            now=lambda:self.review_clock,budget=BoundaryRecoveryBudget.start("AM_START"))
        self.assertEqual("BROKER_OPEN_REVIEW",result[0].status)
        self.assertEqual((0,0,2),(result[0].local_filled,result[0].native_filled,result[0].native_open))
        self.assertEqual(["BOOK"],[x[0] for x in self.source_calls])
        # Original ACK-only diagnostic cannot report native original BUY or current custody.
        self.assertFalse(hasattr(result[0],"original_buy"))
        self.assertFalse(hasattr(result[0],"current_custody"))
        self.assertEqual(before,self.snap())
        boundary=IsolatedBoundaryRecovery(self.g,read_original=self.original,read_balance=self.balance,now=lambda:self.review_clock)
        rec=IsolatedRecoveryScheduler(self.g).run(scope=self.current_scope,owner_generation="boundary-owned",
            worker=boundary,budget=BoundaryRecoveryBudget.start("AM_START"),
            completion_budget=lambda:BoundaryRecoveryBudget.start("AM_START"))
        self.assertEqual("RECOVERY_BATCH_RECORDED",rec.finalization)
        self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),rec.outcomes)
        self.assertEqual(["BOOK","BALANCE","BOOK"],[x[0] for x in self.source_calls])
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_BASELINE",dict(holdings=n,actual_buy=2,actual_buy_applied=1,original_sell_ack=True,
            source_buy_present=True,source_current_custody_present=True,original_ack_only=True,supplement_status="ABSENT",
            boundary_owned_GETs=2,combined_existing_manual_GETs=3,additional_orders=0,economic_writes=0))
    def test_baseline5(self):self.prove(5)
    def test_baseline10(self):self.prove(10)
    def test_baseline15(self):self.prove(15)
