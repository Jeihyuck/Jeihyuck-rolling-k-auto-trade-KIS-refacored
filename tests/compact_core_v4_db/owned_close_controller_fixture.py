"""Exact native isolated CLOSE controller fixture; no production transport."""
from dataclasses import replace
from datetime import date,datetime,timedelta
from decimal import Decimal
from time import monotonic,sleep
from zoneinfo import ZoneInfo
from unittest.mock import patch
import sqlalchemy as sa
import test_owned_close_late_receipt_baseline as prior
import test_owned_us_session_driver as us
import test_owned_kr_session_driver as kr
import test_us_prepared_lifecycle as lifecycle
from test_us_session_gate import at,plan
from test_us_session_runtime import receipt
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof,KRSellCashProof
from trader.execution_state import SemanticActionIdentity


class OwnedCloseFixture(prior.LateNativeCloseBaseline):
    def setup_us(self,unknown,*,normal=False,blocked=False,history=False):
        h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        h.setUp();self.addCleanup(h.doCleanups);self.addCleanup(h.tearDown)
        if normal:
            # Exact existing legal normal-day PREP/runtime plan, not an
            # early-close policy rewritten in the fixture.
            old_setup=lifecycle.PreparedLifecycle.setUp
            def normal_day(c):
                old_setup(c);c.scope=replace(c.scope,trading_date=date(2026,12,23))
            def open_am(c,holdings,expected):
                d=c.us.trading_date
                with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
                    return IsolatedPreparedUSSessionRuntime(gateway=c.g,cash_gate=c.buy,window=plan(c.us,"am"),
                        protection_window=plan(c.us,"protection_day",cutoff=at(9,30,day=d)),
                        holdings=holdings,prep_journal=c.journal,commitments=expected,clock=lambda:c.now,writer_term=1)
            old_hard=us.hard_fixture
            def scoped_witness(scope,*args,**kw):
                _,proof=old_hard(replace(scope,trading_date=date(2026,12,24)),*args,**kw)
                proof["evidence"]=proof["evidence"]|dict(scope=scope)
                proof["now"]=at(10,0,day=scope.trading_date)
                return None,proof
            with patch.object(lifecycle.PreparedLifecycle,"setUp",normal_day),patch.object(lifecycle.PreparedLifecycle,"open",open_am),patch.object(us,"hard_fixture",scoped_witness):
                h.prepare(self.n,preserve_now=True)
        else:h.prepare(self.n)
        c=h.c;rt=c.runtime;symbol=h.symbols[0]
        broker="101";attempt="a-close-known";h.seed_old(symbol,attempt,broker,bind=True)
        if unknown:h.seed_old(h.symbols[1],"b-close-unknown","102",bind=False)
        h.refresh();historical=None
        if history:
            from trader.compact_core_v4.balance_poll import refresh_pb1_custody_from_account
            from trader.compact_core_v4.recovery_sources import CustodyRow
            from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
            from test_balance_poll import witness
            prior_scope=replace(c.us,trading_date=c.us.trading_date-timedelta(days=1))
            old_clock=lambda:at(10,25,day=prior_scope.trading_date)
            sibling=h.symbols[1]
            native=refresh_pb1_custody_from_account(gateway=c.g,custody_refresh=rt._custody_refresh,
                workset=replace(rt._workset,scope=prior_scope),writer_term=1,clock=old_clock,
                read_balance=lambda scope:witness(scope,c.account,old_clock(),
                    tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in h.hp.proven)))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",native.source_status)
            snap=dict(native.snapshots)[sibling];old_identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,
                "US_STANDARD","cycle-"+sibling,"SELL:HARD_STOP_FULL_EXIT",prior_scope.trading_date)
            reserved=c.g.reserve_sell(scope=prior_scope,identity=old_identity,symbol=sibling,attempt_id="historical-close",
                client_order_key="historical-close-client",qty=10,writer_term=1,custody_snapshot_id=snap,
                verified_fresh_custody=True,_account_balance_clock=old_clock)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",reserved.status)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",IsolatedSettlementInbox(c.g,cash_gate=c.buy).bind_ack(identity=old_identity,
                symbol=sibling,attempt_id="historical-close",client_key="historical-close-client",broker_order_no="history-close-order",
                exchange="NASD",proof_digest="history-exact-ack",authoritative_ack=True))
            historical=dict(scope=prior_scope,symbol=sibling,attempt="historical-close")
            h.refresh()
        rec=h.make_recovery(blocked=blocked,block_balance=True)
        driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=rec,
            evaluate=h.evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,protection_workers=2)
        h.driver=driver;h.addCleanup(lambda:driver.stop(timeout=10));h.addCleanup(h.boundary_release.set)
        self.assertTrue(driver.start());healthy=h.symbols[2:] if (unknown or history) else h.symbols[1:]
        for s in healthy:h.push(s,100)
        h.until(lambda:all(driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in healthy))
        if blocked:self.assertTrue(h.boundary_entered.wait(10))
        cutoff=rt._protection_gate.window.market_close
        self.assertEqual((16 if normal else 13,0),(cutoff.astimezone(ZoneInfo("America/New_York")).hour,
                  cutoff.astimezone(ZoneInfo("America/New_York")).minute))
        def set_clock(v):c.now=h.now=v
        set_clock(cutoff-timedelta(seconds=1))
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        def inject(qtys=(4,10)):
            return tuple(rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                observation=receipt(ident,attempt,broker,"SELL",10,qty,"93.00"),authoritative_fill=True)
                for qty in qtys)
        return dict(market="US",rt=rt,h=h,scope=c.us,g=c.g,buy=c.buy,engine=c.engine,account=c.account,
            symbols=h.symbols,sold=symbol,attempt=attempt,client=attempt,broker=broker,exchange="NASD",
            cutoff=cutoff,set_clock=set_clock,clock=lambda:c.now,inject=inject,blocked=blocked,release=h.boundary_release,
            fake=h.fake,price=Decimal("93.00"),spendable=Decimal("1429.75"),currency="USD",
            proof=USSellCashProof,driver=driver,unknown=unknown,normal=normal,history=historical)

    def setup_kr(self,unknown,*,blocked=False):
        h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);self.addCleanup(h.tearDown)
        h.prepare(self.n);h.wave=0;symbol=h.symbols[0];rt=h.rt
        out=h.evaluate(h.manual_native(symbol,94));self.assertEqual(10,out.qty)
        broker="0000000401";client=h.ack(out.identity,symbol,out.attempt_id,broker)
        if unknown:
            other=h.evaluate(h.manual_native(h.symbols[1],94));self.assertEqual(10,other.qty)
        with h.engine.connect() as db:
            row=db.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
            submitted=row["kr_native_intent"]["submitted_at"]
        if isinstance(submitted,str):submitted=datetime.fromisoformat(submitted)
        self.assertIsNotNone(submitted.tzinfo)
        h.wave=1;driver=h.create_driver(h.evaluate,blocked=blocked);self.assertTrue(driver.start())
        healthy=h.symbols[2:] if unknown else h.symbols[1:]
        # Paired CLOSE-specific setup (not an intraday throughput test).
        # Keep every actual native symbol and unchanged canonical HOLD
        # requirement, but do not force unrelated known pre-CLOSE contention.
        for s in healthy:
            h.push(s,100)
            h.until(lambda s=s:driver.health()["protection"].get(s,{}).get("count",0)>=1)
        h.until(lambda:all(driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in healthy))
        if blocked:self.assertTrue(h.boundary_entered.wait(10))
        cutoff=rt._protection.window.market_close
        self.assertEqual((15,30),(cutoff.astimezone(ZoneInfo("Asia/Seoul")).hour,cutoff.astimezone(ZoneInfo("Asia/Seoul")).minute))
        def set_clock(v):h.t.now=h.w.now=v
        set_clock(cutoff-timedelta(seconds=1))
        def inject(qtys=(4,10)):
            digests=[]
            for qty in qtys:
                amount=qty*94
                book=h.native_book(symbol,broker,10,qty,amount,94,submit_time=submitted)
                digests.append(rt.receipts.receive_sell(identity=out.identity,symbol=symbol,
                    attempt_id=out.attempt_id,client_key=client,broker_order_no=broker,book=book))
            return tuple(digests)
        return dict(market="KR",rt=rt,h=h,scope=h.scope,g=h.g,buy=h.buy,engine=h.engine,account=h.account,
            symbols=h.symbols,sold=symbol,attempt=out.attempt_id,client=client,broker=broker,exchange="KRX",
            cutoff=cutoff,set_clock=set_clock,clock=lambda:h.t.now,inject=inject,blocked=blocked,release=h.boundary_release,
            fake=h.fake,price=Decimal(94),spendable=Decimal(1036),currency="KRW",
            proof=KRSellCashProof,driver=driver,unknown=unknown,normal=True)

    def cash_journals(self,v):
        with v["g"].engine.connect() as db:
            return db.execute(sa.select(sa.func.count()).select_from(v["buy"].sell_cash_refreshes)).scalar_one()

    def zero_state(self,v):
        c=v["g"].custody
        with v["g"].engine.connect() as db:
            return dict(db.execute(sa.select(c).where(c.c.market==v["market"],c.c.account==v["account"],
                c.c.symbol==v["sold"])).mappings().one())
