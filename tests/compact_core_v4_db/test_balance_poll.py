"""12/28 balance_unknown burst: isolated real runtime entry points, no broker."""
from dataclasses import replace
from datetime import timedelta
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.recovery_sources import OriginalBalance, CustodyRow, balance_rows_digest
import test_kr_session_runtime as kr
import test_us_session_runtime as us


def witness(scope, account, now, rows):
    return OriginalBalance(scope.market, account, scope.epoch, scope.trading_date, now,
        "kis_authenticated_balance", True, True, True, rows, balance_rows_digest(rows))


def assert_balance_close(test,runtime,scope,holdings,attempt,client,symbol):
    """Actual runtime close review after proven denial + original balance refresh."""
    from decimal import Decimal
    from trader.compact_core_v4.close_review import FinalBrokerSnapshot, FinalBrokerHolding
    from trader.compact_core_v4.close_order_review import FinalOrder, FinalOrderSnapshot
    from trader.settlement.schema import evidence
    cutoff=(runtime._protection.window.market_close if scope.market=="KR"
            else runtime._gate.window.market_close)
    original_now=test.now
    test.now=cutoff+timedelta(seconds=1)
    original=FinalOrderSnapshot(scope,cutoff,"a"*64,True,())
    balance=FinalBrokerSnapshot(scope,cutoff,"b"*64,True,True,
        "KRW" if scope.market=="KR" else "USD",Decimal(100),
        tuple(FinalBrokerHolding(s,h,o) for s,h,o in holdings))
    def check(orders=original):
        return runtime.review_close(expected_holdings=frozenset(s for s,_,_ in holdings),
            day_exit_symbols=frozenset(),broker_snapshot=balance,original_orders=orders)
    def reasons(result):
        return {r for row in result.symbols for r in row.reasons}
    try:
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(test.engine,"before_cursor_execute",capture)
        try:
            result=check()
            test.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",result.state,result)
        finally:sa.event.remove(test.engine,"before_cursor_execute",capture)
        test.assertEqual(10 if scope.market=="KR" else 9,sum(s.startswith(("SELECT","WITH")) for s in statements))
        test.assertFalse(any(s.startswith(("UPDATE","INSERT","DELETE")) for s in statements))
        journal=test.g.dispatch_journal
        with test.engine.connect() as c:
            old=c.execute(sa.select(journal).where(journal.c.attempt_id==attempt)).mappings().one()
        # A journal exists but is not trustworthy if any exact marker link changes.
        for column,bad in (("status","POSSIBLE_SEND"),("writer_term",99),
                           ("action_key","bad"),("snapshot_id","unrelated"),("token_digest","x"*64)):
            with test.engine.begin() as c:
                c.execute(journal.update().where(journal.c.attempt_id==attempt).values({column:bad}))
            test.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",reasons(check()))
            with test.engine.begin() as c:
                c.execute(journal.update().where(journal.c.attempt_id==attempt).values({column:old[column]}))
        with test.engine.begin() as c:
            c.execute(journal.delete().where(journal.c.attempt_id==attempt))
        test.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",reasons(check()))
        with test.engine.begin() as c:
            c.execute(journal.insert().values(**dict(old)))
        unexpected=FinalOrder(symbol,"KRX" if scope.market=="KR" else "NASD",
                             "unexpected","SELL",10,0,0,10,Decimal(0))
        test.assertIn("FINAL_ORIGINAL_ORDER_NOT_LINKED_LOCALLY",
            reasons(check(replace(original,orders=(unexpected,)))))
        # Even standalone original evidence without an application contradicts
        # no transport; there is no permission to silently ignore it.
        with test.engine.begin() as c:
            c.execute(evidence.insert().values(evidence_id="contradiction",settlement_key="unknown",
                env="practice",market=scope.market,account_scope=test.account,trading_epoch_id=scope.epoch,
                strategy_owner="PB1" if scope.market=="KR" else "US_STANDARD",
                position_cycle_id="c1" if scope.market=="KR" else "cycle",client_order_key=client,
                broker_trade_date=scope.trading_date,exchange=unexpected.exchange,
                broker_order_no="unexpected",side="SELL",evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
                evidence_digest="fixture",confirmed_cumulative_qty=1,currency=balance.currency))
        test.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",reasons(check()))
        with test.engine.begin() as c:
            c.execute(evidence.delete().where(evidence.c.evidence_id=="contradiction"))
        test.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",check().state)
    finally:test.now=original_now


class KRBalancePoll(unittest.TestCase):
    setUp = kr.KRRuntimeProtection.setUp
    tearDown = kr.KRRuntimeProtection.tearDown
    connect = kr.KRRuntimeProtection.connect
    restart = kr.KRRuntimeProtection.restart
    count = kr.KRRuntimeProtection.count
    position = kr.KRRuntimeProtection.position
    contract = kr.KRRuntimeProtection.contract
    claim = kr.KRRuntimeProtection.claim
    reserve = kr.KRRuntimeProtection.reserve

    def test_repeated_failure_burst_restart_then_fresh_source(self):
        start=self.now
        calls=[]
        def missing(scope):
            calls.append(self.now)
            raise TimeoutError("fixture balance unknown")
        # Approximate original 19 attempts in 124 seconds, no private data.
        offsets=(0,5,11,16,25,30,35,40,46,67,72,78,83,92,97,102,107,113,122)
        outcomes=[]
        for i,seconds in enumerate(offsets):
            self.now=start+timedelta(seconds=seconds)
            if i in (4,12):self.restart()
            a=self.rt.poll_balance_source(read_balance=missing)
            outcomes.append(a.status)
            self.assertIsNone(a.balance)
        self.assertEqual(5,len(calls))
        self.assertEqual(14,outcomes.count("BALANCE_RETRY_DEFERRED"))
        self.assertEqual(0,self.count(self.g.reservations))
        self.now=start+timedelta(seconds=160)
        rows=(CustodyRow("005930",10,10),CustodyRow("086280",10,10),CustodyRow("122630",66,66))
        ok=self.rt.poll_balance_source(read_balance=lambda scope:witness(scope,self.account,self.now,rows))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",ok.status)
        self.assertEqual(rows,ok.balance.rows)
        self.assertEqual(0,self.count(self.g.reservations))
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(self.g.balance_poll_state.c.failures)).scalar_one())
        # Source failure did not modify safe independent custody or claims.
        stop=self.reserve(self.claim("086280",94),"stop")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",stop.status)

    def test_local_circuit_only_does_not_increment_failures_or_extend_horizon(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        start=self.now;attempts=[]
        def source(scope):
            attempts.append(int((self.now-start).total_seconds()))
            if len(attempts)==3:
                # This is the native adapter observing an existing local
                # circuit, not another HTTP failure.
                return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=3),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
            if len(attempts)<=5:raise TimeoutError("synthetic HTTP failure")
            return witness(scope,self.account,self.now,())
        def fail_count():
            with self.engine.connect() as c:return c.execute(sa.select(self.g.balance_poll_state.c.failures)).scalar_one()
        for seconds,delay in ((0,5),(5,10)):
            self.now=start+timedelta(seconds=seconds)
            self.assertEqual(("BALANCE_SOURCE_UNVERIFIED",delay),(lambda r:(r.status,r.retry_after_seconds))(
                self.rt.poll_balance_source(read_balance=source)))
        self.assertEqual(2,fail_count())
        self.now=start+timedelta(seconds=15)
        circuit=self.rt.poll_balance_source(read_balance=source)
        self.assertEqual(("BALANCE_SOURCE_CIRCUIT_OPEN",3.0),(circuit.status,circuit.retry_after_seconds))
        self.assertEqual(2,fail_count())
        for seconds in (16,17):
            self.now=start+timedelta(seconds=seconds);self.restart()
            self.assertEqual("BALANCE_RETRY_DEFERRED",self.rt.poll_balance_source(read_balance=source).status)
        self.assertEqual([0,5,15],attempts)
        for seconds,delay,count in ((18,20,3),(38,40,4)):
            self.now=start+timedelta(seconds=seconds)
            result=self.rt.poll_balance_source(read_balance=source)
            self.assertEqual(("BALANCE_SOURCE_UNVERIFIED",delay),(result.status,result.retry_after_seconds))
            self.assertEqual(count,fail_count())
        self.now=start+timedelta(seconds=78)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(read_balance=source).status)
        self.assertEqual([0,5,15,18,38,78],attempts)
        self.assertEqual(0,fail_count())
        self.assertEqual(0,self.count(self.g.reservations))

    def test_short_local_circuit_at_failure_cap_allows_exact_release(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        start=self.now
        for t,delay in ((0,5),(5,10),(15,20),(35,40),(75,60)):
            self.now=start+timedelta(seconds=t)
            result=self.rt.poll_balance_source(read_balance=lambda scope:None)
            self.assertEqual(delay,result.retry_after_seconds)
        self.now=start+timedelta(seconds=135)
        result=self.rt.poll_balance_source(read_balance=lambda scope:BalanceCircuitWitness(
            scope,self.now,self.now+timedelta(seconds=2),"GET /uapi/domestic-stock/v1/trading/inquire-balance"))
        self.assertEqual(("BALANCE_SOURCE_CIRCUIT_OPEN",2.0),(result.status,result.retry_after_seconds))
        self.now=start+timedelta(seconds=137)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(
            read_balance=lambda scope:witness(scope,self.account,self.now,())).status)
        self.assertEqual(0,self.count(self.g.reservations))

    def test_verified_56_second_circuit_horizon_survives_restart_and_refresh(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        start=self.now; calls=[]
        def source(scope):
            calls.append(self.now)
            if len(calls)==1:
                return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
            return witness(scope,self.account,self.now,
                           (CustodyRow("005930",10,10),CustodyRow("086280",10,10)))
        first=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual(("BALANCE_SOURCE_CIRCUIT_OPEN",56.0),(first.source_status,first.retry_after_seconds))
        self.assertEqual((),first.snapshots)
        scans=[]
        def capture(c,cursor,stmt,p,ctx,m):
            if "JOIN cc_v4_iso_binding" in stmt:scans.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for n in range(1,56):
                self.now=start+timedelta(seconds=n)
                if n in (10,40):self.restart()
                retry=self.rt.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual(("BALANCE_RETRY_DEFERRED",56-n),(retry.source_status,retry.retry_after_seconds))
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual([],scans) # 55 deferred wakes, no custody/binding reread
        self.assertEqual([start],calls)
        self.assertEqual(0,self.count(self.g.reservations))
        self.now=start+timedelta(seconds=56)
        fresh=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.source_status)
        self.assertEqual(2,len(fresh.snapshots))
        self.assertEqual([start,self.now],calls)

    def test_deferred_burst_reads_once_without_writer_lock_or_bootstrap(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        start=self.now; calls=[]
        def source(scope):
            calls.append(self.now)
            if len(calls)==1:
                return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
            return witness(scope,self.account,self.now,(CustodyRow("005930",10,10),CustodyRow("086280",10,10)))
        first=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_CIRCUIT_OPEN",first.source_status)
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for n in range(1,233):
                self.now=start+timedelta(milliseconds=n*200)
                if n in (60,120,180):self.restart()
                result=self.rt.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual("BALANCE_RETRY_DEFERRED",result.source_status)
                self.assertEqual((),result.snapshots)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        reads=sum(s.startswith("SELECT") for s in statements)
        writes=sum(s.startswith(("UPDATE","INSERT","DELETE")) for s in statements)
        locks=sum("FOR UPDATE" in s for s in statements)
        print(f"BALANCE_DEFERRED_BURST wakes=232 sql={len(statements)} reads={reads} writes={writes} row_locks={locks}")
        self.assertEqual((232,232,0,0),(len(statements),reads,writes,locks))
        self.assertEqual([start],calls)
        self.now=start+timedelta(seconds=56)
        fresh=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.source_status)
        self.assertEqual(2,len(fresh.snapshots));self.assertEqual([start,self.now],calls)
        self.assertEqual(0,self.count(self.g.reservations))

    def test_concurrent_eligible_previews_only_one_source_lease(self):
        from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
        from threading import Barrier, Event
        from unittest.mock import patch
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
        gate=Barrier(2); release=Event(); calls=[]
        original=IsolatedBalancePoll._preview
        def simultaneous(obj,key):
            row=original(obj,key)
            gate.wait(timeout=8)
            return row
        def fetch(scope):
            calls.append(scope)
            if not release.wait(timeout=8):raise TimeoutError("fixture barrier")
            return witness(scope,self.account,self.now,())
        def attempt():
            return IsolatedBalancePoll(self.g,lambda:self.now).poll(scope=self.scope,writer_term=1,read_balance=fetch)
        with patch.object(IsolatedBalancePoll,"_preview",simultaneous):
            with ThreadPoolExecutor(max_workers=2) as pool:
                fs=(pool.submit(attempt),pool.submit(attempt))
                try:
                    done,_=wait(fs,timeout=8,return_when=FIRST_COMPLETED)
                    self.assertEqual(1,len(done))
                    self.assertEqual("BALANCE_READ_ACTIVE",next(iter(done)).result().status)
                finally:release.set()
                self.assertCountEqual(["BALANCE_READ_ACTIVE","BALANCE_SOURCE_VERIFIED"],[f.result().status for f in fs])
        self.assertEqual([self.scope],calls)
        self.assertEqual(1,self.count(self.g.balance_poll_state))

    def test_preview_crossing_retry_boundary_and_writer_rotation(self):
        from unittest.mock import patch
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll, BalanceCircuitWitness
        start=self.now; calls=[]
        def source(scope):
            calls.append(self.now)
            if len(calls)==1:
                return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
            return witness(scope,self.account,self.now,())
        self.assertEqual("BALANCE_SOURCE_CIRCUIT_OPEN",self.rt.poll_balance_source(read_balance=source).status)
        self.now=start+timedelta(seconds=55)
        original=IsolatedBalancePoll._preview
        def delayed(obj,key):
            row=original(obj,key)
            self.now=start+timedelta(seconds=56)
            return row
        with patch.object(IsolatedBalancePoll,"_preview",delayed):
            self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(read_balance=source).status)
        self.assertEqual([start,start+timedelta(seconds=56)],calls)
        def retired(obj,key):
            row=original(obj,key)
            with self.engine.begin() as db:
                db.execute(self.g.writer.update().where(self.g.writer.c.market=="KR",self.g.writer.c.account==self.account).values(term=2))
            return row
        with patch.object(IsolatedBalancePoll,"_preview",retired):
            self.assertEqual("BALANCE_WRITER_FENCED",self.rt.poll_balance_source(read_balance=lambda s:self.fail("stale writer fetched")).status)
        self.assertEqual(2,len(calls))

    def test_invalid_circuit_witness_cannot_extend_other_scope_or_old_read(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        for bad in ("other-endpoint","old","other-scope","past"):
            start=self.now
            def source(scope):
                candidate=BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
                if bad=="other-endpoint":return replace(candidate,endpoint="GET /uapi/domestic-stock/v1/trading/inquire-psbl-order")
                if bad=="old":return replace(candidate,observed_at=start-timedelta(seconds=1))
                if bad=="other-scope":return replace(candidate,scope=replace(scope,account="wrong"))
                return replace(candidate,retry_at=self.now)
            result=self.rt.poll_balance_source(read_balance=source)
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",result.status)
            self.assertLessEqual(result.retry_after_seconds,40)
            self.now+=timedelta(seconds=result.retry_after_seconds)
            # Success resets the counter, and does not authorize orders.
            result=self.rt.poll_balance_source(read_balance=lambda scope:witness(scope,self.account,self.now,()))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        self.assertEqual(0,self.count(self.g.reservations))

    def test_in_flight_competing_reader_and_stale_source_no_authority(self):
        start=self.now
        competing_calls=[]
        competing_status=[]
        def fetch(scope):
            competing=self.connect()
            inner=competing.poll_balance_source(read_balance=lambda s:competing_calls.append(s))
            competing_status.append(inner.status)
            # Old observation, even if complete, never becomes fresh evidence.
            return witness(scope,self.account,start-timedelta(seconds=1),())
        out=self.rt.poll_balance_source(read_balance=fetch)
        self.assertEqual(["BALANCE_READ_ACTIVE"],competing_status)
        self.assertEqual([],competing_calls)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",out.status)
        self.assertIsNone(out.balance)
        self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.g.reservations))

    def test_expired_read_cannot_overtake_newer_success(self):
        calls=[]
        def current(scope):
            calls.append("new")
            return witness(scope,self.account,self.now,())
        def delayed(scope):
            self.now+=timedelta(seconds=31)
            next_result=self.connect().poll_balance_source(read_balance=current)
            # Logical age is not evidence the physical old callback ended.
            self.assertEqual("BALANCE_READ_ACTIVE",next_result.status)
            self.assertEqual([],calls)
            return witness(scope,self.account,self.now,())
        prior=self.rt.poll_balance_source(read_balance=delayed)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",prior.status)
        self.assertIsNone(prior.balance)
        self.now+=timedelta(seconds=5)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(read_balance=current).status)
        self.assertEqual(["new"],calls)


class USBalancePoll(unittest.TestCase):
    setUp=us.MandatoryProtectionRuntime.setUp
    tearDown=us.MandatoryProtectionRuntime.tearDown
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    count=us.MandatoryProtectionRuntime.count

    def test_us_deferred_wakes_are_read_only(self):
        self.start()
        start=self.now; calls=[]
        def failed(scope):
            calls.append(scope); return None
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.runtime.poll_balance_source(read_balance=failed).status)
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for n in range(1,101):
                self.now=start+timedelta(milliseconds=40*n)
                self.assertEqual("BALANCE_RETRY_DEFERRED",self.runtime.poll_balance_source(read_balance=failed).status)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(100,len(statements))
        self.assertTrue(all(s.startswith("SELECT") and "FOR UPDATE" not in s for s in statements))
        self.assertEqual(1,len(calls))

    def test_original_scope_complete_and_current_writer_required(self):
        self.start()
        invalid=self.runtime.poll_balance_source(read_balance=lambda s:replace(
            witness(s,self.account,self.now,()),complete=False))
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",invalid.status)
        self.now+=timedelta(seconds=5)
        good=self.runtime.poll_balance_source(read_balance=lambda s:witness(s,self.account,self.now,()))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",good.status)
        with self.engine.begin() as db:
            db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
        result=self.runtime.poll_balance_source(read_balance=lambda s:self.fail("stale writer fetched"))
        self.assertEqual("BALANCE_WRITER_FENCED",result.status)
        self.assertEqual(0,self.count(self.g.actions))

class KRAccountBalanceRefresh(unittest.TestCase):
    setUp=kr.KRRuntimeProtection.setUp
    tearDown=kr.KRRuntimeProtection.tearDown
    connect=kr.KRRuntimeProtection.connect
    restart=kr.KRRuntimeProtection.restart
    count=kr.KRRuntimeProtection.count
    position=kr.KRRuntimeProtection.position
    contract=kr.KRRuntimeProtection.contract
    claim=kr.KRRuntimeProtection.claim
    reserve=kr.KRRuntimeProtection.reserve

    def rows(self):
        with self.engine.connect() as db:
            return {r["symbol"]:dict(r) for r in db.execute(sa.select(self.g.custody).where(
                self.g.custody.c.market=="KR")).mappings()}

    def test_one_native_account_read_refreshes_two_ordinary_holdings_only(self):
        calls=[]
        def source(scope):
            calls.append(scope)
            return witness(scope,self.account,self.now,(CustodyRow("005930",10,9),
                CustodyRow("086280",10,8),CustodyRow("122630",66,55)))
        before=self.rows()
        result=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual(1,len(calls))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.assertEqual((("005930","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"),
                          ("086280","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")),result.outcomes)
        final=self.rows()
        self.assertEqual((9,8),(final["005930"]["orderable"],final["086280"]["orderable"]))
        for symbol in ("005930","086280"):
            self.assertEqual(before[symbol]["revision"]+1,final[symbol]["revision"])
            self.assertEqual(before[symbol]["holding"],final[symbol]["holding"])
        self.assertEqual(before["122630"],final["122630"])
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.actions))

    def test_account_guard_single_read_per_symbol_and_no_economic_change(self):
        # Same runtime entry, 2 ordinary holdings, 1 independent KODEX row.
        before=self.rows();statements=[];calls=[]
        def record(c,cursor,stmt,params,ctx,many):
            statements.append(stmt)
        def source(scope):
            calls.append(scope)
            return witness(scope,self.account,self.now,(CustodyRow("005930",10,9),
                CustodyRow("086280",10,8),CustodyRow("122630",66,55)))
        sa.event.listen(self.engine,"before_cursor_execute",record)
        try:
            result=self.rt.refresh_pb1_balance_source(read_balance=source)
        finally:sa.event.remove(self.engine,"before_cursor_execute",record)
        guarded=("FROM cc_v4_iso_binding","FROM cc_v4_iso_reservation",
                 "FROM cc_v4_iso_buy_cash_reservation","FROM cc_v4_iso_fill_receipt")
        reads=sum(stmt.lstrip().upper().startswith("SELECT") and any(t in stmt for t in guarded)
                  for stmt in statements)
        print(f"ACCOUNT_GUARD KR: guarded_sql={reads}, total_sql={len(statements)}")
        discovery=sum("ROW_NUMBER() OVER" in stmt.upper() and "cc_v4_iso_buy_cash_reservation" in stmt for stmt in statements)
        self.assertEqual(1,discovery)
        self.assertEqual(2,reads-discovery)
        self.assertEqual(1,len(calls))
        self.assertEqual(2,len(result.snapshots))
        after=self.rows()
        self.assertEqual(before["122630"],after["122630"])
        self.assertEqual((10,10),(after["005930"]["holding"],after["086280"]["holding"]))
        self.assertEqual((9,8),(after["005930"]["orderable"],after["086280"]["orderable"]))
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.actions))

    def test_account_guard_30_holdings_one_read_each(self):
        extra=tuple(f"9{i:05d}" for i in range(28))
        with self.engine.begin() as db:
            for symbol in extra:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=symbol,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,
                    epoch=self.scope.epoch,owner="PB1",lifecycle="fixture-"+symbol,symbol=symbol))
        self.work=replace(self.work,pb1_holdings=self.work.pb1_holdings|frozenset(extra))
        self.rt=self.connect()
        calls=[];statements=[]
        def capture(c,cursor,stmt,params,ctx,many):statements.append(stmt)
        def source(scope):
            calls.append(scope)
            rows=tuple(CustodyRow(s,10,9) for s in sorted(self.work.pb1_holdings))
            return witness(scope,self.account,self.now,rows+(CustodyRow("122630",66,55),))
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:result=self.rt.refresh_pb1_balance_source(read_balance=source)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        types=("FROM cc_v4_iso_binding","FROM cc_v4_iso_reservation",
               "FROM cc_v4_iso_buy_cash_reservation","FROM cc_v4_iso_fill_receipt")
        reads=sum(stmt.lstrip().upper().startswith("SELECT") and any(t in stmt for t in types)
                  for stmt in statements)
        print(f"ACCOUNT_GUARD KR30: guarded_sql={reads}, total_sql={len(statements)}")
        discovery=sum("ROW_NUMBER() OVER" in stmt.upper() and "cc_v4_iso_buy_cash_reservation" in stmt for stmt in statements)
        self.assertEqual(1,discovery)
        self.assertEqual(30,reads-discovery)
        self.assertEqual(30,len(result.snapshots))
        self.assertEqual(1,len(calls))
        final=self.rows()
        self.assertTrue(all((final[s]["holding"],final[s]["orderable"])==(10,9) for s in self.work.pb1_holdings))
        self.assertEqual((66,66),(final["122630"]["holding"],final["122630"]["orderable"]))
        self.assertEqual(0,self.count(self.g.actions))

    def test_pending_receipt_and_active_buy_remain_symbol_isolated(self):
        # Seed conflicting durable evidence in the isolated DB, not a broker
        # action. Neither a pending receipt nor an active BUY may be cleared.
        with self.engine.begin() as db:
            db.execute(self.buy.reserved.insert().values(attempt_id="fixture-buy",market="KR",
                account=self.account,symbol="005930",epoch=self.scope.epoch,action_key="a"*64,
                client_key="fake-buy",writer_term=1,qty=1,price_micros=100,fee_micros=0,
                reserved_micros=100,currency="KRW",terminal=False))
            db.execute(self.g.receipts.insert().values(digest="b"*64,market="KR",account=self.account,
                symbol="086280",attempt_id="fixture-receipt",body={},state="PENDING"))
        before=self.rows()
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,9),CustodyRow("086280",10,8))))
        self.assertEqual((("005930","BALANCE_ACTIVE_ATTEMPT"),("086280","FILL_EVIDENCE_PENDING")),result.outcomes)
        self.assertEqual((),result.snapshots)
        self.assertEqual(before,self.rows())
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.g.receipts))

    def test_concurrent_fill_revision_missing_and_deferred_no_repair(self):
        before=self.rows()
        def source(scope):
            # Represent a different worker's newer settled custody revision
            # while the external read was in flight.
            with self.engine.begin() as db:
                db.execute(self.g.custody.update().where(self.g.custody.c.symbol=="005930").values(
                    holding=8,orderable=8,revision=1,snapshot_id="newer"))
            return witness(scope,self.account,self.now,(CustodyRow("005930",10,10),))
        result=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual((("005930","STALE_REFRESH_REVISION"),("086280","BALANCE_SYMBOL_MISSING")),result.outcomes)
        final=self.rows()
        self.assertEqual((8,8,"newer"),(final["005930"]["holding"],final["005930"]["orderable"],final["005930"]["snapshot_id"]))
        self.assertEqual(before["086280"],final["086280"])
        def failure(scope):
            raise TimeoutError("fixture source unavailable")
        failed=self.rt.refresh_pb1_balance_source(read_balance=failure)
        self.assertEqual(("BALANCE_SOURCE_UNVERIFIED",()),(failed.source_status,failed.outcomes))
        self.restart()
        deferred=self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.fail("cooldown read"))
        self.assertEqual("BALANCE_RETRY_DEFERRED",deferred.source_status)
        self.assertEqual(final,self.rows())

    def test_active_attempt_is_untouched_other_symbol_refreshes(self):
        reserved=self.reserve(self.claim("005930",94),"existing-stop")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",reserved.status)
        before=self.rows()
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,0),CustodyRow("086280",10,9))))
        self.assertEqual((("005930","BALANCE_ACTIVE_ATTEMPT"),
                          ("086280","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")),result.outcomes)
        self.assertEqual(before["005930"],self.rows()["005930"])
        self.assertEqual(1,self.count(self.g.reservations))

    def test_refreshed_snapshot_to_native_hard_stop_and_fake_send_once(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snap=dict(result.snapshots)["005930"]
        self.restart()
        out=self.reserve(self.claim("005930",94),"fresh-stop",custody_snapshot_id=snap)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        p=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id=out.attempt_id,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["fresh-stop"],fake.requests)

    def test_stale_balance_even_with_fresh_quote_and_caller_true(self):
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snapshots=dict(result.snapshots)
        self.now+=timedelta(seconds=30)
        out=self.reserve(self.claim("005930",94),"stale",custody_snapshot_id=snapshots["005930"])
        self.assertEqual("CUSTODY_UNPROVEN",out.status)
        self.assertEqual(0,self.count(self.g.reservations))
        renewed=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snap=dict(renewed.snapshots)["086280"]
        out=self.reserve(self.claim("086280",94),"other",custody_snapshot_id=snap)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)

    def test_expiry_after_arming_records_no_transport_without_releasing_attempt(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snap=dict(result.snapshots)["005930"]
        self.now+=timedelta(seconds=29)
        out=self.reserve(self.claim("005930",94),"late-send",custody_snapshot_id=snap)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        permit=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id=out.attempt_id,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        fake=FakeTransport()
        self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.restart()
        with self.engine.connect() as db:
            self.assertEqual("PROVEN_NO_TRANSPORT_BALANCE",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
            self.assertEqual("UNRESOLVED",db.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
            self.assertFalse(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())
        self.assertEqual(1,self.count(self.g.reservations))
        renewed=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(renewed.outcomes)["005930"])
        self.assertIn("086280",dict(renewed.snapshots))
        # An exact retired attempt is not a broker rejection. Keep the record,
        # invalidate only this symbol's stale balance revision and require a GET.
        before=self.rows()
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id=out.attempt_id,client_key="client-late-send"))
        after=self.rows()
        self.assertEqual(before["086280"],after["086280"])
        self.assertEqual(before["005930"]["holding"],after["005930"]["holding"])
        self.assertEqual(before["005930"]["revision"]+1,after["005930"]["revision"])
        self.assertTrue(after["005930"]["uncertain"])
        self.restart()
        self.assertEqual("BALANCE_NO_SEND_ALREADY_RETIRED",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id=out.attempt_id,client_key="client-late-send"))
        self.assertEqual(after,self.rows())
        self.assertEqual("BALANCE_ORIGINAL_REFRESH_REQUIRED",self.rt._custody_refresh.refresh(
            scope=self.scope,symbol="005930",writer_term=1,expected_revision=after["005930"]["revision"],
            previous_snapshot_id=after["005930"]["snapshot_id"],new_snapshot_id="caller-only",
            broker_holding=10,broker_orderable=10,verified_fresh_custody=True))
        self.assertEqual(after,self.rows())
        with self.engine.connect() as db:
            self.assertTrue(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())
            self.assertEqual("ABANDONED_PRE_SUBMIT",db.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
            self.assertEqual("OPEN",db.execute(sa.select(self.g.actions.c.action_state)).scalar_one())
            self.assertIsNone(db.execute(sa.select(self.g.actions.c.active_attempt_id)).scalar_one())
            self.assertEqual("PROVEN_NO_TRANSPORT_BALANCE",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
        refreshed=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(refreshed.outcomes)["005930"])
        self.assertFalse(self.rows()["005930"]["uncertain"])
        assert_balance_close(self,self.rt,self.scope,
            (("005930",10,10),("086280",10,10),("122630",66,66)),
            out.attempt_id,"client-late-send","005930")
        # No implicit retry authority.
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual([],fake.requests)
        fresh_snap=dict(refreshed.snapshots)["005930"]
        self.now+=timedelta(seconds=1)
        retry=self.reserve(self.claim("005930",94,seq=2),"new-stop",custody_snapshot_id=fresh_snap,native_tick_id="native-tick-2")
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",retry.status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_crash_in_fake_transport_never_produces_no_transport_evidence(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snap=dict(result.snapshots)["005930"]
        out=self.reserve(self.claim("005930",94),"ambiguous",custody_snapshot_id=snap)
        permit=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id=out.attempt_id,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        fake=FakeTransport("after_send")
        with self.assertRaises(RuntimeError):
            self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
        self.assertEqual(["ambiguous"],fake.requests)
        self.now+=timedelta(seconds=30)
        self.restart()
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,FakeTransport(),verified_fresh_quote=True))
        self.assertEqual("BALANCE_NO_SEND_JOURNAL_UNPROVEN",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id=out.attempt_id,client_key="client-ambiguous"))
        with self.engine.connect() as db:
            self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
            self.assertFalse(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())

    def test_original_evidence_conflict_prevents_retirement(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        snap=dict(result.snapshots)["005930"]
        self.now+=timedelta(seconds=29)
        out=self.reserve(self.claim("005930",94),"contradiction",custody_snapshot_id=snap)
        permit=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id=out.attempt_id,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.now+=timedelta(seconds=1)
        self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",self.rt.dispatch_sell_fake(permit,FakeTransport(),verified_fresh_quote=True))
        # Inject retained original ACK evidence to exercise the recovery
        # fence, not a fabricated successful broker call or position update.
        with self.engine.begin() as db:
            db.execute(self.g.ack_bindings.insert().values(attempt_id=out.attempt_id,market="KR",
                account=self.account,symbol="005930",side="SELL",trade_date=self.scope.trading_date,
                exchange="KRX",broker_order_no="contradictory-ack",client_key="client-contradiction",proof_digest="fixture"))
        before=self.rows()
        self.assertEqual("BALANCE_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id=out.attempt_id,client_key="client-contradiction"))
        self.assertEqual(before,self.rows())
        self.assertEqual(0,self.count(self.g.local_no_send))
        with self.engine.connect() as db:
            self.assertFalse(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())

    def test_old_account_observation_cannot_refresh_later_symbol(self):
        from unittest.mock import patch
        before=self.rows()
        original=self.rt._custody_refresh.refresh
        def simulated_wait(**kw):
            if kw["symbol"]=="086280":
                self.now+=timedelta(seconds=30)
            return original(**kw)
        with patch.object(self.rt._custody_refresh,"refresh",side_effect=simulated_wait):
            result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
                (CustodyRow("005930",10,9),CustodyRow("086280",10,9))))
        self.assertEqual((("005930","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"),
                          ("086280","BALANCE_REFRESH_EVIDENCE_EXPIRED")),result.outcomes)
        self.assertEqual(before["086280"],self.rows()["086280"])

    def test_mismatch_fences_only_affected_symbol(self):
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",9,9),CustodyRow("086280",10,10))))
        self.assertEqual((("005930","BROKER_LEDGER_HOLDING_MISMATCH"),
                          ("086280","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")),result.outcomes)
        final=self.rows()
        self.assertEqual(10,final["005930"]["holding"])
        self.assertTrue(final["005930"]["uncertain"])
        self.assertFalse(final["086280"]["uncertain"])


class USAccountBalanceRefresh(unittest.TestCase):
    put_hard=us.MandatoryProtectionRuntime.put_hard
    setUp=us.MandatoryProtectionRuntime.setUp
    tearDown=us.MandatoryProtectionRuntime.tearDown
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    count=us.MandatoryProtectionRuntime.count

    def test_all_exchange_balance_proof_not_infinite_refresh(self):
        self.start()
        invalid=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:replace(
            witness(s,self.account,self.now,(CustodyRow("A",10,8),)),all_exchanges=False))
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",invalid.source_status)
        self.now+=timedelta(seconds=5)
        # Base fixture deliberately contains several ambiguous owner bindings.
        # A full native read cannot resolve them; only the isolated test's
        # independently selected ordinary lifecycle can be refreshed.
        conflict=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,8),CustodyRow("TQQQ",29,20))))
        self.assertEqual((("A","BALANCE_OWNER_UNPROVEN"),),conflict.outcomes)
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",
                self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
        result=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,8),CustodyRow("TQQQ",29,20))))
        self.assertEqual((("A","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"),),result.outcomes)
        with self.engine.connect() as db:
            rows={r["symbol"]:r for r in db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US")).mappings()}
        self.assertEqual(8,rows["A"]["orderable"])
        self.assertEqual((29,"snap"),(rows["TQQQ"]["orderable"],rows["TQQQ"]["snapshot_id"]))
        self.assertEqual(0,self.count(self.g.actions))

    def test_us_account_guard_single_identity_read(self):
        self.start()
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",
                self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
        statements=[]
        def capture(c,cursor,stmt,params,ctx,many):statements.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            result=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
                (CustodyRow("A",10,8),CustodyRow("TQQQ",29,20))))
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        types=("FROM cc_v4_iso_binding","FROM cc_v4_iso_reservation","FROM cc_v4_iso_buy_cash_reservation","FROM cc_v4_iso_fill_receipt")
        reads=sum(stmt.lstrip().upper().startswith("SELECT") and any(t in stmt for t in types)
                  for stmt in statements)
        print(f"ACCOUNT_GUARD US: guarded_sql={reads}, total_sql={len(statements)}")
        self.assertEqual(1,reads)
        self.assertEqual((("A","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"),),result.outcomes)
        self.assertEqual(0,self.count(self.g.actions))

    def test_us_expired_armed_balance_records_exact_no_transport(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        self.start()
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",
                self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
        fetched=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,10),CustodyRow("TQQQ",29,29))))
        snapshot=dict(fetched.snapshots)["A"]
        self.now+=timedelta(seconds=29)
        claim,args,r=self.put_hard()
        r["custody_snapshot_id"]=snapshot
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        p=self.runtime.arm_sell(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        self.now+=timedelta(seconds=1)
        fake=FakeTransport()
        self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)
        with self.engine.connect() as db:
            self.assertEqual("PROVEN_NO_TRANSPORT_BALANCE",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
            self.assertFalse(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.runtime.retire_balance_no_send(
            identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],client_key=r["client_order_key"]))
        with self.engine.connect() as db:
            self.assertTrue(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())
            self.assertEqual("ABANDONED_PRE_SUBMIT",db.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
            self.assertEqual(10,db.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
        renewed=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,10),CustodyRow("TQQQ",29,29))))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(renewed.outcomes)["A"])
        assert_balance_close(self,self.runtime,self.us,(("A",10,10),("TQQQ",29,29)),
            r["attempt_id"],r["client_order_key"],"A")
        # A contradictory ACK must fence the symbol, not resurrect/settle it.
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT_FENCED",IsolatedSettlementInbox(self.g).bind_ack(
            identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],client_key=r["client_order_key"],
            broker_order_no="late-fictional-ack",exchange="NASD",proof_digest="fixture",authoritative_ack=True))
        with self.engine.connect() as db:
            self.assertTrue(db.execute(sa.select(self.g.custody.c.uncertain).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
        self.assertEqual(0,self.count(self.g.ack_bindings))
        self.assertEqual([],fake.requests)

    def test_verified_account_snapshot_to_us_hard_stop_and_native_receipt(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        self.start()
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",
                self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
        fetched=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,10),CustodyRow("TQQQ",29,29))))
        snapshot=dict(fetched.snapshots)["A"]
        claim,args,r=self.put_hard()
        r["custody_snapshot_id"]=snapshot
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        self.engine.dispose()
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        p=self.runtime.arm_sell(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,r["identity"],"A",r["attempt_id"],r["client_order_key"],"native-h","SELL"))
        observation=us.receipt(r["identity"],r["client_order_key"],"native-h","SELL",10,10,"93")
        digest=self.runtime.receipts.receive(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],
            observation=observation,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
        with self.engine.connect() as db:
            held=db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one()
        self.assertEqual(0,held)
        self.assertEqual(["hard"],fake.requests)
