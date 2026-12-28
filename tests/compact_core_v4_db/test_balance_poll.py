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
        def delayed(scope):
            self.now+=timedelta(seconds=31)
            next_result=self.connect().poll_balance_source(
                read_balance=lambda s:witness(s,self.account,self.now,()))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",next_result.status)
            return witness(scope,self.account,self.now,())
        prior=self.rt.poll_balance_source(read_balance=delayed)
        self.assertEqual("BALANCE_READ_SUPERSEDED",prior.status)
        self.assertIsNone(prior.balance)


class USBalancePoll(unittest.TestCase):
    setUp=us.MandatoryProtectionRuntime.setUp
    tearDown=us.MandatoryProtectionRuntime.tearDown
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    count=us.MandatoryProtectionRuntime.count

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
