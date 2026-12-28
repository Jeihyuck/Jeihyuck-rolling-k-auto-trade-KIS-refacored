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
