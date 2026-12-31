"""Validation only: actual existing native lifecycle source-refresh attribution."""
import collections
import json
import math
import os
import time
import unittest
from unittest.mock import patch

from sqlalchemy import event
from sqlalchemy.engine import Engine

from test_us_prepared_lifecycle import PreparedLifecycle
from trader.compact_core_v4 import balance_poll
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh

class CustodyReadySourceProfile(unittest.TestCase):
    def test_observed_full_native_lifecycle(self):
        n=int(os.environ["CC_V4_CUSTODY_PROFILE_LOAD"])
        rep=int(os.environ["CC_V4_CUSTODY_PROFILE_REP"])
        self.assertIn(n,(5,10,15))
        fixture=PreparedLifecycle("test_full_lifecycle_"+str(n))
        original=balance_poll.refresh_pb1_custody_from_account
        refresh=IsolatedCustodyRefresh.refresh
        samples=[];active=None
        def before(conn,cursor,statement,parameters,context,executemany):
            nonlocal active
            if active is None:return
            text=" ".join(statement.lower().split())
            label="writer" if "cc_v4_iso_writer" in text else "poll" if "cc_v4_iso_balance_poll" in text else "custody" if "cc_v4_iso_custody" in text else "other"
            active["sql_count"]+=1;active["sql_labels"][label]+=1
            if "for update" in text and "cc_v4_iso_writer" in text:active["writer_lock_select"]+=1
            if text.startswith("update") and "cc_v4_iso_custody" in text:active["custody_updates"]+=1
            context._custody_profile_start=time.perf_counter_ns()
        def after(conn,cursor,statement,parameters,context,executemany):
            start=getattr(context,"_custody_profile_start",None)
            if active is not None and start is not None:
                active["sql_ms"]+=(time.perf_counter_ns()-start)/1e6
        def refresh_count(obj,*args,**kwargs):
            nonlocal active
            if active is not None:active["refresh_calls"]+=1
            return refresh(obj,*args,**kwargs)
        def source_profile(*args,**kw):
            nonlocal active
            assert active is None
            s={"n":n,"rep":rep,"idx":len(samples),"requested":len(kw["workset"].pb1_holdings),"sql_count":0,"sql_labels":collections.Counter(),"writer_lock_select":0,"custody_updates":0,"refresh_calls":0,"native_reads":0,"sql_ms":0.0}
            old_read=kw["read_balance"]
            def read(*a,**k):
                s["native_reads"]+=1
                return old_read(*a,**k)
            start=time.perf_counter_ns()
            active=s
            try:
                result=original(*args,**(kw|{"read_balance":read}))
                s["source_status"]=result.source_status
                s["snapshots"]=len(result.snapshots)
                s["statuses"]=list(result.outcomes)
                return result
            finally:
                s["wall_ms"]=(time.perf_counter_ns()-start)/1e6
                s["sql_labels"]=dict(s["sql_labels"])
                samples.append(s);active=None
        event.listen(Engine,"before_cursor_execute",before)
        event.listen(Engine,"after_cursor_execute",after)
        fixture.setUp()
        try:
            start=time.perf_counter_ns()
            with patch.object(balance_poll,"refresh_pb1_custody_from_account",source_profile),patch.object(IsolatedCustodyRefresh,"refresh",refresh_count):
                fixture.exercise(n)
            whole=(time.perf_counter_ns()-start)/1e6
            self.assertTrue(samples)
            for row in samples:
                self.assertEqual("BALANCE_SOURCE_VERIFIED",row["source_status"])
                self.assertEqual(1,row["native_reads"])
                self.assertEqual(row["requested"],row["snapshots"])
                self.assertEqual(row["requested"],row["refresh_calls"])
                self.assertEqual(row["requested"],row["custody_updates"])
                self.assertGreaterEqual(row["writer_lock_select"],row["requested"])
                self.assertTrue(math.isfinite(row["wall_ms"]) and row["wall_ms"]>0)
                print("V4_CUSTODY_SOURCE_PROFILE="+json.dumps(row,sort_keys=True),flush=True)
            print("V4_CUSTODY_PROFILE_TOTAL="+json.dumps({"load":n,"rep":rep,"whole_ms":whole,"source_ms":sum(x["wall_ms"] for x in samples),"source_calls":len(samples),"source_sql":sum(x["sql_count"] for x in samples)},sort_keys=True),flush=True)
        finally:
            fixture.tearDown()
            event.remove(Engine,"before_cursor_execute",before)
            event.remove(Engine,"after_cursor_execute",after)
