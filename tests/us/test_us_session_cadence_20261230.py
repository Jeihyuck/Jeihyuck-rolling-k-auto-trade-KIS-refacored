import unittest
from trader.us.runner.session_cadence import SessionCadence,verified_legacy_exit_only,protection_tail_allowed

class TestSessionCadence(unittest.TestCase):
    def test_44_133_minute_events_only_consume_real_slots(self):
        for count in (44,133):
            c=SessionCadence(10,300)
            for i in range(count):
                now=10+60*i
                a=c.begin(now,focused=i>0)
                self.assertEqual(i%5==0,a.consumed)
                self.assertLessEqual(c.delay(now),300)
                self.assertFalse(c.begin(now,focused=True).consumed)
            self.assertEqual((count-1)//5+1,c.regular_started)
            self.assertEqual(0,c.skipped)

    def test_95_157_second_children_and_no_catchup(self):
        c=SessionCadence(0,300)
        self.assertTrue(c.begin(0).consumed)
        self.assertFalse(c.begin(95,focused=True).consumed)
        self.assertFalse(c.begin(157,protective=True).consumed)
        self.assertEqual(0,c.delay(314))
        self.assertTrue(c.begin(314,focused=True).consumed)
        self.assertEqual(129,c.delay(471))
        decision=c.begin(1250)
        self.assertEqual((True,2,4),(decision.consumed,decision.skipped,decision.slot_index))
        self.assertEqual(250,c.delay(1250))
        self.assertFalse(c.begin(1250).consumed)

    def test_exit_only_fallback_has_independent_bounded_retry(self):
        c=SessionCadence(0,300)
        for i in range(44):c.begin(60*i,focused=i>0)
        now=60*43
        self.assertLessEqual(c.delay(now),300)
        self.assertLessEqual(c.delay(now,verified_exit_only=True),15)
        first=c.regular_started
        for _ in range(6):
            now+=c.delay(now,verified_exit_only=True)
            c.begin(now)
        self.assertLessEqual(c.regular_started-first,1)
        for mode,proved,unreaped,env,want in (
            ("LEGACY",True,False,"practice",True),("LEGACY",False,False,"practice",False),
            ("LEGACY",True,True,"practice",False),("WORKER",True,False,"practice",False),
            ("LEGACY",True,False,"real",False)):
            got=verified_legacy_exit_only(env=env,reconcile_mode=mode,fallback=proved,child_unreaped=unreaped)
            self.assertEqual(want,got)
        self.assertFalse(protection_tail_allowed(reconcile_mode="LEGACY",verified_exit_only=False))
        self.assertTrue(protection_tail_allowed(reconcile_mode="LEGACY",verified_exit_only=True))
        self.assertTrue(protection_tail_allowed(reconcile_mode="WORKER",verified_exit_only=False))

    def test_monotonic_never_reacts_to_wall_clock_changes(self):
        c=SessionCadence(100,300);self.assertTrue(c.begin(100).consumed)
        self.assertEqual(230,c.delay(170))
        with self.assertRaises(ValueError):c.begin(99)


class TestActualSessionWait(unittest.TestCase):
    def test_existing_sleep_entrypoint_interrupts_on_health_and_checks_coverage(self):
        # Execute the actual production function body without booting the
        # broker/DB modules (the fakes have no credentials or transports).
        import ast,logging
        from pathlib import Path
        class Clock:
            value=0.
            def monotonic(self):return self.value
            def sleep(self,seconds):self.value+=seconds
        clock=Clock();checks=[]
        source=Path(__file__).resolve().parents[2]/"trader/us/runner/trade_session_runner.py"
        fn=next(n for n in ast.parse(source.read_text()).body
                if isinstance(n,ast.FunctionDef) and n.name=="sleep_with_heartbeat")
        ns={"time_mod":clock,"logger":logging.getLogger("fixture"),"write_heartbeat_file":lambda *a,**k:None}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source),"exec"),ns)
        c=SessionCadence(0,300);c.begin(0)
        wake=ns["sleep_with_heartbeat"]("am","fake",44,int(c.delay(0)),
            protective_poll=lambda:{"kind":"stage4_recheck"} if clock.value>=15 else None,
            coverage_observer=lambda:checks.append(clock.value))
        self.assertEqual({"kind":"stage4_recheck"},wake)
        self.assertEqual([5.,10.,15.],checks)
        self.assertEqual(15.,clock.value)
        self.assertEqual(285.,c.delay(clock.value))
        self.assertEqual(15.,c.delay(clock.value,verified_exit_only=True))

if __name__=="__main__":unittest.main()
