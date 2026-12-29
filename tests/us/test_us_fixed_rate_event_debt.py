"""Native-minute wakeups may advance evaluation counts, never wall slots."""
import unittest
from trader.us.runner.tick_process import fixed_rate_slot

class TestFixedRateEventDebt(unittest.TestCase):
    def test_dec29_gap_shape_after_accelerated_evaluations(self):
        # 44 logical evaluations at 300s with only 6574s elapsed would
        # otherwise yield 6626s. The mono clock is synthetic, not archival.
        delay,skipped=fixed_rate_slot(0,44,300,6574)
        self.assertEqual((26,0),(delay,skipped))

    def test_early_native_minute_events_do_not_create_future_debt(self):
        anchor=12345.0
        for count in range(1,120):
            now=anchor+count*60.0
            with self.subTest(count=count):
                delay,skipped=fixed_rate_slot(anchor,count,300,now)
                self.assertGreaterEqual(delay,0)
                self.assertLessEqual(delay,300)
                self.assertEqual(skipped,0)
                self.assertEqual((now+delay-anchor)%300,0)

    def test_explicit_no_poll_fallback_resumes_canonical_tick(self):
        # An isolated verified legacy reconciliation path has no event poll.
        # Its scheduler must not sleep longer than the next ordinary slot.
        now=6574.0
        canonical_ticks=0
        count=44
        deadline=now+1800
        while now<deadline:
            delay,_=fixed_rate_slot(0,count,300,now)
            now+=delay
            if now>=deadline: break
            canonical_ticks+=1
            now+=40 # simulated serial child, no orders
            count+=1
        self.assertGreaterEqual(canonical_ticks,6)

    def test_existing_regular_and_late_slot_semantics(self):
        self.assertEqual((200,0),fixed_rate_slot(100,1,300,200))
        self.assertEqual((0,0),fixed_rate_slot(100,1,300,400))
        self.assertEqual((290,1),fixed_rate_slot(100,1,300,410))
        self.assertEqual((290,3),fixed_rate_slot(100,1,300,1010))
        self.assertEqual((300,0),fixed_rate_slot(100,1,300,100))
        self.assertEqual((0,0),fixed_rate_slot(100,1,0,100))

if __name__=="__main__":unittest.main()
