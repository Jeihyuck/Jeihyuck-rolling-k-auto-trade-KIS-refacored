"""Actual native momentum_pullback alias, exact detached source comparator."""
import os
import unittest
from trader.us.pb1.us_explain import normalize_us_entry_style
from trader.compact_core_v4.us_atr_daily_source import freeze_daily_source
import test_scoped_us_prep_producer as fixture

class NativeStyleAliasPair(unittest.TestCase):
    def test_original_momentum_pullback_family(self):
        source,syms,daily,rows=fixture.native_inputs(20)
        pool,_=freeze_daily_source(source,syms,daily)
        rows[0]["entry_style_selected"]="momentum_pullback"
        self.assertEqual("ENTRY_PULLBACK",normalize_us_entry_style("momentum_pullback"))
        old=os.getenv("CC_V4_SCOPED_PREP_ALIAS_BASELINE")=="1"
        if old:
            with self.assertRaisesRegex(ValueError,"unproven qualified native scoring row"):
                fixture.selected(pool,rows)
        else:
            roster=fixture.selected(pool,rows)
            self.assertTrue(roster.candidate_quality_ok)
            actual=next(r for r in roster.final30_scored if r["symbol"]==syms[0])
            self.assertEqual("momentum_pullback",actual["entry_style_selected"])
            self.assertEqual("ENTRY_PULLBACK",normalize_us_entry_style(actual["entry_style_selected"]))
        print("NATIVE_PREP_STYLE_ALIAS_PAIR",dict(baseline=old,original="momentum_pullback",normalized="ENTRY_PULLBACK",
            rejected_before=old,exact_native_alias_accepted=not old),flush=True)
