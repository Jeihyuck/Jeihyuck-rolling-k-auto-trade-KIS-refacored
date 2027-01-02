"""Validation-only one verified snapshot and commitment-only fault controls.

Original native-shaped isolated KR BUY. No orders or actual source auth.
The PG out-of-band writer is a deliberate local corruption fixture that
bypasses existing production contract, not a proposed mutation path.
"""
from decimal import Decimal
from unittest.mock import patch
import json
import sqlalchemy as sa
from test_tp1_typed_common_read_profile import KRCommonTypedReadProfile,profile_verify_history
import test_tp1_native_buy_enrollment_fixture as fixtures
import tp1_common_kr_read_projection as current_projection
from tp1_common_kr_read_projection_two_snapshot_baseline import KRReadProjection as OldProjection
from tp1_common_typed_contract_bridge import read_typed_enrollment
from trader.settlement.schema import applications


class KRSnapshotFaultAudit(KRCommonTypedReadProfile):
    def confirm_terminal(self,probe,rt,receipt,expected_dg,notional):
        fixtures.AtomicFixtureChecks.confirm_terminal(self,probe,rt,receipt,expected_dg,notional)
        before=self.original_snapshot(rt);sidecar=[dict(x) for x in self._all(probe.table)]
        g=rt._gateway;physical=dict(market="KR",account=probe.ident.account_id,symbol=probe.symbol)
        def lock(c):
            w=g._locked(c,g.writer,{k:v for k,v in physical.items() if k!="symbol"},"term")
            h=g._locked(c,g.custody,physical,"holding")
            self.assertEqual((1,2,False),(w["term"],h["holding"],h["uncertain"]))
        def read(c,projected=True,receipt_id=receipt):
            return read_typed_enrollment(c,runtime=rt,enrollment_table=probe.table,identity=probe.ident,
                symbol=probe.symbol,receipt_digest=receipt_id,verify_historical_adapter=profile_verify_history,_projected_kr=projected)
        good="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY";bad="TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN"
        commitment="TYPED_BUY_COMMITMENT_AUDIT_ONLY";NewProjection=current_projection.KRReadProjection
        with self.engine.begin() as c:
            lock(c);expected=read(c,False);self.assertEqual(good,expected.status);self.assertEqual(expected,read(c))
            self.assertEqual(commitment,read(c,False,receipt_id=None).status)
            self.assertEqual(read(c,False,receipt_id=None),read(c,receipt_id=None))
            with patch.object(NewProjection,"seed_keys",return_value=("f"*64,"e"*64)):
                self.assertEqual(bad,read(c).status)
            self.assertEqual(expected,read(c))
        attempt=expected.context.attempt_id
        if self.engine.dialect.name=="postgresql":
            o=rt._buy.outcomes
            with self.engine.connect() as c:
                self.assertEqual("READ COMMITTED",c.get_isolation_level())
                price=c.execute(sa.select(o.c.price_micros).where(o.c.attempt_id==attempt)).scalar_one()
                econ=c.execute(sa.select(applications.c.settlement_key).where(applications.c.client_order_key==expected.context.client_key)).scalar_one()
            def switch(*,original_price,original_amount):
                with self.engine.begin() as other:
                    other.exec_driver_sql("SET LOCAL lock_timeout = '2s'")
                    self.assertEqual(1,other.execute(o.update().where(o.c.attempt_id==attempt).values(price_micros=original_price)).rowcount)
                    self.assertEqual(1,other.execute(applications.update().where(applications.c.settlement_key==econ).values(applied_notional=original_amount)).rowcount)
            # There is no consistent instant with valid root AND valid amount:
            # first root OK/app bad, one external commit flips root bad/app OK.
            # Original two-snapshot reader can nonetheless splice the states.
            old_read_econ=OldProjection.read_economics
            def mid_old(obj,e,evid):
                switch(original_price=price+1,original_amount=Decimal(49))
                return old_read_econ(obj,e,evid)
            try:
                switch(original_price=price,original_amount=Decimal(50))
                with self.engine.begin() as c:
                    lock(c);self.assertEqual(bad,read(c,False).status)
                    with patch.object(current_projection,"KRReadProjection",OldProjection),patch.object(OldProjection,"read_economics",new=mid_old):
                        self.assertEqual(expected,read(c))
                    self.assertEqual(bad,read(c,False).status)
            finally:switch(original_price=price,original_amount=Decimal(49))
            # Same concurrent switch precisely after non-authorizing key seed.
            # All actual verified root and amount data now derive from one
            # subsequent statement; the changed root cannot be skipped.
            old_seed=NewProjection.seed_keys
            def mid_new(obj,table,digest):
                keys=old_seed(obj,table,digest)
                switch(original_price=price+1,original_amount=Decimal(49))
                return keys
            try:
                switch(original_price=price,original_amount=Decimal(50))
                with self.engine.begin() as c:
                    lock(c);self.assertEqual(bad,read(c,False).status)
                    with patch.object(NewProjection,"seed_keys",new=mid_new):
                        self.assertEqual(bad,read(c).status)
                    self.assertEqual(bad,read(c,False).status)
            finally:switch(original_price=price,original_amount=Decimal(49))
            with self.engine.begin() as c:
                lock(c);self.assertEqual(expected,read(c));self.assertEqual(expected,read(c,False))
            print("COMMON_KR_SINGLE_SNAPSHOT",json.dumps(dict(actual_default_isolation="READ COMMITTED",
                first_state="root_valid_amount_invalid",second_state="root_invalid_amount_valid",
                old_two_verified_reads="WRONG_AUDIT_PASS",new_single_verified_read="DENIED",
                seed_drift="DENIED",out_of_band_mutation_fixture=True,restored=True,order_authorized=False),sort_keys=True))
        else:
            self.assertEqual("sqlite",self.engine.dialect.name)
            with self.engine.begin() as c:
                lock(c);nested=c.begin_nested()
                try:
                    self.assertEqual(1,c.exec_driver_sql("UPDATE cc_v4_iso_dispatch SET kr_native_intent = ? WHERE attempt_id = ?",
                        ("not-json",attempt)).rowcount)
                    original=read(c,False,receipt_id=None);self.assertEqual(commitment,original.status)
                    with patch.object(current_projection,"KRReadProjection",OldProjection):
                        self.assertEqual(bad,read(c,receipt_id=None).status)
                    self.assertEqual(original,read(c,receipt_id=None))
                    self.assertEqual(bad,read(c,False).status);self.assertEqual(bad,read(c).status)
                finally:nested.rollback()
                self.assertEqual(expected,read(c));self.assertEqual(expected,read(c,False))
            print("COMMON_KR_COMMITMENT_FAULT",json.dumps(dict(storage="SQLite",fault="malformed_unused_terminal_JSON",
                original=commitment,old_eager_projection=bad,new_commitment_projection=commitment,
                full_receipt_original_and_new=bad,seed_drift="DENIED",restored=True,order_authorized=False),sort_keys=True))
        self.assertEqual(before,self.original_snapshot(rt));self.assertEqual(sidecar,[dict(x) for x in self._all(probe.table)])
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))
