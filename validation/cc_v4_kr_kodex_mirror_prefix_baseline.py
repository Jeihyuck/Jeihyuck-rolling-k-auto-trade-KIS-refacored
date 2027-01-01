"""Same original DA synthetic 79/92 mirror proof and actual V4 native ADD lineage.
Pure geometry adapter is diagnostic only; no authentication, owner authorization or writes.
"""
import os,sys,json,unittest
from datetime import date
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4 import holding_ownership as own
from trader.compact_core_v4.decision_events import Scope
from trader.settlement.schema import applications,evidence
import test_kr_infinite_add as fixture

class Baseline(fixture.KRInfiniteAdd):
    def test_actual_native_original_and_stale_mirror(self):
        # Original DA fixture output captured by a separate actual read-only
        # project() invocation; never reconstruct the source from V4.
        with open(os.environ["KR779_SOURCE_FILE"]) as fd:p=json.load(fd)
        self.assertEqual((79,92,79,True,1),tuple(p[k] for k in ("before_qty","after_qty","mirror_qty","lagging_prefix","physical_count")))
        self.assertEqual("PB1_MIRROR_AGGREGATE_CONFLICT",p["status_reason"])
        s=Scope("KR",p["account"],date.fromisoformat(p["date"]),p["epoch"])
        raw=p["raw"]["output1"]
        self.assertEqual(1,len(raw));self.assertEqual("122630",raw[0]["pdno"])
        b=(own.BrokerHolding(s,"122630",int(raw[0]["hldg_qty"]),int(raw[0]["ord_psbl_qty"])),)
        d=(own.OwnershipWitness(s,"122630","KR_INFINITE",p["cycle"],92),)
        # Pure diagnostic mapping with explicit original shape/flag. This
        # is NOT an authenticated V4 producer or real imported mirror row.
        mirror=own.OwnershipWitness(s,"122630","PB1","old-mirror",79,p["cycle"],True)
        def proof(broker,ledger):return own.verify_holdings(scope=s,broker_rows=broker,ledger_rows=ledger,
            broker_snapshot_complete=True,ledger_scope_verified=True)
        for name,ledger,expect in (("direct",d,True),("exact-counterfactual",d+(replace(mirror,quantity=92),),True),
            ("original-lagging-prefix",d+(mirror,),False),("unproven-prefix",d+(replace(mirror,mirror_proven=False),),False)):
            q=proof(b,ledger)
            self.assertEqual(expect,bool(q.proven))
            if expect:self.assertEqual(("KR_INFINITE",92,1),(q.proven[0].owner,q.proven[0].quantity,len(q.proven)))
            else:self.assertEqual((("122630","UNPROVEN_OWNERSHIP_MIRROR"),),q.blocked)
        self.assertEqual((("122630","DUPLICATE_PHYSICAL_ROWS"),),proof(b+b,d).blocked)
        self.assertEqual((("122630","LEDGER_WITH_ZERO_PHYSICAL_HOLDING"),),proof((replace(b[0],quantity=0,orderable=0),),d).blocked)
        self.assertFalse(proof(b,(replace(d[0],scope=replace(s,account="foreign")),)).account_proven)
        # Actual unchanged native ADD lifecycle test #585 (two units, first
        # exact cash/custody ready). At its actual first ready proof call,
        # compare only immutable read-only inputs without changing result.
        orig=own.verify_holdings;seen=[]
        def snapshot():
            with self.engine.connect() as c:
                return tuple((t.name,tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(t)).mappings())))
                    for t in (self.g.actions,self.g.attempts,self.g.reservations,self.buy.reserved,self.g.dispatch_journal,
                        self.g.ack_bindings,self.g.receipts,self.g.binding,self.g.custody,self.buy.cash,self.buy.kr_infinite_units,applications,evidence))
        def compare(**kwargs):
            actual=orig(**kwargs)
            current=[x for x in actual.proven if x.symbol=="122630"]
            if not current or current[0].quantity!=80:return actual
            self.assertEqual(1,len(current));self.assertEqual(("KR_INFINITE","c3",80),(current[0].owner,current[0].cycle_id,current[0].quantity))
            before=snapshot()
            with self.engine.connect() as db:
                h=db.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol="122630")).mappings().one()
                unit=db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
                app=db.execute(sa.select(applications)).mappings().one()
                j=db.execute(sa.select(self.g.dispatch_journal).filter_by(attempt_id="add")).mappings().one()
            self.assertEqual((80,80,False),(h["holding"],h["orderable"],h["uncertain"]))
            self.assertEqual((6,14,727999000000,True),(unit["unit_no"],unit["filled_qty"],unit["filled_cost_micros"],unit["terminal"]))
            self.assertEqual((14,Decimal(727999)),(app["applied_qty"],app["applied_notional"]))
            self.assertEqual(66,j["kr_native_intent"]["prior_holding"])
            # The prior66 is only the original synthetic bootstrap source,
            # not exact independently retained original 5 BUY receipts.
            rows=kwargs["ledger_rows"];scope=kwargs["scope"]
            exact=own.OwnershipWitness(scope,"122630","PB1","diagnostic-mirror",80,"c3",True)
            statuses={}
            for label,m in (("exact-counterfactual",exact),("stale-unproven",replace(exact,quantity=66,mirror_proven=False)),
                ("stale-counterfactual-flag",replace(exact,quantity=66))):
                v=orig(**(kwargs|{"ledger_rows":rows+(m,)}))
                if label=="exact-counterfactual":
                    self.assertEqual(actual,v)
                else:
                    self.assertIn(("122630","UNPROVEN_OWNERSHIP_MIRROR"),v.blocked)
                    self.assertEqual({"005930","086280"},set(v.pb1_symbols));self.assertFalse(v.infinite_symbols)
                statuses[label]=dict(owners=sorted(x.symbol for x in v.proven),blocked=v.blocked)
            self.assertEqual(before,snapshot());seen.append(statuses)
            return actual
        with patch.object(own,"verify_holdings",new=compare):
            self.test_native_add_partial_and_final_update_unit_once_atomically()
        self.assertEqual(1,len(seen))
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).filter_by(market="KR",account=self.account,symbol="122630")).mappings().one()
            unit=db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
            apps=sorted((r.applied_qty,str(r.applied_notional)) for r in db.execute(sa.select(applications)))
        self.assertEqual((85,True,7,5),(h["holding"],h["uncertain"],unit["unit_no"],unit["filled_qty"]))
        self.assertEqual([5,14],sorted(x[0] for x in apps))
        print("KR779_V4_BASELINE "+json.dumps(dict(backend=self.engine.dialect.name,da_same_input=[79,92],
            da_stale_block="UNPROVEN_OWNERSHIP_MIRROR",v4_actual_first=[66,80],v4_actual_second=85,
            second_current_custody_unproven=True,prior_bootstrap_prefix_unproven=True,comparison=seen,
            duplicate=0,read_only=True,actual_orders=0,network=0,no_authority=True),sort_keys=True),flush=True)
if __name__=="__main__":unittest.main()
