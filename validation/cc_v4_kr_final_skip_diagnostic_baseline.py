"""#777 current isolated KR diagnostic parity, baseline only.
Known unresolved input is distinct from a caller false assertion, actual
lost ACK remains unresolved. No real network, broker or production state.
"""
import os,sys,json,unittest
from datetime import timedelta
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_payload import event_identity
from trader.settlement.schema import applications,evidence
import test_kr_session_runtime as fixture
from test_kr_session_gate import at

class Baseline(fixture.KRRuntimeProtection):
    def test_current_durable_reason(self):
        self.now=at(12,54)
        first=self.claim("005930",108)
        initial=self.reserve(first,"actual-tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(initial.status,initial.qty))
        f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.arm(initial,"005930"),f,verified_fresh_quote=True))
        self.restart()
        self.assertIsNone(self.arm(initial,"005930"))
        def old_rows():
            with self.engine.connect() as db:
                return tuple((t.name,tuple(sorted(repr(dict(r)) for r in db.execute(sa.select(t)).mappings())))
                    for t in (self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,
                        self.g.ack_bindings,self.g.receipts,self.g.custody,applications,evidence,self.rt._sell.outcomes))
        before=old_rows();result=[]
        def evaluate(label,symbol,mark,seq,expected,**kwargs):
            self.now+=timedelta(seconds=1)
            c=self.claim(symbol,mark,seq)
            out=self.reserve(c,label,**kwargs)
            self.assertEqual(expected,out.status) if expected is not None else self.assertNotIn(out.status,("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH"))
            self.assertEqual((None,0),(out.identity,out.qty))
            ev=event_identity(c.item)
            self.restart()
            with self.engine.connect() as db:
                row=db.execute(sa.select(self.rt._inbox.events).filter_by(identity=ev)).mappings().one()
                self.assertEqual(("NO_ORDER",out.status,None,None),(row["state"],row["no_order_reason"],row["token"],row["term"]))
            self.assertEqual(before,old_rows())
            result.append(dict(case=label,symbol=symbol,mark=mark,status=out.status,durable_reason=row["no_order_reason"],
                qty=out.qty,authority=False,known_unresolved=kwargs.get("unresolved_sell",False)))
        evaluate("known-block-high","005930",109,2,"KR_NATIVE_UNRESOLVED_SELL",unresolved_sell=True)
        evaluate("known-block-low","005930",101,3,"KR_NATIVE_UNRESOLVED_SELL",unresolved_sell=True)
        # This input is knowingly optimistic, NOT verification of no pending.
        # Record actual current typed outcome; original pending remains intact.
        evaluate("optimistic-high","005930",109,4,None,unresolved_sell=False)
        evaluate("optimistic-low","005930",101,5,"KR_NATIVE_PROTECTION_NOT_TRIGGERED",unresolved_sell=False)
        evaluate("healthy-hold","086280",101,1,"KR_NATIVE_PROTECTION_NOT_TRIGGERED")
        evaluate("missing-quote-provenance","086280",109,2,"KR_NATIVE_PROTECTION_UNPROVEN",verified_quote_owner=False)
        self.assertEqual(["actual-tp"],f.requests)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual(0,self.count(self.g.receipts))
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        # Separate healthy native protection still acts after no-order reasons.
        self.now+=timedelta(seconds=1)
        sibling=self.reserve(self.claim("086280",94,3),"sibling-stop",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(sibling.status,sibling.qty))
        tok=self.arm(sibling,"086280");self.assertIsNotNone(tok)
        h=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(tok,h,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(tok,h,verified_fresh_quote=True))
        self.assertEqual(["sibling-stop"],h.requests)
        self.assertEqual(2,self.count(self.g.reservations));self.assertEqual(2,self.count(self.g.dispatch_journal))
        print("KR777_V4_BASELINE "+json.dumps(dict(backend=self.engine.dialect.name,cases=result,
            target_fake=1,sibling_fake=1,duplicate=0,actual_orders=0,network=0,initial_pending_unchanged=True,
            source="original synthetic native-shaped fixture; optimistic flag not authoritative"),sort_keys=True),flush=True)
if __name__=="__main__":unittest.main()
