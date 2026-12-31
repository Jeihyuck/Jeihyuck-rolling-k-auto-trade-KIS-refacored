"""Exact detached close receipt cross-scope decoder negative."""
import unittest,copy
from dataclasses import replace
import sqlalchemy as sa
from trader.settlement.core import canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt,_digest
import test_owned_close_zero_custody as fixture

class ExtraReceiptLineage(fixture.CloseZeroCandidate):
    def test_noncanonical_env(self):
        v=self.own_us(False);self.drain(v);g=v["g"];initial=self.state(v)
        old_digest=v["digests"][-1]
        with g.engine.begin() as db:
            rec=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==old_digest)).mappings().one())
            body,ident,obs,attempt,physical=_decode_sell_receipt(rec,old_digest)
            self.assertEqual(10,obs.cumulative_qty);oldkey=canonical_settlement_key(obs);oldeid=_evidence_id(obs)
            app=dict(db.execute(sa.select(applications).where(applications.c.settlement_key==oldkey)).mappings().one())
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==oldeid)).mappings().one())
            remote=replace(obs,env="PRACTICE")
            newkey=canonical_settlement_key(remote);neweid=_evidence_id(remote);self.assertNotEqual(oldkey,newkey)
            body=copy.deepcopy(body);body["observation"]["env"]=remote.env;body["identity"]["env"]=remote.env
            app.update(settlement_key=newkey,env=remote.env,last_evidence_id=neweid)
            ev.update(evidence_id=neweid,settlement_key=newkey,env=remote.env)
            db.execute(applications.insert().values(**app));db.execute(evidence.insert().values(**ev))
            db.execute(g.receipts.delete().where(g.receipts.c.digest==old_digest))
            rec.update(digest=_digest(body),body=body);db.execute(g.receipts.insert().values(**rec))
        result,counts=self.run_close(v)
        self.assertEqual([1,1],counts)
        actual=dict(result.outcomes)[v["sold"]]
        changed=not self.state(v)["uncertain"]
        print("CLOSE_NONCANONICAL_ENV_DETACHED",dict(status=actual,zero_changed=changed,
            prior_uncertain=initial["uncertain"],foreign_economic_id=True),flush=True)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",actual)
        self.assertTrue(changed)

    def test_incoherent_stored_evidence(self):
        v=self.own_us(False);self.drain(v);g=v["g"];initial=self.state(v)
        with g.engine.begin() as db:
            rec=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==v["digests"][-1])).mappings().one())
            _,_,obs,_,_=_decode_sell_receipt(rec,rec["digest"]);eid=_evidence_id(obs)
            old=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==eid)).mappings().one())
            db.execute(evidence.update().where(evidence.c.evidence_id==eid).values(
                evidence_digest="incoherent-stored-digest",execution_price=old["execution_price"]+1,execution_qty=1))
        result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);actual=dict(result.outcomes)[v["sold"]]
        changed=not self.state(v)["uncertain"]
        print("CLOSE_INCOHERENT_EVIDENCE_DETACHED",dict(status=actual,zero_changed=changed,
            prior_uncertain=initial["uncertain"],same_evidence_id=True),flush=True)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",actual);self.assertTrue(changed)
