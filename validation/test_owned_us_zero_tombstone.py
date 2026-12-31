"""Exact owned intraday full hard stop, explicit zero and historical tombstone."""
from dataclasses import replace
from decimal import Decimal
from datetime import timedelta
from copy import deepcopy
from unittest.mock import patch
import sqlalchemy as sa

from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline
from test_owned_native_balance_cadence import us
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.us_owned_zero_custody import OwnedUSZeroBalance,_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,balance_rows_digest,order_rows_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros


class ZeroTombstoneCandidate(IntradaySellCashBaseline):
    def test_current_owned_explicit_zero(self):
        init=IsolatedOwnedNativeBalanceCadence.__init__
        def configured(obj,**kw):
            init(obj,**kw,zero_source_enabled=True)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;symbol=h.symbols[0];frozen=self.rt.verified_workset
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.send(symbol,True);self.receipt(symbol,4);self.receipt(symbol,10)
        with self.lock:self.provider_rows[symbol]=(0,0)
        e=(OriginalOrder(symbol,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),)
        count=[0]
        def paired(account,*,missing=False,wrong=False):
            count[0]+=1
            rows=tuple(r for r in account.rows if r.symbol!=symbol) if missing else account.rows
            a=replace(account,rows=rows,rows_sha256=balance_rows_digest(rows))
            b=OriginalBook("US",self.account,self.scope.trading_date,self.source_clock(),"kis_authenticated_order_book",True,
                "intraday-owned-zero-book",2,True,True,True,True,True,e,order_rows_digest(e))
            if wrong:b=replace(b,complete=False)
            return OwnedUSZeroBalance(a,b)
        def wave(n,callback):
            self.source_override=callback;self.advance(10)
            self.until(lambda:len(self.calls)==n and self.source_status()=="BALANCE_SOURCE_VERIFIED"
                and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
            self.assertIsNone(self.cadence.snapshot_hint(symbol))
        wave(2,lambda a:paired(a,missing=True));self.assertEqual((0,0,True),self.position_state(symbol))
        wave(3,lambda a:paired(a,wrong=True));self.assertEqual((0,0,True),self.position_state(symbol))
        reg=self.coordinator.registry;sup=self.bridge._supervisor
        key=reg.key(sup.owner.scope);q=sa.select(reg.owners).where(reg.owners.c.key==key)
        # Actual durable row contention causes only zero update rollback;
        # the source read and healthy sibling custody still complete.
        with self.engine.begin() as lock:
            original=dict(lock.execute(q.with_for_update()).mappings().one())
            wave(4,paired);self.assertEqual((0,0,True),self.position_state(symbol))
            self.assertIsNotNone(self.cadence.snapshot_hint(h.symbols[1]))
        # A same-process current quote owner is insufficient when the actual
        # durable registry no longer carries its exact token.
        with self.engine.begin() as db:
            db.execute(reg.owners.update().where(reg.owners.c.key==key).values(token="foreign-synthetic-token"))
        try:
            wave(5,paired);self.assertEqual((0,0,True),self.position_state(symbol))
        finally:
            with self.engine.begin() as db:
                db.execute(reg.owners.update().where(reg.owners.c.key==key).values(token=original["token"]))
        cf=self.coordinator.fingerprint;cred=sa.select(reg.credentials).where(reg.credentials.c.fingerprint==cf)
        with self.engine.begin() as db:
            orig_cred=dict(db.execute(cred).mappings().one())
            db.execute(reg.credentials.update().where(reg.credentials.c.fingerprint==cf).values(token="foreign-credential-synthetic"))
        try:
            wave(6,paired);self.assertEqual((0,0,True),self.position_state(symbol))
        finally:
            with self.engine.begin() as db:
                db.execute(reg.credentials.update().where(reg.credentials.c.fingerprint==cf).values(token=orig_cred["token"]))
        wave(7,paired);self.assertEqual((0,0,False),self.position_state(symbol))
        # Return to ordinary native balance, no historical original-book
        # read again, current explicit zero still mandatory for the gate.
        wave(8,None);self.assertEqual(6,count[0])
        # A later complete account missing the symbol cannot be interpreted
        # as zero, even with the retained exact historical tombstone.
        def omitted(a):
            rows=tuple(r for r in a.rows if r.symbol!=symbol)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        wave(9,omitted)
        from trader.compact_core_v4.us_owned_zero_custody import verify_closed_member
        with self.engine.begin() as db:
            self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
            p=self.g.balance_poll_state
            source=db.execute(sa.select(p).where(p.c.market=="US",p.c.account==self.account)).mappings().one()
            from trader.compact_core_v4.recovery_sources import CustodyRow
            native=tuple(CustodyRow(*r) for r in source["verified_roster"]["rows"])
            before=next(p for p in frozen.holding_proof.proven if p.symbol==symbol)
            self.assertFalse(verify_closed_member(db,self.rt,before,source,native))
        wave(10,None);self.assertEqual(6,count[0])
        current=verify_holdings(scope=c.us,
            broker_rows=tuple(BrokerHolding(c.us,s,0 if s==symbol else 10,0 if s==symbol else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in h.symbols if s!=symbol),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(current.account_proven);self.assertFalse(current.blocked)
        self.assertNotIn(symbol,current.pb1_symbols);self.assertIn(symbol,self.rt.verified_workset.holding_proof.pb1_symbols)
        h.hp=current
        for held,(a,risk,runner) in h.witnesses.items():
            if held!=symbol:a["holdings"]=current
        c.policy=c.policy|dict(holdings=current,snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
        self.hold_wave(tuple(s for s in self.healthy if s!=symbol))
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote()
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual("CASH_UNPROVEN",c.reserve(self.rt,claim,c.policy));self.assertEqual(0,c.count(c.buy.reserved))
        proof=self.original_cash_source(symbol,10,"200",Decimal("93.00"))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.rt.refresh_sell_cash(proof))
        fresh,j=self.cash_state();self.assertEqual((False,1,1429750000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        c.inputs["cash_snapshot_id"]=fresh["snapshot_id"]
        g=self.g
        physical=dict(market="US",account=self.account,symbol=symbol)
        where=g._where(g.custody,physical)
        with self.engine.begin() as db:
            g._locked(db,g.writer,dict(market="US",account=self.account),"term")
            check=lambda:self.rt._prepared_protection.current(db,current,1)
            self.assertIsNotNone(check())
            row=db.execute(sa.select(g.custody).where(where)).mappings().one()
            source=dict(row["account_source_proof"]);marker=dict(source["closed_member"])
            self.assertEqual(10,marker["initial_qty"]);self.assertEqual(row["revision"],marker["revision"])
            def denied(fn):
                with db.begin_nested() as sp:
                    fn();self.assertIsNone(check());sp.rollback()
                self.assertIsNotNone(check())
            for change in (dict(initial_qty=9),dict(cycle="new-cycle"),dict(book=dict(marker["book"],complete=False)),
                    dict(book=dict(marker["book"],observed_at=(self.source_clock()-timedelta(seconds=60)).isoformat()))):
                bad=dict(marker,**change);data=dict(source,closed_member=bad,closed_member_digest=_digest(bad))
                denied(lambda:db.execute(g.custody.update().where(where).values(account_source_proof=data)))
            for field,value in (("symbol","WRONG"),("owner","TQQQ_INFINITE"),("term",2),("epoch","other"),("lifecycle","other-cycle")):
                bad=dict(source,**{field:value})
                denied(lambda:db.execute(g.custody.update().where(where).values(account_source_proof=bad)))
            receipt=db.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="cad-stop-"+symbol)).mappings().first()
            bad=deepcopy(receipt["body"]);bad["symbol"]="WRONG"
            denied(lambda:db.execute(g.receipts.update().where(g.receipts.c.digest==receipt["digest"]).values(body=bad)))
            denied(lambda:db.execute(g.custody.update().where(where).values(uncertain=True)))
            denied(lambda:db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="cad-stop-"+symbol).values(authoritative=False)))
            denied(lambda:db.execute(g.ack_bindings.insert().values(attempt_id="orphan-zero",market="US",account=self.account,
                symbol=symbol,side="SELL",trade_date=self.scope.trading_date,exchange="NASD",broker_order_no="other-zero",
                client_key="orphan-zero",proof_digest="f"*64)))
            self.assertEqual(0,c.count(c.buy.reserved))
            from trader.compact_core_v4._zero_old_gate import IsolatedPreparedUSProtectionGate as OldGate
            from time import perf_counter
            from statistics import mean,median
            from math import ceil
            old_gate=OldGate(self.rt);samples=[[],[]]
            for index in range(11):
                for new in ((False,True) if index%2==0 else (True,False)):
                    begin=perf_counter()
                    if new:self.assertIsNotNone(check())
                    else:self.assertIsNone(old_gate.current(db,current,1))
                    if index:samples[int(new)].append((perf_counter()-begin)*1000)
            stats=lambda xs:dict(mean=mean(xs),p50=median(xs),p95=sorted(xs)[ceil(.95*len(xs))-1],max=max(xs))
            print("V4_CLOSED_TOMBSTONE_GATE_COST",dict(load=self.n,old_denial=stats(samples[0]),new_exact=stats(samples[1]),
                pairs=10,different_proof_depth=True),flush=True)
        self.assertEqual(frozen,self.rt.verified_workset)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
        risk=BuyRiskPreIOProof(admission,fresh["revision"],current,tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=fresh["snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual(["a"],transport.requests);self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_OWNED_ZERO_TOMBSTONE",dict(load=self.n,full_native_receipt=True,missing_zero_denied=True,
            incomplete_book_denied=True,zero_proven=True,old_membership_unchanged=True,periodic_GETs=len(self.calls),
            original_book_reads=count[0],registry_contention_and_mismatch_denied=True,credential_mismatch_denied=True,ordinary_next_read=True,later_missing_denied=True,manual_cash_once=True,negative_cases=13,buy_fake_once=True,duplicate=0),flush=True)

    def test_zero_stop_after_actual_update(self):
        from threading import Event
        init=IsolatedOwnedNativeBalanceCadence.__init__
        def configured(obj,**kw):init(obj,**kw,zero_source_enabled=True)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;symbol=h.symbols[0];self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.send(symbol,True);self.receipt(symbol,4);self.receipt(symbol,10)
        with self.lock:self.provider_rows[symbol]=(0,0)
        e=(OriginalOrder(symbol,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),)
        def pair(a):
            return OwnedUSZeroBalance(a,OriginalBook("US",self.account,self.scope.trading_date,self.source_clock(),
                "kis_authenticated_order_book",True,"owned-zero-stop",1,True,True,True,True,True,e,order_rows_digest(e)))
        self.source_override=pair
        entered=Event();release=Event()
        def hook(conn,cursor,statement,params,context,many):
            if statement.lstrip().lower().startswith("update") and self.g.custody.name.lower() in statement.lower() and "closed_member" in str(params):
                entered.set()
                if not release.wait(10):raise RuntimeError("fixture release timeout")
        sa.event.listen(self.engine,"after_cursor_execute",hook)
        try:
            self.advance(5);self.assertTrue(entered.wait(10))
            self.assertEqual("STOP_PENDING",self.driver.stop(timeout=.1).status)
        finally:
            release.set();sa.event.remove(self.engine,"after_cursor_execute",hook)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual((0,0,True),self.position_state(symbol))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(1,len(h.fake.requests))
        self.assertEqual(0,h.c.count(h.c.buy.reserved))
        print("V4_ZERO_STOP_AFTER_UPDATE_ROLLBACK",dict(load=self.n,actual_update=True,stop_pending=True,zero_unverified=True,
            cash_unverified=True,buy_reservations=0,duplicate=0),flush=True)
