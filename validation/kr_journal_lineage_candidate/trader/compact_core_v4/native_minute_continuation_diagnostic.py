"""Validation-only active trusted callback one-use PRE-RESERVE_READING continuation.
No arbitrary driver re-entry, requeue, real source auth, or product activation.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime,timedelta
from threading import Event,current_thread,local
from time import monotonic
import sqlalchemy as sa
from .decision_events import Lane
from .decision_payload import encode
from .native_minute_source_debt_diagnostic import _Witness,_ReadTicket,_hex,SourceDebtUnproven
from .native_minute_overlap_diagnostic import _canonical

@dataclass(frozen=True)
class _ReadingNotice:
    claim:object
    owner_token:object
    acquisition:str
    ticket:_ReadTicket
    witness:_Witness
    action_key:str
    attempt_id:str
    client_key:str
    qty:int
    price:object
    fee:object
    policy:str
    writer_term:int
    cutoff:datetime
    observed_now:datetime
    mono_cutoff:float
    event:Event

class _Invocation:
    def __init__(self,owner,claim):
        self.owner=owner;self.claim=claim;self.thread=current_thread();self.notice=None;self.started=monotonic()
        self.waited=False;self.ready=False;self.cash_checked=False;self.result="NO_NOTICE"

class _ActiveReadingContinuation:
    """Selected fixture owned callback; only exact active entry thread may opt in."""
    def __init__(self,debt):
        if debt.source._source_debt is not debt or debt._continuation is not None:raise ValueError("exact selected debt source")
        self.debt=debt;self._tls=local();self._waiter=None;self._journal_lineage_fixture=None;debt._continuation=self
    def enable_journal_lineage_fixture(self,fixture):
        from .native_journal_lineage_diagnostic import _JournalLineageFixture
        if (type(fixture) is not _JournalLineageFixture or not fixture.installed or fixture.g is not self.debt.rt._gateway
                or self._journal_lineage_fixture is not None or self.debt.source._owner is None
                or self.debt.source._owner._driver_token is not None):raise ValueError("exact fresh private lineage fixture")
        self._journal_lineage_fixture=fixture
    def _active(self,slot):
        d=self.debt;owner=slot.owner
        with owner._guard:
            owns=owner._threads.get("entry") is current_thread() and owner._driver_token is not None
        return (owns and slot.thread is current_thread() and d._owner_fields(owner) is not None
            and d.source._owner is owner and d.source._entry_current(owner))
    @contextmanager
    def invocation(self,owner,claim):
        if getattr(self._tls,"slot",None) is not None:raise ValueError("one owned callback")
        slot=_Invocation(owner,claim)
        if not self._active(slot) or claim.scope!=self.debt.scope or claim.lane is not Lane.ENTRY:raise ValueError("exact owned entry callback required")
        self._tls.slot=slot
        try:yield slot
        finally:
            with self.debt._guard:
                if self._waiter is slot:self._waiter=None
            self._tls.slot=None
    def signal(self,ticket):
        d=self.debt
        with d._guard:
            slot=self._waiter
            if slot is not None and slot.notice is not None and slot.notice.ticket is ticket:slot.notice.event.set()
    def _claim_current(self,c,claim):
        d=self.debt;e=d.rt._inbox.events
        row=c.execute(sa.select(e).where(e.c.lane_key==d.key,e.c.identity==claim.identity)).mappings().one_or_none()
        payload,digest=encode(claim.item)
        return row is not None and (row["state"],row["token"],row["term"],row["digest"],row["payload"],row["symbol"])==(
            "CLAIMED",claim.token,claim.term,digest,payload,claim.item.event.symbol)
    def note(self,claim,quote,now,max_age,reservation,policy):
        """Called only at actual original READY source witness failure before any lower call."""
        slot=getattr(self._tls,"slot",None);d=self.debt
        if slot is None or slot.notice is not None or slot.claim is not claim or not self._active(slot):return
        cutoff=min(quote.event.source_at,quote.event.observed_at)+max_age
        remaining=(cutoff-now).total_seconds();mono_cutoff=slot.started+min(1.0,max(0.,remaining))
        if not 0<remaining<=max_age.total_seconds():return
        symbol=claim.item.event.symbol;digest=encode(claim.item)[1]
        if not d.source._valid_entry(symbol,claim.identity,digest):return
        with d._guard:
            ticket=d._tickets.get(symbol);old=d._local_current.get(symbol);w=d._local_links.get(symbol,{}).get(claim.identity)
            if (ticket is None or old is None or w is None or ticket.read_token not in d._pending_reads or w.event_digest!=digest
                    or ticket.read_seq!=old[0]+1 or ticket.revision!=old[2]):return
        try:
            with d.engine.connect() as c:
                fields=d._owner_fields(slot.owner);row=d._row(c,symbol)
                if (not d._mode_current(c) or not d._matches(row,fields) or not self._claim_current(c,claim)
                    or (row["state"],row["read_seq"],row["read_token"],row["revision"],row["plan_digest"])!=(
                        "READING",ticket.read_seq,ticket.read_token,ticket.revision,old[3])):return
                link=c.execute(sa.select(d.links).where(d.links.c.identity==claim.identity)).mappings().one_or_none()
                if link is None or (link["witness_digest"],_canonical(link["body"]))!=(w.digest,w.canonical_body):return
        except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError):return
        if not self._active(slot):return
        notice=_ReadingNotice(claim,d._owner_token,d.nonce,ticket,w,reservation["identity"].action_key,
            reservation["attempt_id"],reservation["client_order_key"],reservation["qty"],reservation["limit_price"],
            reservation["fee_buffer"],policy,reservation["writer_term"],cutoff,now,mono_cutoff,Event())
        with d._guard:
            if (self._waiter is not None or d._tickets.get(symbol) is not ticket or ticket.read_token not in d._pending_reads
                    or d._local_current.get(symbol)!=old or d._local_links.get(symbol,{}).get(claim.identity)!=w):return
            slot.notice=notice;self._waiter=slot
    def _budget(self,slot):
        if not self._active(slot) or slot.notice is None:return False
        n=slot.notice;d=self.debt
        now=d.rt._entry.clock()
        return (d._owner_token is n.owner_token and d.nonce==n.acquisition and monotonic()<=n.mono_cutoff
            and isinstance(now,datetime) and now.tzinfo is not None and n.observed_now<=now<=n.cutoff)
    def _exact_current(self,c,slot,*,share=False):
        if not self._budget(slot):return False
        n=slot.notice;d=self.debt
        if not self._claim_current(c,n.claim):return False
        w=d._witness(c,n.claim.item,n.claim.identity,encode(n.claim.item)[1],lock=share)
        if w!=n.witness:return False
        row=d._row(c,n.ticket.symbol,share=share)
        return (row is not None and (row["state"],row["read_token"],row["read_seq"],row["revision"])==
            ("CURRENT",n.ticket.read_token,n.ticket.read_seq,n.ticket.revision) and self._budget(slot))
    def wait_once(self,slot,result):
        if getattr(self._tls,"slot",None) is not slot or slot.waited or slot.notice is None or result.status!="KR_NATIVE_SOURCE_DEBT_UNPROVEN":return False
        slot.waited=True
        if not self._budget(slot):slot.result="EXPIRED_OR_OWNER";return False
        n=slot.notice
        if not n.event.wait(max(0.,n.mono_cutoff-monotonic())):slot.result="WAIT_EXPIRED";return False
        try:
            with self.debt.engine.connect() as c:
                if not self._exact_current(c,slot):slot.result="EXACT_SOURCE_OR_CLAIM_UNPROVEN";return False
        except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,SourceDebtUnproven):
            slot.result="EXACT_SOURCE_OR_CLAIM_UNPROVEN";return False
        slot.ready=True;slot.result="EXACT_SAME_TICKET_READY";return True
    def quote_deadline(self,claim,reservation,policy,proposed):
        slot=getattr(self._tls,"slot",None)
        if slot is None or not slot.ready:return proposed
        n=slot.notice
        if (slot.claim is not claim or not self._budget(slot) or slot.cash_checked or
            (reservation["identity"].action_key,reservation["attempt_id"],reservation["client_order_key"],reservation["qty"],
             reservation["limit_price"],reservation["fee_buffer"],policy,reservation["writer_term"])!=(
                n.action_key,n.attempt_id,n.client_key,n.qty,n.price,n.fee,n.policy,n.writer_term)):return None
        return min(proposed,n.cutoff)
    def before_cash_dml(self,c,request,identity,symbol,attempt,client,scope,qty):
        slot=getattr(self._tls,"slot",None)
        if slot is None or not slot.ready:return True
        n=slot.notice;d=self.debt;h=d.rt._cash_gate;g=h.g
        if (slot.cash_checked or request is None or request.claim is not n.claim or
                (identity.action_key,symbol,attempt,client,scope,qty)!=(n.action_key,n.ticket.symbol,n.attempt_id,n.client_key,d.scope,n.qty)):return False
        slot.cash_checked=True
        if not self._exact_current(c,slot,share=True):return False
        # Actual original writer/cash/custody already locked; no lower claim
        # or cash DML yet. Exact fresh unique binding and all target anchors.
        a,t=g.actions,g.attempts
        def present(table,*pred):
            return c.execute(sa.select(sa.literal(1)).select_from(table).where(*pred).limit(1)).first() is not None
        physical=lambda tab:(tab.c.market=="KR",tab.c.account==identity.account_id,tab.c.symbol==symbol)
        bindings=c.execute(sa.select(g.binding.c.epoch,g.binding.c.owner,g.binding.c.lifecycle).where(*physical(g.binding))).all()
        if bindings!=[(scope.epoch,"PB1",identity.lifecycle_id)]:return False
        if present(a,a.c.market=="KR",a.c.account_id==identity.account_id,a.c.strategy_owner=="PB1",a.c.lifecycle_id==identity.lifecycle_id):return False
        if present(t,sa.or_(t.c.attempt_id==attempt,t.c.action_key==identity.action_key,t.c.client_order_key==client)):return False
        for tab in (g.reservations,h.reserved,g.ack_bindings,g.receipts,g.local_no_send):
            if present(tab,*physical(tab)) or present(tab,tab.c.attempt_id==attempt):return False
            if "client_key" in tab.c and present(tab,tab.c.client_key==client):return False
        if self._journal_lineage_fixture is None:
            if present(g.dispatch_journal,sa.or_(g.dispatch_journal.c.attempt_id==attempt,g.dispatch_journal.c.action_key==identity.action_key)):return False
            # Exact native inner journal scope can survive a missing/wrong outer
            # physical linkage. Unknown possible-send rows remain conservative
            # fixture-only debt; do not infer a safe absence from outer IDs.
            for outer,action,state,body in c.execute(sa.select(g.dispatch_journal.c.attempt_id,g.dispatch_journal.c.action_key,
                    g.dispatch_journal.c.status,g.dispatch_journal.c.kr_native_intent)):
                if body is None:
                    if state in ("POSSIBLE_SEND","FAKE_ACK_LOST"):return False
                    continue
                if type(body) is not dict or not all(type(body.get(k)) is str and body[k] for k in
                        ("market","account_scope","symbol","client_key","position_cycle_id","attempt_id","action_key","side")):return False
                if body["market"]!="KR" or body["account_scope"]!=identity.account_id:continue
                if body["side"] not in ("BUY","SELL") or (body["attempt_id"],body["action_key"])!=(outer,action):return False
                if body["side"]=="BUY" and not _hex(body.get("event_id")):return False
                if (body["symbol"]==symbol or body["client_key"]==client or body["position_cycle_id"]==identity.lifecycle_id
                        or body.get("event_id")==n.claim.identity):return False
        else:
            if self._journal_lineage_fixture.debt(c,g.dispatch_journal,account=identity.account_id,symbol=symbol,
                client=client,cycle=identity.lifecycle_id,event=n.claim.identity,attempt=attempt,action=identity.action_key):return False
        if present(g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt):return False
        for tab in (d.rt._buy.outcomes,d.rt._sell.outcomes):
            e=d.rt._inbox.events
            if present(tab,sa.or_(tab.c.identity==n.claim.identity,tab.c.action_key==identity.action_key,tab.c.attempt_id==attempt,tab.c.client_key==client)):return False
            if c.execute(sa.select(tab.c.identity).select_from(tab.outerjoin(e,e.c.identity==tab.c.identity)).where(
                sa.or_(e.c.identity.is_(None),e.c.symbol==symbol)).limit(1)).first():return False
        from trader.settlement.schema import applications,evidence
        if c.execute(sa.select(evidence.c.settlement_key).select_from(evidence.outerjoin(applications,evidence.c.settlement_key==applications.c.settlement_key)).where(applications.c.settlement_key.is_(None)).limit(1)).first():return False
        for tab in (applications,evidence):
            if present(tab,tab.c.market=="KR",tab.c.account_scope.in_((scope.account,identity.account_id)),
                sa.or_(tab.c.position_cycle_id==identity.lifecycle_id,tab.c.client_order_key==client)):return False
        return self._budget(slot)
    def post_cash_ok(self,c,claim,witness):
        slot=getattr(self._tls,"slot",None)
        if slot is None or not slot.ready:return True
        # Lane may already be DONE by second existing linked guard; source
        # SHARE row held by before_cash_dml, keep original claim/event and cap.
        n=slot.notice;d=self.debt
        row=d._row(c,n.ticket.symbol,share=True)
        return (slot.cash_checked and slot.claim is claim and witness==n.witness and self._budget(slot)
            and (row["state"],row["read_seq"],row["read_token"],row["revision"])==
                ("CURRENT",n.ticket.read_seq,n.ticket.read_token,n.ticket.revision))
