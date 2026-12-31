"""Read-only supplemental witnesses from one already-owned boundary invocation.

Never opens a source callback, never applies settlements, never authorizes
an order or a custody/roster update. This narrow first slice proves one
ordinary US ENTRY and one prior zero-local-fill SELL ACK in the same original
cycle. More complicated histories and original BUY dates not actually read
by the boundary remain unproven.
"""
from dataclasses import dataclass
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence
from .buy_cash_gate import _micros
from .buy_settlement_inbox import buy_receipt_body
from .decision_events import Lane
from .decision_payload import decode,event_identity
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from .recovery_budget import BoundaryRecoveryBudget,RecoveryBudgetExpired
from .recovery_sources import OriginalBook,OriginalBalance,original_book_number,original_book_number_aliases
from .settlement_inbox import _digest

_STATES={"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
_ID=("env","account_id","market","trading_epoch_id","strategy_owner","lifecycle_id","action","trade_date","action_instance")
_ECON=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
# Read-only SQL shapes, no schema creation or instantiation of a cash/order gate.
_BUY=sa.table("cc_v4_iso_buy_cash_reservation",*[sa.column(x) for x in (
    "attempt_id","market","account","symbol","epoch","action_key","client_key","writer_term","qty","price_micros",
    "fee_micros","reserved_micros","currency","terminal","filled_qty","filled_cost_micros","native_economics_mode")])
_BO=sa.table("cc_v4_iso_buy_advisory",*[sa.column(x) for x in (
    "identity","digest","action_key","attempt_id","client_key","qty","price_micros","fee_micros","currency","native_evidence")])
_SO=sa.table("cc_v4_iso_advisory_reservation",*[sa.column(x) for x in ("identity","digest","action_key","attempt_id","client_key","qty")])
_EVENTS=sa.table("cc_v4_iso_decision_event",*[sa.column(x) for x in (
    "lane_key","identity","symbol","payload","digest","state","token","term")])

@dataclass(frozen=True)
class OriginalAckSupplement:
    attempt_id: str
    status: str
    original_sell: str = "UNPROVEN"
    original_buy: str = "UNPROVEN"
    current_custody: str = "UNPROVEN"
    local_state_rechecked: bool = False
    native_buy_qty: int | None = None
    observed_holding: int | None = None
    observed_orderable: int | None = None
    original_sell_filled: int | None = None
    original_book_digest: str | None = None
    original_buy_book_digest: str | None = None
    current_custody_digest: str | None = None
    original_sell_observed_at: str | None = None
    original_buy_observed_at: str | None = None
    current_custody_observed_at: str | None = None
    last_confirmed_at: str | None = None
    # Original-day OPEN is not a current account-wide open-order observation.
    current_active_order_status: str = "UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK"
    settlement_authorized: bool = False
    retry_authorized: bool = False

class _Unproven(Exception):pass

def need(condition):
    if not condition:raise _Unproven()

def _one(rows):
    need(len(rows)==1)
    return rows[0]

def _label(target,state):
    return OriginalAckSupplement(target.attempt_id,state)

def _capture_local(g,scope,targets,budget,batch,*,preserve_source_time=False):
    account=sha256(scope.account.encode()).hexdigest()
    rows={}
    try:
        # Optional diagnostics must not obtain another source deadline. Each
        # local projection is bounded and the first reserves source time.
        left=budget.require("ack_supplement_connect",reserve=1.0 if preserve_source_time else 0)
        bounded=BoundaryRecoveryBudget(min(budget.deadline-(1.0 if preserve_source_time else 0),
            budget.clock()+min(left,.75)),budget.clock)
        budget=bounded
        with g.engine.connect() as db:
            if db.dialect.name=="postgresql":
                db=db.execution_options(isolation_level="REPEATABLE READ")
                db.execute(sa.text("SET TRANSACTION READ ONLY"))
            else:
                # Explicit read transaction for consistent SQLite snapshots.
                db.exec_driver_sql("BEGIN")
            def read(q,limit=2):
                budget.prepare(db,"ack_supplement_local")
                result=[dict(x) for x in db.execute(q.limit(limit+1)).mappings()]
                budget.require("ack_supplement_local_done")
                need(len(result)<=limit)
                return result
            lease=read(sa.select(g.recovery_cursor).where(g.recovery_cursor.c.market=="US",
                g.recovery_cursor.c.account==account),limit=1)
            if len(lease)!=1:return {}
            lease=lease[0]
            if (lease["active_token"],lease["owner_generation"],lease["batch_epoch"],lease["batch_date"],lease["active_ids"])!=(
                batch.token,batch.owner_generation,scope.epoch,scope.trading_date,[t.attempt_id for t in targets]):return {}
            for target in targets:
                try:
                    rows[target.attempt_id]=_target_local(g,scope,account,target,read)
                except (_Unproven,SettlementConflict,ValueError,KeyError,TypeError,AttributeError,ArithmeticError):
                    rows[target.attempt_id]=None
        return rows
    except (RecoveryBudgetExpired,sa.exc.SQLAlchemyError):
        return {}

def _target_local(g,scope,account,target,read):
    i=target.identity
    need(i.market=="US" and i.env=="practice" and i.account_id==account and i.trading_epoch_id==scope.epoch
        and i.strategy_owner=="US_STANDARD" and i.action.startswith("SELL:") and i.trade_date<scope.trading_date
        and target.symbol!="TQQQ")
    phys=dict(market="US",account=account,symbol=target.symbol)
    def where(t,**v):return sa.and_(*(t.c[k]==x for k,x in v.items()))
    def table(t,**v):return sa.select(t).where(where(t,**v))
    # A single initial cycle; don't silently ignore another physical binding or
    # another action/attempt in this cycle. Unknown historical complexity is
    # intentionally unproven rather than treated as zero.
    binding=_one(read(table(g.binding,**phys)))
    need((binding["epoch"],binding["owner"],binding["lifecycle"])==(scope.epoch,i.strategy_owner,i.lifecycle_id))
    custody=_one(read(table(g.custody,**phys)))
    need(custody["uncertain"] is False and type(custody["holding"]) is int and custody["holding"]>0)
    writer=_one(read(table(g.writer,market="US",account=account)))
    need(writer["epoch"]==scope.epoch)
    actions=read(table(g.actions,env="practice",market="US",account_id=account,
        trading_epoch_id=scope.epoch,strategy_owner=i.strategy_owner,lifecycle_id=i.lifecycle_id))
    buy_action=_one([a for a in actions if a["action"]=="ENTRY"])
    sell_action=_one([a for a in actions if a["action_key"]==i.action_key])
    need(len(actions)==2 and tuple(sell_action[k] for k in _ID)==tuple(getattr(i,k) for k in _ID))
    bi=SemanticActionIdentity(**{key:buy_action[key] for key in _ID})
    need(bi.action=="ENTRY" and bi.action_instance is None and type(bi.trade_date) is date
        and bi.trade_date<=i.trade_date and bi.action_key==buy_action["action_key"])
    attempts=read(sa.select(g.attempts).where(g.attempts.c.action_key.in_((bi.action_key,i.action_key))))
    bt=_one([t for t in attempts if t["action_key"]==bi.action_key])
    st=_one([t for t in attempts if t["action_key"]==i.action_key])
    need(len(attempts)==2 and st["attempt_id"]==target.attempt_id
        and bt["attempt_no"]==st["attempt_no"]==1 and bt["authoritative"] is True and st["authoritative"] is True)
    qty=custody["holding"]
    need((buy_action["action_state"],buy_action["target_qty"],buy_action["cumulative_filled_qty"],buy_action["remaining_target_qty"],
        buy_action["active_attempt_id"],buy_action["filled_qty_before_attempt"],buy_action["claim_conflicts"])==
        ("SATISFIED",qty,qty,0,None,0,0)
        and (bt["attempt_state"],bt["requested_qty"],bt["cumulative_filled_qty"])==("FILLED",qty,qty))
    need(sell_action["action_state"]=="IN_FLIGHT"
        and (sell_action["cumulative_filled_qty"],sell_action["filled_qty_before_attempt"],sell_action["claim_conflicts"],
             sell_action["active_attempt_id"])==(0,0,0,st["attempt_id"])
        and (st["attempt_state"],st["cumulative_filled_qty"])==("ACKED",0)
        and 0<st["requested_qty"]<=qty and sell_action["target_qty"]==sell_action["remaining_target_qty"]==st["requested_qty"])
    attempt_ids=(bt["attempt_id"],st["attempt_id"]);action_keys=(bi.action_key,i.action_key)
    client_keys=(bt["client_order_key"],st["client_order_key"])
    no_send=g.local_no_send;cancel=g.cancel_proofs
    need(not read(sa.select(no_send).where(sa.or_(
        no_send.c.attempt_id.in_(attempt_ids),no_send.c.action_key.in_(action_keys),
        sa.and_(no_send.c.market=="US",no_send.c.account==account,no_send.c.client_key.in_(client_keys)))))
        and not read(sa.select(cancel).where(cancel.c.attempt_id.in_(attempt_ids))))
    def linked_physical(t):
        return sa.select(t).where(sa.or_(where(t,**phys),
            t.c.attempt_id.in_(attempt_ids),t.c.action_key.in_(action_keys)))
    br=_one(read(linked_physical(_BUY)));sr=_one(read(linked_physical(g.reservations)))
    need(all((row["market"],row["account"],row["symbol"])==("US",account,target.symbol) for row in (br,sr)))
    need((br["attempt_id"],br["epoch"],br["action_key"],br["client_key"],br["qty"],br["filled_qty"],br["currency"])==
        (bt["attempt_id"],scope.epoch,bi.action_key,bt["client_order_key"],qty,qty,"USD")
        and (sr["attempt_id"],sr["action_key"],sr["client_key"],sr["requested"],sr["filled"],sr["terminal"])==
        (st["attempt_id"],i.action_key,st["client_order_key"],st["requested_qty"],0,False))
    # Local historical terminal BUY cash state is not a native cash proof.
    need(br["filled_cost_micros"]>0)
    ackrows=read(sa.select(g.ack_bindings).where(sa.or_(where(g.ack_bindings,**phys),
        g.ack_bindings.c.attempt_id.in_(attempt_ids))))
    need(all((row["market"],row["account"],row["symbol"])==("US",account,target.symbol) for row in ackrows))
    ba=_one([a for a in ackrows if a["attempt_id"]==bt["attempt_id"]])
    sla=_one([a for a in ackrows if a["attempt_id"]==st["attempt_id"]])
    need(len(ackrows)==2)
    for a,t,ident,side in ((ba,bt,bi,"BUY"),(sla,st,i,"SELL")):
        need((a["side"],a["trade_date"],a["client_key"])==(side,ident.trade_date,t["client_order_key"])
            and all(isinstance(a[k],str) and a[k] for k in ("broker_order_no","exchange","proof_digest")))
        peers=read(sa.select(g.ack_bindings).where(g.ack_bindings.c.market=="US",g.ack_bindings.c.account==account,
            g.ack_bindings.c.trade_date==a["trade_date"],g.ack_bindings.c.exchange==a["exchange"],
            g.ack_bindings.c.broker_order_no.in_(original_book_number_aliases("US",a["broker_order_no"]))))
        need(peers==[a])
    def linked(t):
        return sa.select(t).where(sa.or_(t.c.attempt_id.in_(attempt_ids),t.c.action_key.in_(action_keys)))
    journals=read(linked(g.dispatch_journal))
    bo=_one(read(linked(_BO)))
    so=_one(read(linked(_SO)))
    need(len(journals)==2 and (bo["price_micros"],bo["fee_micros"],bo["currency"])==(br["price_micros"],br["fee_micros"],"USD"))
    event_rows=[]
    for t,r,o,ident,lane in ((bt,br,bo,bi,Lane.ENTRY),(st,sr,so,i,Lane.PB1_PROTECTION)):
        journal=_one([j for j in journals if j["attempt_id"]==t["attempt_id"]])
        need((journal["action_key"],journal["writer_term"])==(ident.action_key,r["writer_term"])
            and journal["status"] in _STATES
            and (o["attempt_id"],o["action_key"],o["client_key"],o["qty"])==
            (t["attempt_id"],ident.action_key,t["client_order_key"],t["requested_qty"]))
        event=_one(read(table(_EVENTS,identity=o["identity"])))
        item=decode(event["payload"],event["digest"])
        day_scope=type(scope)("US",scope.account,ident.trade_date,scope.epoch)
        need((event["state"],event["token"],event["term"],event["symbol"],event["digest"],event["lane_key"])==
            ("DONE",None,None,target.symbol,o["digest"],IsolatedDurableDecisionInbox.key(day_scope,lane))
            and item.event.scope==day_scope and item.event.symbol==target.symbol and event_identity(item)==event["identity"])
        event_rows.append(event)
    receipt=g.receipts
    recs=read(sa.select(receipt).where(sa.or_(where(receipt,**phys),
        receipt.c.attempt_id.in_(attempt_ids),receipt.c.body["attempt_id"].as_string().in_(attempt_ids),
        sa.and_(receipt.c.body["observation"]["account_scope"].as_string()==account,
            receipt.c.body["observation"]["market"].as_string()=="US",
            receipt.c.body["observation"]["client_order_key"].as_string().in_(client_keys)))),limit=32)
    need(all((row["market"],row["account"],row["symbol"])==("US",account,target.symbol) for row in recs))
    need(bool(recs))
    observations=[]
    for rec in recs:
        need(rec["attempt_id"]==bt["attempt_id"] and rec["state"]=="APPLIED"
            and rec["native_kr_book_proof"] is None and _digest(rec["body"])==rec["digest"])
        body=rec["body"];ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
        raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
        raw["execution_price"]=Decimal(raw["execution_price"]);obs=SettlementObservation(**raw)
        expected=("practice","US",account,scope.epoch,i.strategy_owner,i.lifecycle_id,bt["client_order_key"],bi.trade_date,ba["exchange"],"BUY","USD")
        need(SemanticActionIdentity(**ident)==bi and body==buy_receipt_body(bi,target.symbol,bt["attempt_id"],obs)
            and tuple(getattr(obs,k) for k in _ECON)==expected
            and obs.broker_order_no in original_book_number_aliases("US",ba["broker_order_no"])
            and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and type(obs.cumulative_qty) is int
            and obs.requested_qty==qty and 0<obs.cumulative_qty<=qty
            and obs.execution_price.is_finite() and obs.execution_price>0)
        observations.append(obs)
    full=_one([o for o in observations if o.cumulative_qty==qty])
    need(len(set(o.cumulative_qty for o in observations))==len(observations))
    sk=canonical_settlement_key(full)
    def economic(t):
        return sa.select(t).where(t.c.market=="US",t.c.account_scope==account,sa.or_(
            sa.and_(t.c.trading_epoch_id==scope.epoch,t.c.position_cycle_id==i.lifecycle_id),
            t.c.client_order_key.in_((bt["client_order_key"],st["client_order_key"]))))
    app=_one(read(economic(applications)))
    evs=read(economic(evidence),limit=32)
    notional=full.execution_price*Decimal(qty)
    need(app["settlement_key"]==sk and tuple(app[k] for k in _ECON)==expected
        and (app["requested_qty"],app["applied_qty"],app["priced_qty"],app["price_status"],app["settlement_status"])==
        (qty,qty,qty,"CONFIRMED","SETTLED") and app["applied_notional"]==notional
        and _micros(notional,"USD")==br["filled_cost_micros"]
        and app["last_evidence_id"]==_evidence_id(full)
        and set(e["evidence_id"] for e in evs)==set(_evidence_id(o) for o in observations))
    for obs in observations:
        e=_one([e for e in evs if e["evidence_id"]==_evidence_id(obs)])
        need(e["settlement_key"]==sk and tuple(e[k] for k in _ECON)==expected
            and e["broker_order_no"] in original_book_number_aliases("US",ba["broker_order_no"])
            and (e["evidence_type"],e["evidence_digest"],e["confirmed_cumulative_qty"],e["execution_price"])==
            (obs.evidence_type,obs.evidence_digest,obs.cumulative_qty,obs.execution_price))
    # Keep complete selected row projections, including source/owner/revision
    # and timestamps, for an independent fresh post-source equality check.
    sortedrows=lambda rs,key:tuple(sorted(rs,key=lambda r:r[key]))
    return dict(buy_day=bi.trade_date,sell_day=i.trade_date,buy_ack=ba,sell_ack=sla,qty=qty,
        sell_qty=st["requested_qty"],notional=notional,
        snapshot=(binding,custody,writer,sortedrows(actions,"action_key"),sortedrows(attempts,"attempt_id"),
            br,sr,sortedrows(ackrows,"attempt_id"),sortedrows(journals,"attempt_id"),bo,so,
            tuple(event_rows),sortedrows(recs,"digest"),app,sortedrows(evs,"evidence_id")))

class BoundaryOriginalAckCapture:
    """Only holds observations from the surrounding exact invocation."""
    def __init__(self,g,scope,targets,budget,now,batch):
        self.g=g;self.scope=scope;self.targets=targets;self.budget=budget;self.now=now;self.batch=batch
        self.initial={};self.books={};self.balance=None
        self.account=sha256(scope.account.encode()).hexdigest()
        self.started=now()
        if scope.market=="US":self.initial=_capture_local(g,scope,targets,budget,batch,preserve_source_time=True)

    def note_balance(self,value,start,end):
        if self.balance is None:self.balance=(value,start,end)

    def note_book(self,day,value,start,end):
        if day not in self.books:self.books[day]=(value,start,end)

    def finish(self):
        if self.scope.market!="US":return ()
        if not self.initial:return tuple(_label(t,"READONLY_EVIDENCE_INCOMPLETE") for t in self.targets)
        try:
            fresh=_capture_local(self.g,self.scope,self.targets,self.budget,self.batch)
            at=self.now()
            need(isinstance(at,datetime) and at.tzinfo is not None and at.utcoffset() is not None
                and at.astimezone(ZoneInfo("America/New_York")).date()==self.scope.trading_date
                and at>=self.started)
            self.budget.require("ack_supplement_final")
        except (_Unproven,RecoveryBudgetExpired,ValueError,TypeError,AttributeError):
            return tuple(_label(t,"READONLY_EVIDENCE_INCOMPLETE") for t in self.targets)
        result=[]
        for target in self.targets:
            initial=self.initial.get(target.attempt_id)
            if initial is None:
                result.append(_label(target,"READONLY_LOCAL_ORIGINAL_UNPROVEN"));continue
            if fresh.get(target.attempt_id)!=initial:
                result.append(_label(target,"READONLY_LOCAL_STATE_CHANGED"));continue
            result.append(self._assess(target,initial,at))
        return tuple(result)

    def _book(self,day,at):
        v=self.books.get(day)
        if v is None:return None
        book,start,end=v
        try:
            if (isinstance(book,OriginalBook) and self.started<=start<=end<=at
                    and (at-start).total_seconds()<=120 and book.verified(market="US",account_scope=self.account,
                        query_date=day,started=start,ended=end)):return book
        except (ValueError,TypeError,AttributeError,ArithmeticError):pass
        return None

    def _assess(self,t,local,at):
        def original(day,ack):
            book=self._book(day,at)
            if book is None:return None,None
            return book,next((o for o in book.rows if o.exchange==ack["exchange"]
                and original_book_number("US",o.order_no)==original_book_number("US",ack["broker_order_no"])),None)
        bb,b=original(local["buy_day"],local["buy_ack"])
        sb,s=original(local["sell_day"],local["sell_ack"])
        buy_ok=(b is not None and b.symbol==t.symbol and b.side=="BUY" and b.requested==b.filled==local["qty"]
            and b.open_qty==b.cancelled==0 and b.notional==local["notional"])
        sell_ok=(s is not None and s.symbol==t.symbol and s.side=="SELL" and s.requested==local["sell_qty"])
        custody=None;bal=None
        if self.balance is not None:
            obj,start,end=self.balance
            try:
                if (isinstance(obj,OriginalBalance) and self.started<=start<=end<=at
                    and (at-start).total_seconds()<=120 and obj.verified(market="US",account_scope=self.account,
                        epoch=self.scope.epoch,trade_date=self.scope.trading_date,started=start,ended=end)):
                    bal=obj;custody=next((r for r in obj.rows if r.symbol==t.symbol),None)
            except (ValueError,TypeError,AttributeError,ArithmeticError):pass
        custody_match=custody is not None and custody.holding==local["qty"]
        status=("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED"
            if buy_ok and sell_ok and s.filled==0 and custody_match else "READONLY_EVIDENCE_INCOMPLETE")
        sell_label=("ORIGINAL_SELL_UNPROVEN" if not sell_ok else
            "ORIGINAL_DAY_SELL_FILL_OBSERVED" if s.filled else
            "ORIGINAL_DAY_SELL_OPEN_OBSERVED" if s.open_qty else "ORIGINAL_DAY_SELL_ZERO_CANCEL_OBSERVED")
        return OriginalAckSupplement(t.attempt_id,status,original_sell=sell_label,
            original_buy="NATIVE_ORIGINAL_BUY_VERIFIED" if buy_ok else "NATIVE_ORIGINAL_BUY_UNPROVEN",
            current_custody=("CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY" if custody_match else
                "CURRENT_CUSTODY_LOCAL_QUANTITY_CONFLICT" if custody is not None else "CURRENT_CUSTODY_UNPROVEN"),
            local_state_rechecked=True,native_buy_qty=b.filled if buy_ok else None,
            observed_holding=custody.holding if custody is not None else None,
            observed_orderable=custody.orderable if custody is not None else None,
            original_sell_filled=s.filled if sell_ok else None,
            original_book_digest=sb.rows_sha256 if sell_ok else None,
            original_buy_book_digest=bb.rows_sha256 if buy_ok else None,
            current_custody_digest=bal.rows_sha256 if custody is not None else None,
            original_sell_observed_at=sb.observed_at.isoformat() if sell_ok else None,
            original_buy_observed_at=bb.observed_at.isoformat() if buy_ok else None,
            current_custody_observed_at=bal.observed_at.isoformat() if custody is not None else None,
            last_confirmed_at=at.isoformat())
