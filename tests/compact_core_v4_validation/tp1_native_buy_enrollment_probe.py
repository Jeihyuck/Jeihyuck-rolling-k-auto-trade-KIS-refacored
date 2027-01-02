"""Validation-only atomic BUY enrollment probe. No product runtime imports.

Uses an explicit test-only instrumentation context on the original entry runner.
A synthetic candidate envelope is built before the actual native-shaped BUY
decision. It is retained inside the original cash/action/outcome transaction,
not reconstructed from an old position. This proves only transaction placement
and local lineage on isolated fixtures, not authentic policy or broker source,
sell authority, migration or an executable candidate.
"""
from contextlib import ExitStack, contextmanager
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from unittest.mock import patch

import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane, EventKind
from trader.compact_core_v4.decision_payload import encode, event_identity
from trader.compact_core_v4.kr_ack_evidence import _digest as kr_digest
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest_fn
from trader.compact_core_v4.buy_settlement_inbox import buy_receipt_body
from trader.compact_core_v4.original_ack_identity import receipt_ack_matches
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,ExactKRCumulativeBuyObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence


def dump(v):
    return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)


def dg(v):
    return sha256(dump(v).encode()).hexdigest()


def is_sha(v):
    return type(v) is str and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def check(cond,message):
    if not cond:raise RuntimeError("FIXTURE_ENROLLMENT:"+message)


def identity_body(ident):
    return dict(env=ident.env,market=ident.market,account=ident.account_id,epoch=ident.trading_epoch_id,
                owner=ident.strategy_owner,cycle=ident.lifecycle_id,action=ident.action,
                action_instance=ident.action_instance,trade_date=ident.trade_date.isoformat(),action_key=ident.action_key)


def key(ident):
    return dict(market=ident.market,account=ident.account_id,owner=ident.strategy_owner,cycle=ident.lifecycle_id)


def fixture_envelope(*,ident,symbol,claim,style):
    check(type(ident) is SemanticActionIdentity and ident.env=="practice" and
          ((ident.market=="KR" and ident.strategy_owner=="PB1" and ident.action=="BUY_ENTRY:ENTRY" and symbol!="122630")
           or (ident.market=="US" and ident.strategy_owner=="US_STANDARD" and ident.action=="ENTRY" and symbol!="TQQQ"))
          and ident.action_instance is None and style=="ENTRY_PULLBACK" and claim.lane is Lane.ENTRY
          and claim.item.event.symbol==symbol and claim.scope.market==ident.market
          and sha256(claim.scope.account.encode()).hexdigest()==ident.account_id and claim.scope.epoch==ident.trading_epoch_id
          and claim.scope.trading_date==ident.trade_date,"fixture envelope scope")
    _,event_digest=encode(claim.item)
    body=dict(version="FIXTURE_ONLY_TP1_CANDIDATE_NO_ORDER",fixture_only=True,identity=identity_body(ident),symbol=symbol,
              entry_style=style,legacy_contract_sha=dg({"fixture_legacy_no_authority":ident.market}),
              mode="KR_SELECTIVE" if ident.market=="KR" else "US_SELECTIVE",buy_bar_event_id=claim.identity,
              buy_bar_event_digest=event_digest)
    return dump(body),dg(body)


class FixtureEnrollmentProbe:
    def __init__(self,runtime,*,ident,symbol,claim,style):
        self.rt=runtime;self.g=runtime._gateway;self.buy=runtime._cash_gate
        self.handoff=runtime._buy;self.inbox=runtime._inbox;self.engine=self.g.engine
        self.ident,self.symbol,self.claim,self.style=ident,symbol,claim,style
        self.envelope,self.contract_sha=fixture_envelope(ident=ident,symbol=symbol,claim=claim,style=style)
        self.metadata=sa.MetaData()
        self.table=sa.Table("cc_v4_fixture_native_buy_enrollment",self.metadata,
            *[sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle")],
            sa.Column("attempt_id",sa.String,nullable=False,unique=True),
            sa.Column("contract_sha",sa.String(64),nullable=False),
            sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.insert_count=0

    def _one(self,c,t,where):
        return c.execute(sa.select(t).where(self.g._where(t,where))).mappings().one_or_none()

    def extra_enrollment_body(self,*,native,ctx):
        """Validation extension hook; original synthetic fixture unchanged."""
        return {}

    def _before_commit(self,c,*,native,ctx,lower):
        """Called after successful original reserve only inside same _conn."""
        ident=self.ident;symbol=self.symbol;claim=self.claim;g=self.g
        attempt=native["attempt_id"];client=native["client_order_key"];n=native["qty"];term=native["writer_term"]
        check(c.engine is self.engine and c.in_transaction(),"same active original transaction")
        check(lower["_conn"] is c and lower["identity"]==ident and lower["scope"]==claim.scope
            and lower["symbol"]==symbol and lower["attempt_id"]==attempt and lower["client_order_key"]==client
            and lower["qty"]==n and lower["writer_term"]==term,"lower exact original invocation")
        physical=dict(market=ident.market,account=ident.account_id,symbol=symbol);k=key(ident)
        writer=self._one(c,g.writer,{x:v for x,v in physical.items() if x!="symbol"})
        custody=self._one(c,g.custody,physical)
        check(writer is not None and writer["epoch"]==ident.trading_epoch_id and writer["term"]==term
            and custody is not None and custody["uncertain"] is False and custody["holding"]==0 and custody["orderable"]==0
            and custody["snapshot_id"]==native["custody_snapshot_id"],"writer and original new empty custody")
        b=g.binding
        owners=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,dict(**physical,epoch=ident.trading_epoch_id))).limit(2)).all()
        check(owners==[(ident.strategy_owner,ident.lifecycle_id)],"unique prospective physical lifecycle")
        action=self._one(c,g.actions,{"action_key":ident.action_key});t=self._one(c,g.attempts,{"attempt_id":attempt})
        r=self._one(c,self.buy.reserved,{"attempt_id":attempt})
        check(action is not None and action["target_qty"]==n and action["active_attempt_id"]==attempt and action["action_state"]=="IN_FLIGHT"
              and action["cumulative_filled_qty"] in (None,0) and action["lifecycle_id"]==ident.lifecycle_id
              and t is not None and t["action_key"]==ident.action_key and t["attempt_no"]==1 and
              t["requested_qty"]==n and t["client_order_key"]==client and t["attempt_state"]=="CREATED"
              and r is not None and r["action_key"]==ident.action_key and r["qty"]==n and r["client_key"]==client
              and all(r[x]==v for x,v in physical.items()) and r["terminal"] is False and r["filled_qty"]==0,
              "exact first original cash claim")
        # Any prior BUY enrollment, order send, or linked economic result is
        # denied. This is a prospective fixture, not a repair/backfill.
        check(self._one(c,self.table,k) is None and self._one(c,g.dispatch_journal,{"attempt_id":attempt}) is None
              and self._one(c,g.ack_bindings,{"attempt_id":attempt}) is None
              and self._one(c,self.handoff.outcomes,{"identity":claim.identity}) is None
              and c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.attempt_id==attempt).limit(1)).first() is None,
              "before outcome/send or receipt")
        p,d=encode(claim.item)
        ev=self._one(c,self.inbox.events,{"identity":claim.identity})
        check(ev is not None and ev["state"]=="CLAIMED" and ev["token"]==claim.token and ev["term"]==claim.term
            and ev["digest"]==d and ev["payload"]==p and event_identity(claim.item)==claim.identity,
            "exact original claimed bar")
        q=ctx["quote"];qev=q.event
        check(ctx["style"]==self.style and qev.kind is EventKind.QUOTE and qev.scope==claim.scope and qev.symbol==symbol
              and qev.source_at<=qev.observed_at<=ctx["now"] and q.ask is not None,
              "actual native-shaped evaluator quote/input")
        evidence=native["_native_evidence"];check(is_sha(evidence),"native evaluator digest")
        orig=native.get("_kr_buy_proof")
        if ident.market=="KR":
            check(isinstance(orig,dict) and orig.get("event_id")==claim.identity and orig.get("event_digest")==d
                and orig.get("evidence")==evidence and orig.get("action_key")==ident.action_key
                and orig.get("attempt_id")==attempt and orig.get("client_key")==client
                and orig.get("symbol")==symbol and orig.get("requested_qty")==n,"original KR native BUY proof")
        else:check(orig is None,"US route proof kind")
        body=dict(envelope=self.envelope,contract_sha=self.contract_sha,identity=identity_body(ident),symbol=symbol,
                  attempt_id=attempt,client_key=client,requested_qty=n,native_evidence=evidence,
                  native_kr_digest=kr_digest(orig) if orig is not None else None,
                  bar_event_id=claim.identity,bar_event_digest=d,
                  bar_source_at=claim.item.event.source_at.isoformat(),bar_observed_at=claim.item.event.observed_at.isoformat(),
                  buy_quote_source_at=qev.source_at.isoformat(),buy_quote_observed_at=qev.observed_at.isoformat(),
                  buy_quote_generation=qev.generation,buy_quote_sequence=qev.sequence,buy_quote_clock=qev.clock_source.value,
                  buy_quote_bid=str(q.bid),buy_quote_ask=str(q.ask),buy_decision_at=ctx["now"].isoformat(),
                  quote_source_id=qev.source_id,style=ctx["style"],fixture_only=True)
        extra=self.extra_enrollment_body(native=native,ctx=ctx)
        check(type(extra) is dict and not set(extra)&set(body),"immutable extra envelope")
        body.update(extra)
        c.execute(self.table.insert().values(**k,attempt_id=attempt,contract_sha=self.contract_sha,body=dump(body),digest=dg(body)))
        self.insert_count+=1

    @contextmanager
    def capture(self,*,after_insert=None):
        """Private test instrumentation; never installed in actual runtime."""
        h=self.handoff
        evaluator_name="_reserve_kr_native_advisory" if self.ident.market=="KR" else "reserve_us_native_advisory"
        original_eval=getattr(h,evaluator_name);original_handoff=h.reserve_then_complete
        original_cash=self.buy.reserve_initial_buy
        ctx={};inside=[False]
        def eval_capture(claim,**kw):
            check(claim==self.claim and not ctx,"one exact evaluator invocation")
            ctx.update(quote=kw["quote"],style=kw["style"],now=kw["now"])
            return original_eval(claim,**kw)
        def handoff_capture(claim,**native):
            check(claim==self.claim and native["identity"]==self.ident and ctx and not inside[0],"one exact native handoff")
            inside[0]=True
            def cash_capture(**lower):
                result=original_cash(**lower)
                if result.status=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                    self._before_commit(lower["_conn"],native=native,ctx=ctx,lower=lower)
                    if after_insert is not None:after_insert()
                return result
            try:
                with patch.object(self.buy,"reserve_initial_buy",side_effect=cash_capture):
                    return original_handoff(claim,**native)
            finally:inside[0]=False
        with ExitStack() as stack:
            stack.enter_context(patch.object(h,evaluator_name,side_effect=eval_capture))
            stack.enter_context(patch.object(h,"reserve_then_complete",side_effect=handoff_capture))
            yield

    def audit(self,runtime,*,receipt_digest=None):
        """Fixture-only audit; exact row/economic link, never order authority."""
        ident=self.ident;symbol=self.symbol;g=runtime._gateway;buy=runtime._cash_gate
        def one(c,t,where):
            return c.execute(sa.select(t).where(g._where(t,where))).mappings().one_or_none()
        def bad(reason):return (reason,None,False)
        with g.engine.connect() as c:
            row=one(c,self.table,key(ident))
            if row is None:return bad("NO_ENROLLMENT")
            body=json.loads(row["body"])
            if (dump(body)!=row["body"] or dg(body)!=row["digest"] or body["envelope"]!=self.envelope
                    or body["contract_sha"]!=self.contract_sha or row["contract_sha"]!=self.contract_sha
                    or body["identity"]!=identity_body(ident) or body["symbol"]!=symbol or body["fixture_only"] is not True):
                return bad("ENROLLMENT_CONFLICT")
            attempt=body["attempt_id"];client=body["client_key"];n=body["requested_qty"]
            out=one(c,runtime._buy.outcomes,{"attempt_id":attempt});ev=one(c,runtime._inbox.events,{"identity":body["bar_event_id"]})
            res=one(c,buy.reserved,{"attempt_id":attempt});a=one(c,g.actions,{"action_key":ident.action_key});t=one(c,g.attempts,{"attempt_id":attempt})
            physical=dict(market=ident.market,account=ident.account_id,symbol=symbol)
            p,d=encode(self.claim.item)
            if (row["attempt_id"]!=attempt or out is None or ev is None or res is None or a is None or t is None
                    or out["identity"]!=body["bar_event_id"] or out["digest"]!=d or body["bar_event_digest"]!=d
                    or out["action_key"]!=ident.action_key or out["client_key"]!=client or out["qty"]!=n
                    or out["native_evidence"]!=body["native_evidence"] or out["native_kr_buy_digest"]!=body["native_kr_digest"]
                    or (ident.market=="KR" and (not isinstance(out["native_kr_buy_proof"],dict) or kr_digest(out["native_kr_buy_proof"])!=body["native_kr_digest"]))
                    or ev["state"]!="DONE" or ev["digest"]!=d or ev["payload"]!=p or ev["symbol"]!=symbol
                    or res["action_key"]!=ident.action_key or res["client_key"]!=client or res["qty"]!=n
                    or any(res[k]!=v for k,v in physical.items()) or a["target_qty"]!=n
                    or t["action_key"]!=ident.action_key or t["client_order_key"]!=client or t["requested_qty"]!=n):
                return bad("ENROLLMENT_ORIGINAL_BUY_LINK_UNPROVEN")
            if receipt_digest is None:return ("BUY_ENROLLMENT_LINKED_AUDIT_ONLY",row["digest"],False)
            rr=one(c,g.receipts,{"digest":receipt_digest})
            if rr is None or rr["state"]!="APPLIED" or rr["attempt_id"]!=attempt:return bad("BUY_RECEIPT_NOT_APPLIED")
            raw=rr["body"];o=dict(raw["observation"])
            o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"]);o["execution_price"]=Decimal(o["execution_price"])
            if ident.market=="KR":o["cumulative_notional"]=Decimal(o["cumulative_notional"])
            obs=(ExactKRCumulativeBuyObservation if ident.market=="KR" else SettlementObservation)(**o)
            if (receipt_digest_fn(raw)!=receipt_digest or buy_receipt_body(ident,symbol,attempt,obs)!=raw
                    or obs.client_order_key!=client or obs.requested_qty!=n or obs.side!="BUY" or any(rr[k]!=v for k,v in physical.items())):
                return bad("BUY_RECEIPT_IDENTITY_UNPROVEN")
            if obs.cumulative_qty!=n:return ("BUY_PARTIAL_NOT_TERMINAL_AUDIT_ONLY",row["digest"],False)
            j=one(c,g.dispatch_journal,{"attempt_id":attempt});ack=one(c,g.ack_bindings,{"attempt_id":attempt})
            if (j is None or ack is None or j["action_key"]!=ident.action_key or j["writer_term"]!=res["writer_term"]
                    or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                    or ack["side"]!="BUY" or ack["client_key"]!=client or any(ack[k]!=v for k,v in physical.items())
                    or not receipt_ack_matches(ack,obs)):return bad("BUY_ORIGINAL_ACK_UNPROVEN")
            econ=canonical_settlement_key(obs);app=one(c,applications,{"settlement_key":econ});ee=one(c,evidence,{"evidence_id":_evidence_id(obs)})
            notional=(obs.cumulative_notional if ident.market=="KR" else obs.execution_price*n)
            if (app is None or ee is None or app["requested_qty"]!=n or app["applied_qty"]!=n or app["priced_qty"]!=n
                    or app["applied_notional"]!=notional or app["price_status"]!="CONFIRMED" or app["settlement_status"]!="SETTLED"
                    or app["last_evidence_id"]!=ee["evidence_id"] or ee["settlement_key"]!=econ
                    or ee["evidence_digest"]!=obs.evidence_digest or ee["confirmed_cumulative_qty"]!=n
                    or res["filled_qty"]!=n or res["filled_cost_micros"]!=int(notional*1_000_000)):
                return bad("BUY_ECONOMICS_UNPROVEN")
            if res["terminal"] is not True:return ("BUY_FULL_RECEIPT_CASH_NOT_TERMINAL_AUDIT_ONLY",row["digest"],False)
            cash_refresh=one(c,buy.cash_refreshes,{"attempt_id":attempt})
            custody=one(c,g.custody,physical)
            if (a["action_state"]!="SATISFIED" or a["active_attempt_id"] is not None or a["cumulative_filled_qty"]!=n
                    or a["remaining_target_qty"]!=0 or t["attempt_state"]!="FILLED" or t["authoritative"] is not True or t["cumulative_filled_qty"]!=n
                    or cash_refresh is None or custody is None or custody["uncertain"] is not False or custody["holding"]!=n
                    or c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.attempt_id==attempt,g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first()):
                return bad("BUY_TERMINAL_LINEAGE_OR_CUSTODY_UNPROVEN")
            if ident.market=="US":runtime.receipts._linked(side="BUY",identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,_connection=c,_expected_qty=n)
        if ident.market=="KR" and not runtime.receipts.buy._exact_closed_pb1_replay(ident,symbol,attempt,obs,raw,receipt_digest,rr["native_kr_book_proof"]):
            return bad("KR_ORIGINAL_TERMINAL_BUY_UNPROVEN")
        return ("BUY_TERMINAL_ENROLLMENT_AUDIT_ONLY",row["digest"],False)
