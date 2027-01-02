"""Validation-only KR positive prior soft-stop target gate.

One dedicated isolated fixture DB: one original prospective typed BUY,
exactly one prior native legacy soft-stop, complete original fake source,
and zero experimental SELL. This deliberately closed-world barrier is not
a product gate for unrelated holdings, and historical audit must not repeat
the current closure requirement after future economic actions.
"""
from copy import deepcopy
from datetime import date,datetime
from decimal import Decimal
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.kr_selective_tp1_review import KRPreTP1StopHistory
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest
from trader.compact_core_v4.kr_buy_native_amount import verify_linked_native_buy_book
from trader.compact_core_v4.kr_sell_native_amount import verify_native_kr_book_proof
from trader.settlement.core import ExactKRCumulativeBuyObservation,ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from kr_tp1_prior_stop_fixture_proof import PriorStopAudit,STOP_ACTION,dg as market_digest,dump as market_dump
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from tp1_common_target_fixture_registry import FixtureRegistry,digest,dump,is_sha


REASON="SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED"
DELTA_FIELDS={"action_key","attempt_id","client_key","receipt_digest","requested_qty","filled_qty",
    "cumulative_notional","native_proof_digest","ack_digest","source_witness_digest",
    "observed_at","native_lifecycle","portfolio_epoch"}


def need(ok):
    if not ok:raise ValueError("fixture common original positive stop lineage unproven")


def value(v):
    return type(v) is str and bool(v) and v==v.strip()


class KRPriorPartialStopTargetRegistry(TypedNativeTargetRegistry):
    """Separate narrow validation-only positive stop family; no action/reserve."""
    def __init__(self,*args,verify_current_prior,verify_historical_prior,**kwargs):
        super().__init__(*args,**kwargs)
        need(self.buy_identity.market=="KR" and callable(verify_current_prior) and callable(verify_historical_prior))
        self.verify_current_prior=verify_current_prior;self.verify_historical_prior=verify_historical_prior

    def _bound_prior(self,*,text,buy,item,holding,orderable,target,reason,classification,pair):
        p=json.loads(text)
        need(type(p) is dict and dump(p)==text and all(k in p for k in ("market_target","prior_stop_delta",
            "prior_stop_delta_sha","prior_stop_source")) and type(pair) is tuple and len(pair)==2)
        m,d,s=p["market_target"],p["prior_stop_delta"],p["prior_stop_source"]
        history,audit=pair
        need(type(m) is dict and type(d) is dict and set(d)==DELTA_FIELDS and type(s) is dict
             and type(history) is KRPreTP1StopHistory and type(audit) is PriorStopAudit
             and audit.status=="FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN" and audit.order_authorized is False
             and audit.delta_json==market_dump(d) and audit.delta_sha==market_digest(d)==p["prior_stop_delta_sha"]
             and audit.original_source_json==market_dump(s) and market_digest(s)==d["source_witness_digest"])
        ident=buy.context.identity;scope=item.event.scope;when=datetime.fromisoformat(m["decision_at"])
        _,event_dg=encode(item)
        state,history_dg=history.classify(scope=scope,symbol=self.buy_symbol,cycle=ident.lifecycle_id,
            buy_date=ident.trade_date,buy_event_at=buy.context.decision_at,decision_at=when)
        need(ident==self.buy_identity and scope==buy.context.item.event.scope
            and item.event.symbol==self.buy_symbol and item.event.observed_at<=when
            and m["environment"]=="practice" and m["market"]=="KR" and m["account_sha256"]==ident.account_id
            and m["trading_epoch_id"]==ident.trading_epoch_id and m["trading_date"]==ident.trade_date.isoformat()
            and m["symbol"]==self.buy_symbol and m["cycle"]==ident.lifecycle_id and m["strategy_owner"]=="PB1" and m["stage"]=="TP1"
            and m["candidate_contract_sha"]==buy.candidate_sha and m["original_buy_event_digest"]==buy.context.bar_event_digest
            and m["original_buy_event_at"]==buy.context.decision_at.isoformat()
            and m["event_id"]==event_identity(item) and m["event_digest"]==event_dg
            and m["classification"]==classification=="FULL" and m["reason"]==reason==REASON
            and m["stop_state"]==state=="YES" and history.complete is True and history.observed_at==when
            and len(history.fills)==1 and history.fills[0]==audit.fill and m["stop_history_digest"]==history_dg
            and m["holding_qty"]==holding and m["orderable_qty"]==orderable and m["target_qty"]==target
            and target==holding==orderable and type(target) is int and target>0
            and d["requested_qty"]==d["filled_qty"]==audit.fill.filled_qty==audit.fill.requested_qty
            and type(d["filled_qty"]) is int and 0<d["filled_qty"]<buy.verified_applied_qty
            and audit.fill.holding_before==buy.verified_applied_qty and buy.verified_applied_qty-d["filled_qty"]==holding
            and audit.fill.native_fill_digest==d["receipt_digest"] and audit.fill.settled_observed_at.isoformat()==d["observed_at"]
            and s["receipt_digest"]==d["receipt_digest"] and s["observed_at"]==d["observed_at"]
            and s["fixture_only"] is True and s["actual_source_authenticated"] is False
            and s["fixture_clock_provenance"]=="AFTER_ORIGINAL_DRAIN_VIRTUAL_CLOCK"
            and d["attempt_id"]!=buy.context.attempt_id and d["client_key"]!=buy.context.client_key
            and all(is_sha(d[k]) for k in ("action_key","receipt_digest","native_proof_digest","ack_digest","source_witness_digest"))
            and all(value(d[k]) for k in ("attempt_id","client_key","native_lifecycle","portfolio_epoch"))
            and d["portfolio_epoch"]==buy.context.native_kr_buy_proof["portfolio_epoch_id"]
            and Decimal(d["cumulative_notional"]).is_finite() and Decimal(d["cumulative_notional"])>0)
        return d

    def _complete_fixture_closure(self,c,buy,d):
        """Bounded closed-world fixture audit, intentionally only two actions.

        No physical filtering may hide an orphan attempt/journal/cancel/economic
        row. This rejects unrelated economic histories too, thus cannot serve
        as a production current-symbol gate.
        """
        g=self.g;rt=self.runtime;ident=buy.context.identity
        stop=SemanticActionIdentity("practice",ident.account_id,"KR",ident.trading_epoch_id,"PB1",
            ident.lifecycle_id,STOP_ACTION,ident.trade_date)
        need(stop.action_key==d["action_key"])
        buy_attempt,stop_attempt=buy.context.attempt_id,d["attempt_id"]
        ids={buy_attempt,stop_attempt};keys={ident.action_key,stop.action_key}
        phys=dict(market="KR",account=ident.account_id,symbol=self.buy_symbol)
        def rows(table,limit):return [dict(x) for x in c.execute(sa.select(table).limit(limit)).mappings().all()]
        def unique(table,col,expected):
            rr=rows(table,len(expected)+1);need(len(rr)==len(expected) and {x[col] for x in rr}==expected)
            return {x[col]:x for x in rr}
        actions=unique(g.actions,"action_key",keys)
        attempts=unique(g.attempts,"attempt_id",ids)
        a=actions[stop.action_key];t=attempts[stop_attempt];n=d["filled_qty"];client=d["client_key"]
        need(a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==ident.account_id
            and a["trading_epoch_id"]==ident.trading_epoch_id and a["strategy_owner"]=="PB1" and a["lifecycle_id"]==ident.lifecycle_id
            and a["action"]==STOP_ACTION and a["action_instance"] is None and a["trade_date"]==ident.trade_date
            and a["target_qty"]==a["cumulative_filled_qty"]==n and a["remaining_target_qty"]==0
            and a["active_attempt_id"] is None and a["action_state"]=="SATISFIED"
            and t["attempt_no"]==1 and t["action_key"]==stop.action_key and t["client_order_key"]==client
            and t["requested_qty"]==t["cumulative_filled_qty"]==n and t["attempt_state"]=="FILLED" and t["authoritative"] is True)
        r=unique(g.reservations,"attempt_id",{stop_attempt})[stop_attempt]
        b=unique(rt._cash_gate.reserved,"attempt_id",{buy_attempt})[buy_attempt]
        need(all(r[k]==b[k]==v for k,v in phys.items()) and r["action_key"]==stop.action_key
             and r["client_key"]==client and r["requested"]==r["filled"]==n and r["terminal"] is True
             and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
             and b["action_key"]==ident.action_key and b["client_key"]==buy.context.client_key and b["terminal"] is True)
        ack=unique(g.ack_bindings,"attempt_id",ids);journal=unique(g.dispatch_journal,"attempt_id",ids)
        bout=unique(rt._buy.outcomes,"attempt_id",{buy_attempt})[buy_attempt]
        sout=unique(rt._sell.outcomes,"attempt_id",{stop_attempt})[stop_attempt]
        for out,iid,attempt,ck in ((bout,ident,buy_attempt,buy.context.client_key),(sout,stop,stop_attempt,client)):
            ev=c.execute(sa.select(rt._inbox.events).where(rt._inbox.events.c.identity==out["identity"])).mappings().one_or_none()
            need(ev is not None and ev["state"]=="DONE" and ev["symbol"]==self.buy_symbol
                 and out["attempt_id"]==attempt and out["action_key"]==iid.action_key and out["client_key"]==ck
                 and ev["digest"]==out["digest"])
            event=decode(ev["payload"],ev["digest"])
            need(event_identity(event)==out["identity"] and encode(event)[1]==out["digest"]
                 and event.event.symbol==self.buy_symbol and event.event.scope==buy.context.item.event.scope)
        need(sout["native_kr_proof_digest"]==d["native_proof_digest"])
        for i,iid,side,ck in ((buy_attempt,ident,"BUY",buy.context.client_key),(stop_attempt,stop,"SELL",client)):
            k,j=ack[i],journal[i];intent=j["kr_native_intent"]
            need(all(k[q]==v for q,v in phys.items()) and k["side"]==side and k["client_key"]==ck
                 and k["trade_date"]==ident.trade_date and k["exchange"]=="KRX" and is_sha(k["native_receipt_digest"])
                 and j["action_key"]==iid.action_key and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                 and type(intent) is dict and intent["account_scope"]==ident.account_id and intent["market"]=="KR"
                 and intent["symbol"]==self.buy_symbol and intent["position_cycle_id"]==ident.lifecycle_id
                 and intent["action_key"]==iid.action_key and intent["attempt_id"]==i and intent["client_key"]==ck and intent["side"]==side)
        need(ack[stop_attempt]["native_receipt_digest"]==d["ack_digest"])
        need(not rows(g.cancel_proofs,1) and not rows(g.local_no_send,1))
        # Every cumulative partial/terminal evidence row must be tied to an
        # APPLIED receipt, not merely one selected last terminal economic row.
        receipt_rows=rows(g.receipts,9);need(2<=len(receipt_rows)<9)
        expected={buy_attempt:(ident,buy.context.client_key,buy.verified_applied_qty,buy.receipt_digest,buy.verified_applied_notional),
                  stop_attempt:(stop,client,n,d["receipt_digest"],Decimal(d["cumulative_notional"]))}
        econ_rows={};ev_rows={};seen={i:{} for i in ids};term=set()
        for rr in receipt_rows:
            attempt=rr["attempt_id"];need(attempt in expected and rr["state"]=="APPLIED" and all(rr[k]==v for k,v in phys.items()))
            iid,ck,qty,terminal_digest,notional=expected[attempt]
            body=rr["body"];raw=dict(body["identity"]);raw["trade_date"]=date.fromisoformat(raw["trade_date"])
            need(SemanticActionIdentity(**raw)==iid and body["attempt_id"]==attempt and body["symbol"]==self.buy_symbol
                 and receipt_digest(body)==rr["digest"])
            raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
            raw["execution_price"]=Decimal(raw["execution_price"]);raw["cumulative_notional"]=Decimal(raw["cumulative_notional"])
            obs=(ExactKRCumulativeBuyObservation if attempt==buy_attempt else ExactKRCumulativeSellObservation)(**raw)
            need(obs.env=="practice" and obs.market=="KR" and obs.account_scope==ident.account_id
                and obs.trading_epoch_id==ident.trading_epoch_id and obs.strategy_owner=="PB1" and obs.position_cycle_id==ident.lifecycle_id
                and obs.client_order_key==ck and obs.broker_trade_date==ident.trade_date and obs.exchange=="KRX"
                and obs.side==("BUY" if attempt==buy_attempt else "SELL") and obs.currency=="KRW"
                and obs.broker_order_no==ack[attempt]["broker_order_no"] and obs.requested_qty==qty
                and 0<obs.cumulative_qty<=qty and obs.cumulative_qty not in seen[attempt]
                and obs.cumulative_notional.is_finite() and 0<obs.cumulative_notional<=notional)
            if attempt==buy_attempt:
                need(verify_linked_native_buy_book(rr["native_kr_book_proof"],identity=iid,symbol=self.buy_symbol,
                    obs=obs,ack=ack[attempt],intent=journal[attempt]["kr_native_intent"]))
            else:
                # Standard PB1 receipt proof retains the stable exact native
                # row digest but not the raw partial book row; terminal raw
                # source is separately reverified by the market callback.
                need(verify_native_kr_book_proof(rr["native_kr_book_proof"],body=body))
            seen[attempt][obs.cumulative_qty]=obs.cumulative_notional
            eid=_evidence_id(obs);canon=canonical_settlement_key(obs)
            need(eid not in ev_rows);ev_rows[eid]=(obs,canon)
            if rr["digest"]==terminal_digest:
                need(obs.cumulative_qty==qty and obs.cumulative_notional==notional and canon not in econ_rows)
                econ_rows[canon]=(obs,eid,qty,notional);term.add(attempt)
            else:need(obs.cumulative_qty<qty)
        need(term==ids and len(econ_rows)==2 and all(seen[i] for i in ids))
        for amounts in seen.values():
            ordered=[v for q,v in sorted(amounts.items())]
            need(all(a<b for a,b in zip(ordered,ordered[1:])))
        aa=unique(applications,"settlement_key",set(econ_rows));ee=unique(evidence,"evidence_id",set(ev_rows))
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        for canon,(obs,eid,qty,notional) in econ_rows.items():
            row=aa[canon];need(all(row[k]==getattr(obs,k) for k in fields)
                and row["applied_qty"]==row["priced_qty"]==row["requested_qty"]==qty and row["applied_notional"]==notional
                and row["last_evidence_id"]==eid and row["price_status"]=="CONFIRMED" and row["settlement_status"]=="SETTLED")
        for eid,(obs,canon) in ev_rows.items():
            row=ee[eid];need(all(row[k]==getattr(obs,k) for k in fields) and row["settlement_key"]==canon
                and row["evidence_digest"]==obs.evidence_digest and row["confirmed_cumulative_qty"]==obs.cumulative_qty
                and row["broker_order_no"]==obs.broker_order_no and row["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL"
                and row["execution_price"]==obs.execution_price and row["execution_qty"]==obs.execution_qty)

    def _row(self,c,table,key):
        current=self._current_fixture.get()
        if table is not self.enrollments or current is None or FixtureRegistry._row(self,c,self.targets,key) is not None:
            return super()._row(c,table,key)
        claim,holdings,decision=current
        if decision.reason!=REASON:return super()._row(c,table,key)
        try:
            projection,buy=self._native_projection(c,key);need(projection is not None)
            matched=[h for h in holdings.proven if h.symbol==self.buy_symbol]
            need(len(matched)==1)
            h=matched[0]
            pair=self.verify_current_prior(c,enrollment=deepcopy(buy),claim=claim,holdings=holdings,decision=decision)
            delta=self._bound_prior(text=decision.classifier_evidence,buy=buy,item=claim.item,
                holding=h.quantity,orderable=h.orderable,target=decision.target_qty,reason=decision.reason,
                classification=decision.classification,pair=pair)
            self._complete_fixture_closure(c,buy,delta)
            need(self.verify_current_target(decision,claim=claim,holdings=holdings,enrollment=deepcopy(buy)) is True)
            return projection
        except (ValueError,TypeError,KeyError,AttributeError,IndexError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
            return None

    def _verified_target(self,c,row,key,enrollment):
        prior=super()._verified_target(c,row,key,enrollment)
        if prior is None:return None
        try:
            body=json.loads(prior.body)
            if body["reason"]!=REASON:return prior
            projection,buy=self._native_projection(c,key);need(projection==enrollment and buy is not None)
            e=self.inbox.events
            raw=c.execute(sa.select(e).where(e.c.identity==body["event_id"])).mappings().one_or_none()
            need(raw is not None and raw["digest"]==body["event_digest"])
            item=decode(raw["payload"],raw["digest"])
            pair=self.verify_historical_prior(c,enrollment=deepcopy(buy),original_item=item,body=deepcopy(body))
            self._bound_prior(text=body["classifier_evidence"],buy=buy,item=item,
                holding=body["holding"],orderable=body["orderable"],target=body["target_qty"],reason=body["reason"],
                classification=body["classification"],pair=pair)
            # Historical first target is not reinterpreted using later current
            # holding/no-history. Market verifier revalidates original proof.
            return prior
        except (ValueError,TypeError,KeyError,AttributeError,IndexError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
            return None
