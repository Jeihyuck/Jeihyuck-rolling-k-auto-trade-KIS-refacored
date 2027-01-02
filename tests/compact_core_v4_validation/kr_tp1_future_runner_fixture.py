"""Isolated next-session native Runner after exact typed KEEP25 prefix.
Only the predeclared scratch fixture scope. This is not runtime adoption,
an authenticated daily or balance provider, an order grant or retry route.
"""
from datetime import date,datetime,timedelta
from dataclasses import replace
from hashlib import sha256
from types import MappingProxyType
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,Lane
from trader.compact_core_v4.kr_tp_stage_ledger import STAGES,RUNNER_STAGES
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from kr_tp1_typed_downstream_fixture import KRDownstreamFixture,SPECS,StageSpec
from kr_tp1_selective_fake_execution_fixture import need
from kr_tp1_future_runner_source_fixture import verify_source

FUTURE_SPECS={s:StageSpec(s,"keep-"+s.lower(),"key-keep-"+s.lower(),str(n).zfill(10),"native-keep-"+s.lower())
    for s,n in (("PROFIT_DEFENSE_PARTIAL",780),("RUNNER_FINAL",781))}

class KRFutureRunnerFixture(KRDownstreamFixture):
    def __init__(self,old,*,runtime,scope,source,native_balance):
        self.old_scope=old.scope
        need(type(scope) is Scope and scope==Scope("KR",old.scope.account,date(2026,12,29),old.scope.epoch)
            and old.scope.trading_date==date(2026,12,24) and old.e.buy_identity.trade_date==old.scope.trading_date
            and runtime._scope==scope and runtime._inbox.engine is old.g.engine and runtime._sell.gateway is old.g
            and runtime._cash_gate is old.rt._cash_gate and not old._installed
            and set(old.closed)=={"TP2","TP3"} and old.scope!=scope)
        super().__init__(old.e,old.first,old.first_cap)
        # Projection and original historical reader use the same original
        # Table objects (strict identity). New native runtime is independently
        # constructed, on same physical schema, but cannot restamp old rows.
        self.read_rt=old.read_rt
        self.rt=runtime;self.scope=scope;self.source=source;self.native_balance=native_balance
        self.closed=dict(old.closed);self.acks=dict(old.acks);self.books=dict(old.books)
        for a,b in ((self.read_rt._sell.outcomes,runtime._sell.outcomes),(self.read_rt._buy.outcomes,runtime._buy.outcomes),
                (self.read_rt._inbox.events,runtime._inbox.events)):
            need(a.name==b.name and a.schema==b.schema and tuple(a.c.keys())==tuple(b.c.keys())
                and tuple(str(c.type) for c in a.c)==tuple(str(c.type) for c in b.c))
        need(self.source_valid())

    def stage_specs(self):return SPECS|FUTURE_SPECS
    def stage_scope(self,spec):return self.scope if spec.stage in FUTURE_SPECS else self.old_scope
    def stage_order(self):return ("TP2","TP3","PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL")

    def source_valid(self):
        return verify_source(self.source,scope=self.scope,symbol=self.symbol,cycle=self.e.identity.lifecycle_id,
            entry_date=self.e.buy_identity.trade_date)

    def runner_eligibility(self,states,holding):
        # Same exact original native stage eligibility, with no source/order
        # authority in the returned typed read-only diagnostic.
        if holding<=0 or not all(s in states for s in STAGES) or "RUNNER_FINAL" in states:return ()
        return tuple(s for s in RUNNER_STAGES if s not in states)

    def allowed_stage(self,ledger,stage):
        if stage not in FUTURE_SPECS:return super().allowed_stage(ledger,stage)
        # This exact fixture exercises partial then final only. Retain the
        # native read-only set, but decline the untested direct-final branch.
        expected="PROFIT_DEFENSE_PARTIAL" if "PROFIT_DEFENSE_PARTIAL" not in ledger.states else "RUNNER_FINAL"
        return stage==expected and stage in ledger.eligible_runner

    def position_for(self,spec,holding):
        pos=super().position_for(spec,holding)
        return pos|{"entry_date":self.e.buy_identity.trade_date.isoformat()} if spec.stage in FUTURE_SPECS else pos

    def daily_for(self,spec):
        if spec.stage not in FUTURE_SPECS:return None
        need(self.source_valid())
        return self.source.proof

    def stage_binding_extension(self,spec):
        if spec.stage not in FUTURE_SPECS:return {}
        need(self.source_valid())
        return dict(original_entry_date=self.e.buy_identity.trade_date.isoformat(),
            completed_source_sha=self.source.sha256,native_daily_digest=self.source.proof.digest,
            post_entry_completed_day=self.source.calendar.post_entry_date.isoformat())

    def policy_replay(self,link,ledger):
        if link["spec"].stage in FUTURE_SPECS:
            need(self.source_valid() and self.source.observed<=link["item"].event.observed_at
                and self.source.calendar.post_entry_date>self.e.buy_identity.trade_date
                and self.source.calendar.post_entry_date<link["identity"].trade_date)
        return super().policy_replay(link,ledger)

    def raw_balance_current(self,h):
        try:
            raw=self.native_balance;p=h["account_source_proof"]
            need(type(raw) is OriginalBalance and raw.market=="KR" and raw.account_scope==sha256(self.scope.account.encode()).hexdigest()==self.account["account"]
                and raw.epoch==self.scope.epoch and raw.trade_date==self.scope.trading_date
                and raw.source=="kis_authenticated_balance" and raw.complete is raw.authoritative is raw.all_exchanges is True
                and raw.rows==(CustodyRow(self.symbol,h["holding"],h["orderable"]),)
                and raw.rows_sha256==balance_rows_digest(raw.rows)
                and str(h["snapshot_id"]).startswith("account-balance-") and isinstance(p,dict)
                and p["observed"]==raw.observed_at.isoformat() and p["rows_sha256"]==raw.rows_sha256
                and p["source_digest"]==account_source_digest(self.scope,1,p["source_token"],p["observed"],raw.rows_sha256)
                and raw.observed_at<=self.fx.now<raw.observed_at+timedelta(seconds=30))
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def current_custody_extra(self,c,h,ledger):
        return h["holding"]==ledger.holding and self.raw_balance_current(h) and self.source_valid()

    def current(self,item,deadline,custody=None):
        try:
            now=self.rt._protection.clock()
            need(self.source_valid() and self.source.observed<=item.event.observed_at
                and item.event.scope==self.scope
                and self.rt._protection.window.allows(self.scope,Lane.PB1_PROTECTION,now)
                and item.event.observed_at<=now<=deadline
                and self.rt._native_quote_fence.current(item.event)
                and self.fx.ws_gate.is_event_current(self.fx.ws_owner,item.event))
            q=self.fx.ws_gate.read(self.scope,self.symbol,now=now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
            return q==item.quote and (custody is None or self.raw_balance_current(custody))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
