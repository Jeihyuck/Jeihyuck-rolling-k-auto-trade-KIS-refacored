"""Isolated KR PB1 final pretrade denial (#441).

The original path retires only a CREATED, never-armed semantic attempt.
A separate balance-denial path accepts only the durable marker emitted by the
consumed final pre-I/O permit, never an ambiguous POSSIBLE_SEND journal. The same account
writer lock used by the final pre-I/O fence makes absence of the dispatch
journal meaningful in this isolated engine. No timeout/past EXPIRED record can
be promoted into no-send evidence. No broker rejection or cancel is fabricated.
"""
from hashlib import sha256
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway,ReservationResult


def pretrade_no_send_conflict(conn, g, *, identity, attempt_id, client_key):
    """Run inside the account writer lock, both at retirement and rearm.

    Prior-cycle economic evidence for the same client key is contradictory
    regardless of its epoch, owner or fill quantity. A missing ledger cannot
    establish evidence of absence. Do not inspect or mutate foreign accounts.
    """
    from trader.settlement.schema import applications, evidence
    inspector = sa.inspect(conn)
    if not all(inspector.has_table(table.name, schema=table.schema) for table in (applications, evidence)):
        return "LOCAL_NO_SEND_ECONOMIC_SCHEMA_UNPROVEN"
    t, a = g.attempts, g.actions
    duplicate = sa.exists(sa.select(t.c.attempt_id).select_from(t.join(a,t.c.action_key==a.c.action_key)).where(
        t.c.attempt_id!=attempt_id,t.c.client_order_key==client_key,
        a.c.env==identity.env,a.c.market==identity.market,a.c.account_id==identity.account_id))
    external = [sa.exists(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id))
                for table in (g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs)]
    external += [sa.exists(sa.select(table.c.settlement_key).where(
        table.c.env==identity.env,table.c.market==identity.market,
        table.c.account_scope==identity.account_id,table.c.client_order_key==client_key))
        for table in (applications,evidence)]
    duplicate_key, has_external = conn.execute(sa.select(duplicate,sa.or_(*external))).one()
    if duplicate_key:
        return "LOCAL_NO_SEND_CLIENT_KEY_CONFLICT"
    if has_external:
        return "LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT"
    return None


class IsolatedLocalNoSend:
    def __init__(self,gateway):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway

    def deny_pretrade(self,*,scope,identity,symbol,attempt_id,client_key,writer_term,
                      reason="KR_PB1_SELL_PRETRADE_DENIED"):
        if (not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or scope.market!="KR" or identity.env!="practice" or identity.market!="KR"
                or identity.strategy_owner!="PB1" or identity.account_id!=sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
                or not identity.action.upper().startswith("SELL:")
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal() or symbol=="122630"
                or not all(isinstance(v,str) and v for v in (attempt_id,client_key))
                or type(writer_term) is not int or writer_term<0 or reason!="KR_PB1_SELL_PRETRADE_DENIED"):
            return "LOCAL_NO_SEND_SCOPE_UNPROVEN"
        g=self.g;hard_fixture=getattr(g,"_hard_target_fixture",None)
        if hard_fixture is not None and hard_fixture.recognizes(identity):return "KR_HARD_TARGET_LOCAL_RETRY_UNSUPPORTED"
        key=dict(market=scope.market,account=identity.account_id);physical={**key,"symbol":symbol}
        with g.engine.begin() as conn:
            writer=g._locked(conn,g.writer,key,"term")
            custody=g._locked(conn,g.custody,physical,"holding")
            if writer is None or custody is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:
                return "LOCAL_NO_SEND_WRITER_UNPROVEN"
            r=conn.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r is None or any(r[k]!=v for k,v in physical.items()) or r["action_key"]!=identity.action_key
                    or r["client_key"]!=client_key or r["writer_term"]!=writer_term or r["filled"]!=0
                    or r["native_economics_mode"] is not None):
                return "LOCAL_NO_SEND_RESERVATION_UNPROVEN"
            bound=conn.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
                        "owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id}))).scalar_one_or_none()
            if bound!=symbol:return "LOCAL_NO_SEND_LIFECYCLE_UNPROVEN"
            t=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            a=conn.execute(sa.select(g.actions).where(g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
            if (t is None or a is None or t["action_key"]!=identity.action_key or t["requested_qty"]!=r["requested"]
                    or t["client_order_key"]!=client_key or a["trade_date"]!=scope.trading_date):
                return "LOCAL_NO_SEND_CLAIM_UNPROVEN"
            # Once any send journal exists, even POSSIBLE_SEND before the
            # network call, recovery must remain ambiguous, never release.
            conflict=pretrade_no_send_conflict(conn,g,identity=identity,attempt_id=attempt_id,client_key=client_key)
            if conflict:return conflict
            proof=dict(**physical,epoch=scope.epoch,lifecycle=identity.lifecycle_id,action_key=identity.action_key,
                    client_key=client_key,trade_date=scope.trading_date,writer_term=writer_term,requested=r["requested"],
                    reason=reason,broker_submit=False,order_http_attempted=False)
            prior=conn.execute(sa.select(g.local_no_send).where(g.local_no_send.c.attempt_id==attempt_id)).mappings().one_or_none()
            if prior is not None:
                if (all(prior[k]==v for k,v in proof.items()) and r["terminal"]
                        and t["attempt_state"]=="ABANDONED_PRE_SUBMIT" and t["authoritative"] is True
                        and a["active_attempt_id"]!=attempt_id):
                    return "LOCAL_NO_SEND_ALREADY_RECORDED"
                return "LOCAL_NO_SEND_PROOF_CONFLICT"
            if (r["terminal"] or t["attempt_state"]!="CREATED" or t["authoritative"] is not False
                    or t["cumulative_filled_qty"] is not None or a["active_attempt_id"]!=attempt_id
                    or a["action_state"]!="IN_FLIGHT"):
                return "LOCAL_NO_SEND_NOT_CREATED"
            g.claims.abandon_created_before_submit(identity,attempt_id=attempt_id,_conn=conn)
            conn.execute(g.local_no_send.insert().values(attempt_id=attempt_id,**proof))
            conn.execute(g.reservations.update().where(g.reservations.c.attempt_id==attempt_id).values(terminal=True))
        # Custody quantity, revision, external orders, and other fences unchanged.
        return "LOCAL_NO_SEND_RECORDED_NO_DISPATCH"

    def retire_balance_denial(self,*,scope,identity,symbol,attempt_id,client_key,writer_term):
        """Retire a proven first zero-fill ordinary SELL, not a broker rejection.

        Preserve the dispatch journal and original quantities. Mark the exact
        custody revision stale; a separate original account GET must refresh it.
        No same-action retry authority is created by this method.
        """
        if (not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or not ((scope.market=="KR" and identity.strategy_owner=="PB1" and isinstance(symbol,str)
                         and len(symbol)==6 and symbol.isascii() and symbol.isdecimal() and symbol!="122630")
                        or (scope.market=="US" and identity.strategy_owner=="US_STANDARD" and isinstance(symbol,str)
                            and symbol and symbol!="TQQQ"))
                or identity.env!="practice" or identity.market!=scope.market
                or identity.account_id!=sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
                or not identity.action.startswith("SELL:")
                or not all(isinstance(v,str) and v for v in (attempt_id,client_key))
                or type(writer_term) is not int or writer_term<1):
            return "BALANCE_NO_SEND_SCOPE_UNPROVEN"
        g=self.g;hard_fixture=getattr(g,"_hard_target_fixture",None)
        if hard_fixture is not None and hard_fixture.recognizes(identity):return "KR_HARD_TARGET_LOCAL_RETRY_UNSUPPORTED"
        key=dict(market=scope.market,account=identity.account_id);physical={**key,"symbol":symbol}
        with g.engine.begin() as conn:
            writer=g._locked(conn,g.writer,key,"term")
            custody=g._locked(conn,g.custody,physical,"holding")
            if writer is None or custody is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:
                return "BALANCE_NO_SEND_WRITER_UNPROVEN"
            r=conn.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r is None or any(r[k]!=v for k,v in physical.items()) or r["action_key"]!=identity.action_key
                    or r["client_key"]!=client_key or r["writer_term"]!=writer_term or r["filled"]!=0
                    or r["native_economics_mode"] is not None):
                return "BALANCE_NO_SEND_RESERVATION_UNPROVEN"
            binding=conn.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
                g._where(g.binding,{**physical,"epoch":scope.epoch}))).all()
            if binding!=[(identity.strategy_owner,identity.lifecycle_id)]:
                return "BALANCE_NO_SEND_LIFECYCLE_UNPROVEN"
            a=conn.execute(sa.select(g.actions).where(g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
            t=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (t is None or a is None or t["action_key"]!=identity.action_key or t["requested_qty"]!=r["requested"]
                    or t["client_order_key"]!=client_key or t["attempt_no"]!=1
                    or any(a[k]!=v for k,v in dict(env=identity.env,market=identity.market,
                        account_id=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
                        trade_date=identity.trade_date,strategy_owner=identity.strategy_owner,
                        lifecycle_id=identity.lifecycle_id,action=identity.action,action_instance=identity.action_instance).items())):
                return "BALANCE_NO_SEND_CLAIM_UNPROVEN"
            j=conn.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (j is None or j["status"]!="PROVEN_NO_TRANSPORT_BALANCE" or j["action_key"]!=identity.action_key
                    or j["writer_term"]!=writer_term or not j["snapshot_id"].startswith("account-balance-")
                    or len(j["token_digest"])!=64 or any(c not in "abcdef0123456789" for c in j["token_digest"])):
                return "BALANCE_NO_SEND_JOURNAL_UNPROVEN"
            for table in (g.ack_bindings,g.receipts,g.cancel_proofs):
                if conn.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id).limit(1)).first():
                    return "BALANCE_NO_SEND_EXTERNAL_EVIDENCE_PRESENT"
            from trader.settlement.schema import applications,evidence
            for table in (applications,evidence):
                if conn.execute(sa.select(table.c.settlement_key).where(
                    table.c.env==identity.env,table.c.market==scope.market,
                    table.c.account_scope==identity.account_id,table.c.client_order_key==client_key).limit(1)).first():
                    return "BALANCE_NO_SEND_EXTERNAL_EVIDENCE_PRESENT"
            proof=dict(**physical,epoch=scope.epoch,lifecycle=identity.lifecycle_id,action_key=identity.action_key,
                client_key=client_key,trade_date=scope.trading_date,writer_term=writer_term,requested=r["requested"],
                reason="BALANCE_PRE_TRANSPORT_DENIED",broker_submit=False,order_http_attempted=False)
            prior=conn.execute(sa.select(g.local_no_send).where(g.local_no_send.c.attempt_id==attempt_id)).mappings().one_or_none()
            if prior is not None:
                if (all(prior[k]==v for k,v in proof.items()) and r["terminal"]
                        and t["attempt_state"]=="ABANDONED_PRE_SUBMIT" and t["authoritative"] is True
                        and t["cumulative_filled_qty"] is None and a["active_attempt_id"]!=attempt_id):
                    return "BALANCE_NO_SEND_ALREADY_RETIRED"
                return "BALANCE_NO_SEND_PROOF_CONFLICT"
            if (custody["uncertain"] or custody["snapshot_id"]!=j["snapshot_id"]
                    or not isinstance(custody["account_source_proof"],dict)
                    or custody["account_source_proof"].get("revision")!=custody["revision"]):
                return "BALANCE_NO_SEND_CUSTODY_UNPROVEN"
            if (r["terminal"] or t["attempt_state"]!="UNRESOLVED" or t["authoritative"] is not False
                    or t["cumulative_filled_qty"] is not None or a["active_attempt_id"]!=attempt_id
                    or a["action_state"]!="UNCERTAIN" or a["filled_qty_before_attempt"]!=0
                    or a["target_qty"]!=r["requested"] or a["cumulative_filled_qty"] is not None
                    or a["remaining_target_qty"] is not None
                    or conn.execute(sa.select(g.attempts.c.attempt_id).where(
                        g.attempts.c.action_key==identity.action_key,g.attempts.c.attempt_id!=attempt_id).limit(1)).first()):
                return "BALANCE_NO_SEND_STATE_UNPROVEN"
            # No call to release_before_submit (requires IN_FLIGHT). This
            # isolated exact UNCERTAIN transition must be atomic with proof.
            conn.execute(g.local_no_send.insert().values(attempt_id=attempt_id,**proof))
            conn.execute(g.attempts.update().where(g.attempts.c.attempt_id==attempt_id).values(
                attempt_state="ABANDONED_PRE_SUBMIT",authoritative=True,updated_at=sa.func.now()))
            conn.execute(g.actions.update().where(g.actions.c.action_key==identity.action_key).values(
                action_state="OPEN",active_attempt_id=None,cumulative_filled_qty=0,
                remaining_target_qty=r["requested"],updated_at=sa.func.now()))
            conn.execute(g.reservations.update().where(g.reservations.c.attempt_id==attempt_id).values(terminal=True))
            conn.execute(g.custody.update().where(g._where(g.custody,physical)).values(
                uncertain=True,uncertain_reason="BALANCE_NO_SEND_REQUIRES_ORIGINAL_REFRESH",revision=custody["revision"]+1))
        return "BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH"

    def reserve_after_denial(self,*,prior_attempt_id,verified_fresh_decision,**kwargs):
        """A new decision, not automatically resubmitting the denied order."""
        if verified_fresh_decision is not True:
            return ReservationResult("FRESH_DECISION_REQUIRED",kwargs.get("attempt_id",""))
        if not isinstance(prior_attempt_id,str) or not prior_attempt_id:
            return ReservationResult("LOCAL_NO_SEND_RETRY_UNPROVEN",kwargs.get("attempt_id",""))
        return self.g.reserve_sell(**kwargs,_prior_no_send=prior_attempt_id,_no_send_fresh_decision=True)
