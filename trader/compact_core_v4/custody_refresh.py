"""S09: isolated post-fill custody refresh without clearing unresolved proofs.

A native account adapter must obtain the revision before fetching exact fresh
broker holdings/orderable quantity. This fixture-level token is not independent
proof of broker chronology or authority; no real broker access occurs here.
"""
from hashlib import sha256
from datetime import timedelta

import sqlalchemy as sa
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway


class IsolatedCustodyRefresh:
    def __init__(self,gateway: IsolatedReservationGateway,*,cash_gate=None):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway
        if cash_gate is not None and getattr(cash_gate,"g",None) is not gateway:raise ValueError("same isolated cash gate required")
        self._cash_gate=cash_gate

    def refresh(self,*,scope: Scope,symbol: str,writer_term: int,expected_revision: int,
                previous_snapshot_id: str,new_snapshot_id: str,broker_holding: int,
                broker_orderable: int,verified_fresh_custody: bool,_tqqq_witness=None,_tqqq_stage_tables=None,_balance_fence=None,_close_zero=None,_owned_zero=None) -> str:
        if (not isinstance(scope,Scope) or not isinstance(symbol,str) or not symbol
                or not isinstance(previous_snapshot_id,str) or not previous_snapshot_id
                or not isinstance(new_snapshot_id,str) or not new_snapshot_id or new_snapshot_id==previous_snapshot_id
                or type(writer_term) is not int or writer_term<0 or type(expected_revision) is not int or expected_revision<0
                or type(broker_holding) is not int or type(broker_orderable) is not int
                or not 0<=broker_orderable<=broker_holding or verified_fresh_custody is not True):
            return "UNPROVEN_REFRESH_EVIDENCE"
        if _close_zero is not None:
            from .owned_close_zero_custody import _CloseZeroProof,_CloseZeroLost
            if (type(_close_zero) is not _CloseZeroProof or not isinstance(_balance_fence,tuple)
                    or len(_balance_fence)!=6 or broker_holding!=0 or broker_orderable!=0
                    or _tqqq_witness is not None):
                return "CLOSE_ZERO_PROOF_UNPROVEN"
        if _owned_zero is not None:
            from .us_owned_zero_custody import _OwnedZeroProof,_ZeroLost,_digest
            if (scope.market!="US" or type(_owned_zero) is not _OwnedZeroProof or _close_zero is not None
                    or not isinstance(_balance_fence,tuple) or len(_balance_fence)!=6 or broker_holding!=0
                    or broker_orderable!=0 or _tqqq_witness is not None):
                return "US_OWNED_ZERO_PROOF_UNPROVEN"
        if _tqqq_witness is not None:
            from .tqqq_custody_activation import valid_balance
            if symbol!="TQQQ" or self._cash_gate is None or not valid_balance(_tqqq_witness,scope,previous_snapshot_id,new_snapshot_id,expected_revision,broker_holding,broker_orderable):
                return "TQQQ_ORIGINAL_BALANCE_UNPROVEN"
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        physical={**key,"symbol":symbol}
        with self.g.engine.begin() as conn:
            writer=self.g._locked(conn,self.g.writer,key,"term")
            row=self.g._locked(conn,self.g.custody,physical,"holding")
            if writer is None or writer["term"]!=writer_term or writer["epoch"]!=scope.epoch or row is None:
                return "WRITER_OR_CUSTODY_UNPROVEN"
            if row["revision"]!=expected_revision or row["snapshot_id"]!=previous_snapshot_id:
                return "STALE_REFRESH_REVISION"
            if _balance_fence is not None:
                # Only the independent PB1 account-read handoff uses this
                # boundary. A queued/active order keeps its old proof and is
                # never disturbed by an unrelated periodic refresh.
                clock,observed,owner,lifecycle,source_token,rows_sha256=_balance_fence
                if self._cash_gate is None:
                    return "BALANCE_OWNER_UNPROVEN"
                # The existing same-account writer/custody locks fence all
                # economic writers. Query the exact owner and three debt
                # predicates together instead of four SQL round trips per
                # symbol. Keep ownership, active attempt, expiry, then pending
                # receipt precedence; do not share a proof across symbols.
                binding=self.g.binding
                sell,buy,receipt=self.g.reservations,self._cash_gate.reserved,self.g.receipts
                # Same-account writer lock serializes the source generation
                # with custody. A new full read arriving between GET return
                # and per-symbol handoff must not install the earlier proof.
                poll=self.g.balance_poll_state
                source_digest=None
                if scope.market in ("KR","US"):
                    from .balance_custody_evidence import account_source_digest
                    try:source_digest=account_source_digest(scope,writer_term,source_token,observed.isoformat(),rows_sha256)
                    except (ValueError,TypeError,AttributeError,OverflowError):return "BALANCE_SOURCE_SUPERSEDED"
                source_current=(sa.exists(sa.select(poll.c.verified_token).where(self.g._where(poll,key),
                    poll.c.verified_token==source_token,poll.c.verified_source_digest==source_digest,
                    poll.c.failures==0,poll.c.active_token.is_(None)))
                    if source_digest is not None else sa.literal(False))
                guard=conn.execute(sa.select(
                    sa.func.count(),
                    sa.func.count(sa.case((sa.and_(binding.c.owner==owner,binding.c.lifecycle==lifecycle),1))),
                    sa.exists(sa.select(sell.c.attempt_id).where(self.g._where(sell,physical),sell.c.terminal.is_(False))),
                    sa.exists(sa.select(buy.c.attempt_id).where(self.g._where(buy,physical),buy.c.terminal.is_(False))),
                    sa.exists(sa.select(receipt.c.digest).where(self.g._where(receipt,physical),receipt.c.state.in_(("PENDING","CONFLICT")))),
                    source_current
                ).select_from(binding).where(self.g._where(binding,{**physical,"epoch":scope.epoch}))).one()
                owner_count,exact_owner_count,active_sell,active_buy,pending,source_current=guard
                if not source_current:
                    return "BALANCE_SOURCE_SUPERSEDED"
                if owner_count!=1 or exact_owner_count!=1:
                    return "BALANCE_OWNER_UNPROVEN"
                if active_sell or active_buy:
                    return "BALANCE_ACTIVE_ATTEMPT"
                current=clock()
                if not observed<=current<observed+timedelta(seconds=30):
                    return "BALANCE_REFRESH_EVIDENCE_EXPIRED"
            else:
                pending=conn.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).scalar_one_or_none() is not None
            if pending:
                return "FILL_EVIDENCE_PENDING"
            if row["uncertain"] and row["uncertain_reason"]=="BALANCE_NO_SEND_REQUIRES_ORIGINAL_REFRESH":
                # The retired balance-denied attempt requires a distinct
                # original-account read, not a generic caller freshness flag.
                if _balance_fence is None:return "BALANCE_ORIGINAL_REFRESH_REQUIRED"
            elif row["uncertain"] and row["uncertain_reason"] not in {"FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"}:
                return "UNRESOLVED_CUSTODY_FENCE"
            if _balance_fence is not None and not observed<=clock()<observed+timedelta(seconds=30):
                return "BALANCE_REFRESH_EVIDENCE_EXPIRED"
            if _close_zero is not None and not _close_zero.locked(conn,g=self.g,cash=self._cash_gate,
                    scope=scope,writer_term=writer_term,row=row,orderable=broker_orderable,balance_fence=_balance_fence):
                return "CLOSE_ZERO_PROOF_UNPROVEN"
            marker=None
            if _owned_zero is not None:
                marker=_owned_zero.locked(conn,g=self.g,cash=self._cash_gate,scope=scope,writer_term=writer_term,
                    row=row,orderable=broker_orderable,balance_fence=_balance_fence)
                if marker is None:return "US_OWNED_ZERO_PROOF_UNPROVEN"
            if broker_holding!=row["holding"]:
                conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="CUSTODY_MISMATCH"))
                return "BROKER_LEDGER_HOLDING_MISMATCH"
            if _tqqq_witness is not None:
                from .tqqq_custody_activation import activate_tqqq_custody
                if not activate_tqqq_custody(conn,self._cash_gate,_tqqq_witness,stage_tables=_tqqq_stage_tables):return "TQQQ_ATTRIBUTED_FILL_CUSTODY_UNPROVEN"
            # Exact known holdings must match; no position changes or claim
            # release are inferred from a snapshot. Reservation subtraction is
            # still enforced on every subsequent reserve.
            account_proof=None
            if _balance_fence is not None:
                account_proof=dict(snapshot=new_snapshot_id,market=scope.market,account=physical["account"],symbol=symbol,
                    owner=owner,lifecycle=lifecycle,epoch=scope.epoch,date=scope.trading_date.isoformat(),
                    term=writer_term,revision=row["revision"]+1,holding=broker_holding,orderable=broker_orderable,
                    observed=observed.isoformat())
                if scope.market in ("KR","US"):account_proof.update(source_token=source_token,source_digest=source_digest,rows_sha256=rows_sha256)
            if marker is not None:
                account_proof.update(closed_member=marker,closed_member_digest=_digest(marker))
            conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(
                snapshot_id=new_snapshot_id,orderable=broker_orderable,uncertain=False,uncertain_reason=None,
                revision=row["revision"]+1,account_source_proof=account_proof))
            if _close_zero is not None and not _close_zero.current():raise _CloseZeroLost()
            if _owned_zero is not None and not _owned_zero.current_locked(conn):raise _ZeroLost()
        return "CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
