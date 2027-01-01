"""S09: isolated post-fill custody refresh without clearing unresolved proofs.

A native account adapter must obtain the revision before fetching exact fresh
broker holdings/orderable quantity. This fixture-level token is not independent
proof of broker chronology or authority; no real broker access occurs here.
"""
from hashlib import sha256
from datetime import datetime,timedelta

import sqlalchemy as sa
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway


class IsolatedCustodyRefresh:
    def __init__(self,gateway: IsolatedReservationGateway,*,cash_gate=None):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway
        if cash_gate is not None and getattr(cash_gate,"g",None) is not gateway:raise ValueError("same isolated cash gate required")
        self._cash_gate=cash_gate
        self._pg_joined_guard_stmt=None

    def _joined_pg_account_guard(self,conn,scope,physical,writer_term,fence):
        """Optional ordinary PG row-lock probe under the existing account writer.

        A busy or missing custody row yields no proof and falls back to the
        original blocking custody lock plus separate current guard in the SAME
        writer transaction. Never hold a cross-symbol writer or cache a row.
        """
        if (conn.dialect.name!="postgresql" or self._cash_gate is None
                or type(fence) is not tuple or len(fence)!=6):
            return None
        clock,observed,owner,lifecycle,source_token,rows_sha256=fence
        if (not ((scope.market=="KR" and owner=="PB1" and physical["symbol"]!="122630")
                or (scope.market=="US" and owner=="US_STANDARD" and physical["symbol"]!="TQQQ"))
                or not callable(clock) or type(observed) is not datetime or observed.tzinfo is None
                or type(lifecycle) is not str or not lifecycle):
            return None
        from .balance_custody_evidence import account_source_digest
        try:source_digest=account_source_digest(scope,writer_term,source_token,observed.isoformat(),rows_sha256)
        except (ValueError,TypeError,AttributeError,OverflowError):return None
        stmt=self._pg_joined_guard_stmt
        if stmt is None:
            g=self.g;c,b=g.custody,g.binding
            sell,buy,rec,poll=g.reservations,self._cash_gate.reserved,g.receipts,g.balance_poll_state
            account={k:sa.bindparam("balance_"+k,type_=c.c[k].type) for k in ("market","account")}
            phys={**account,"symbol":sa.bindparam("balance_symbol",type_=c.c.symbol.type)}
            epoch=sa.bindparam("balance_epoch",type_=b.c.epoch.type)
            own=sa.bindparam("balance_owner",type_=b.c.owner.type)
            life=sa.bindparam("balance_lifecycle",type_=b.c.lifecycle.type)
            token=sa.bindparam("balance_source_token",type_=poll.c.verified_token.type)
            digest=sa.bindparam("balance_source_digest",type_=poll.c.verified_source_digest.type)
            counts=sa.select(sa.func.count().label("guard_owners"),
                sa.func.count(sa.case((sa.and_(b.c.owner==own,b.c.lifecycle==life),1))).label("guard_exact")
                ).select_from(b).where(g._where(b,{**phys,"epoch":epoch})).subquery("balance_binding_counts")
            stmt=sa.select(c,counts.c.guard_owners,counts.c.guard_exact,
                sa.exists(sa.select(sell.c.attempt_id).where(g._where(sell,phys),sell.c.terminal.is_(False))).label("guard_active_sell"),
                sa.exists(sa.select(buy.c.attempt_id).where(g._where(buy,phys),buy.c.terminal.is_(False))).label("guard_active_buy"),
                sa.exists(sa.select(rec.c.digest).where(g._where(rec,phys),rec.c.state.in_(("PENDING","CONFLICT")))).label("guard_pending"),
                sa.exists(sa.select(poll.c.verified_token).where(g._where(poll,account),poll.c.verified_token==token,
                    poll.c.verified_source_digest==digest,poll.c.failures==0,poll.c.active_token.is_(None))).label("guard_source_current")
                ).select_from(c.join(counts,sa.true())).where(g._where(c,phys)).with_for_update(of=c,skip_locked=True)
            # Immutable SQL shape only; every execution binds current data.
            self._pg_joined_guard_stmt=stmt
        row=conn.execute(stmt,dict(balance_market=physical["market"],balance_account=physical["account"],
            balance_symbol=physical["symbol"],balance_epoch=scope.epoch,balance_owner=owner,balance_lifecycle=lifecycle,
            balance_source_token=source_token,balance_source_digest=source_digest)).mappings().one_or_none()
        return row,source_digest

    def refresh(self,*,scope: Scope,symbol: str,writer_term: int,expected_revision: int,
                previous_snapshot_id: str,new_snapshot_id: str,broker_holding: int,
                broker_orderable: int,verified_fresh_custody: bool,_tqqq_witness=None,_tqqq_stage_tables=None,_balance_fence=None) -> str:
        if (not isinstance(scope,Scope) or not isinstance(symbol,str) or not symbol
                or not isinstance(previous_snapshot_id,str) or not previous_snapshot_id
                or not isinstance(new_snapshot_id,str) or not new_snapshot_id or new_snapshot_id==previous_snapshot_id
                or type(writer_term) is not int or writer_term<0 or type(expected_revision) is not int or expected_revision<0
                or type(broker_holding) is not int or type(broker_orderable) is not int
                or not 0<=broker_orderable<=broker_holding or verified_fresh_custody is not True):
            return "UNPROVEN_REFRESH_EVIDENCE"
        if _tqqq_witness is not None:
            from .tqqq_custody_activation import valid_balance
            if symbol!="TQQQ" or self._cash_gate is None or not valid_balance(_tqqq_witness,scope,previous_snapshot_id,new_snapshot_id,expected_revision,broker_holding,broker_orderable):
                return "TQQQ_ORIGINAL_BALANCE_UNPROVEN"
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        physical={**key,"symbol":symbol}
        with self.g.engine.begin() as conn:
            writer=self.g._locked(conn,self.g.writer,key,"term")
            joined=None;joined_guard=None;joined_digest=None
            if writer is not None and writer["term"]==writer_term and writer["epoch"]==scope.epoch:
                joined=self._joined_pg_account_guard(conn,scope,physical,writer_term,_balance_fence)
            if joined is not None and joined[0] is not None:
                row,joined_digest=joined
                # An uncertain row uses the original separate proof after
                # acquiring custody; fused scalars grant it no authority.
                if row["uncertain"] is False:
                    joined_guard=tuple(row[k] for k in ("guard_owners","guard_exact","guard_active_sell",
                        "guard_active_buy","guard_pending","guard_source_current"))
            else:
                # With SKIP LOCKED, absence is NEVER proof of missing custody.
                # Preserve the exact original wait and post-lock guard.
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
                if joined_guard is not None:
                    source_digest=joined_digest;guard=joined_guard
                else:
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
            conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(
                snapshot_id=new_snapshot_id,orderable=broker_orderable,uncertain=False,uncertain_reason=None,
                revision=row["revision"]+1,account_source_proof=account_proof))
        return "CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
