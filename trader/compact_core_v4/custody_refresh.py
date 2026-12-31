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


def _refresh_inputs_valid(scope,symbol,writer_term,expected_revision,previous_snapshot_id,new_snapshot_id,
                          broker_holding,broker_orderable,verified_fresh_custody):
    return not (not isinstance(scope,Scope) or not isinstance(symbol,str) or not symbol
                or not isinstance(previous_snapshot_id,str) or not previous_snapshot_id
                or not isinstance(new_snapshot_id,str) or not new_snapshot_id or new_snapshot_id==previous_snapshot_id
                or type(writer_term) is not int or writer_term<0 or type(expected_revision) is not int or expected_revision<0
                or type(broker_holding) is not int or type(broker_orderable) is not int
                or not 0<=broker_orderable<=broker_holding or verified_fresh_custody is not True)

class _ReadyBatchDeferred(Exception):
    pass

class IsolatedCustodyRefresh:
    def __init__(self,gateway: IsolatedReservationGateway,*,cash_gate=None):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway
        if cash_gate is not None and getattr(cash_gate,"g",None) is not gateway:raise ValueError("same isolated cash gate required")
        self._cash_gate=cash_gate

    def refresh(self,*,scope: Scope,symbol: str,writer_term: int,expected_revision: int,
                previous_snapshot_id: str,new_snapshot_id: str,broker_holding: int,
                broker_orderable: int,verified_fresh_custody: bool,_tqqq_witness=None,_tqqq_stage_tables=None,_balance_fence=None,_close_zero=None) -> str:
        if not _refresh_inputs_valid(scope,symbol,writer_term,expected_revision,previous_snapshot_id,new_snapshot_id,
                broker_holding,broker_orderable,verified_fresh_custody):
            return "UNPROVEN_REFRESH_EVIDENCE"
        if _close_zero is not None:
            from .owned_close_zero_custody import _CloseZeroProof,_CloseZeroLost
            if (type(_close_zero) is not _CloseZeroProof or not isinstance(_balance_fence,tuple)
                    or len(_balance_fence)!=6 or broker_holding!=0 or broker_orderable!=0
                    or _tqqq_witness is not None):
                return "CLOSE_ZERO_PROOF_UNPROVEN"
        if _tqqq_witness is not None:
            from .tqqq_custody_activation import valid_balance
            if symbol!="TQQQ" or self._cash_gate is None or not valid_balance(_tqqq_witness,scope,previous_snapshot_id,new_snapshot_id,expected_revision,broker_holding,broker_orderable):
                return "TQQQ_ORIGINAL_BALANCE_UNPROVEN"
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        physical={**key,"symbol":symbol}
        with self.g.engine.begin() as conn:
            writer=self.g._locked(conn,self.g.writer,key,"term")
            row=self.g._locked(conn,self.g.custody,physical,"holding")
            return self._apply_locked(conn,writer,row,key,physical,scope=scope,symbol=symbol,writer_term=writer_term,
                expected_revision=expected_revision,previous_snapshot_id=previous_snapshot_id,new_snapshot_id=new_snapshot_id,
                broker_holding=broker_holding,broker_orderable=broker_orderable,
                _tqqq_witness=_tqqq_witness,_tqqq_stage_tables=_tqqq_stage_tables,_balance_fence=_balance_fence,_close_zero=_close_zero)

    def _apply_locked(self,conn,writer,row,key,physical,*,scope,symbol,writer_term,expected_revision,
                      previous_snapshot_id,new_snapshot_id,broker_holding,broker_orderable,
                      _tqqq_witness=None,_tqqq_stage_tables=None,_balance_fence=None,_close_zero=None,_batch_urgent=None):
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
            guards=(
                sa.func.count(),
                sa.func.count(sa.case((sa.and_(binding.c.owner==owner,binding.c.lifecycle==lifecycle),1))),
                sa.exists(sa.select(sell.c.attempt_id).where(self.g._where(sell,physical),sell.c.terminal.is_(False))),
                sa.exists(sa.select(buy.c.attempt_id).where(self.g._where(buy,physical),buy.c.terminal.is_(False))),
                sa.exists(sa.select(receipt.c.digest).where(self.g._where(receipt,physical),receipt.c.state.in_(("PENDING","CONFLICT")))),
                source_current)
            if _batch_urgent is not None:guards+=(_batch_urgent,)
            guard=conn.execute(sa.select(*guards).select_from(binding).where(self.g._where(binding,{**physical,"epoch":scope.epoch}))).one()
            owner_count,exact_owner_count,active_sell,active_buy,pending,source_current=guard[:6]
            if _batch_urgent is not None and guard[6]:raise _ReadyBatchDeferred("urgent")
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
        if _close_zero is not None and not _close_zero.current():
            from .owned_close_zero_custody import _CloseZeroLost
            raise _CloseZeroLost()
        return "CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"

    def _ready_account_batch(self,*,inbox,plans):
        """Bounded already-returned US account source only; no network or order.

        A failed pre-commit batch releases every lock before the caller's old
        independent path. Ambiguous commit never retries the same source.
        """
        from .decision_events import Lane
        from .durable_decision_inbox import IsolatedDurableDecisionInbox
        from time import monotonic
        if (type(inbox) is not IsolatedDurableDecisionInbox or inbox.engine is not self.g.engine
                or self.g.engine.dialect.name!="postgresql" or self._cash_gate is None
                or not isinstance(plans,(list,tuple)) or not 2<=len(plans)<=4):
            return None
        fields={"scope","symbol","writer_term","expected_revision","previous_snapshot_id","new_snapshot_id",
                "broker_holding","broker_orderable","verified_fresh_custody","_balance_fence"}
        if any(type(p) is not dict or set(p)!=fields for p in plans):return None
        plans=tuple(dict(p) for p in plans)
        first=plans[0];scope=first["scope"];term=first["writer_term"];fence=first["_balance_fence"]
        if not isinstance(scope,Scope) or scope.market!="US" or not isinstance(fence,tuple) or len(fence)!=6:return None
        clock,observed,owner,_,source_token,rows_sha256=fence
        if not callable(clock) or owner!="US_STANDARD":return None
        symbols=[]
        for p in plans:
            f=p["_balance_fence"]
            if (not _refresh_inputs_valid(*(p[k] for k in ("scope","symbol","writer_term","expected_revision",
                    "previous_snapshot_id","new_snapshot_id","broker_holding","broker_orderable","verified_fresh_custody")))
                    or p["scope"]!=scope or p["writer_term"]!=term or p["symbol"]=="TQQQ"
                    or not p["new_snapshot_id"].startswith("account-balance-")
                    or not isinstance(f,tuple) or len(f)!=6 or f[0] is not clock
                    or f[1]!=observed or f[2]!=owner or not isinstance(f[3],str) or not f[3]
                    or f[4:]!=(source_token,rows_sha256)):
                return None
            symbols.append(p["symbol"])
        if symbols!=sorted(set(symbols)):return None
        started=monotonic();committing=False
        def fresh():
            now=clock()
            return observed<=now<observed+timedelta(seconds=30) and monotonic()-started<=.100
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        e=inbox.events;lane=inbox.key(scope,Lane.PB1_PROTECTION)
        urgent=sa.exists(sa.select(e.c.id).where(e.c.lane_key==lane,e.c.urgent_hard.is_(True),e.c.state.in_(("PENDING","CLAIMED"))))
        c=self.g.custody
        try:
            if not fresh():return None
            with self.g.engine.begin() as db:
                db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),
                                     sa.func.set_config("statement_timeout","50ms",True)))
                if db.execute(sa.select(urgent)).scalar_one() or not fresh():raise _ReadyBatchDeferred("urgent or time")
                writer=db.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,key)).with_for_update(nowait=True)).mappings().one_or_none()
                if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=term or not fresh():raise _ReadyBatchDeferred("writer")
                locked=db.execute(sa.select(c).where(self.g._where(c,key),c.c.symbol.in_(symbols)).order_by(c.c.symbol).with_for_update(nowait=True)).mappings().all()
                rows={r["symbol"]:r for r in locked}
                if len(rows)!=len(locked) or set(rows)!=set(symbols) or not fresh():raise _ReadyBatchDeferred("custody")
                outcomes={}
                for p in plans:
                    if not fresh():raise _ReadyBatchDeferred("time")
                    values={k:v for k,v in p.items() if k!="verified_fresh_custody"}
                    outcomes[p["symbol"]]=self._apply_locked(db,writer,rows[p["symbol"]],key,
                        {**key,"symbol":p["symbol"]},**values,_batch_urgent=urgent)
                    if not fresh():raise _ReadyBatchDeferred("time")
                if db.execute(sa.select(urgent)).scalar_one() or not fresh():raise _ReadyBatchDeferred("urgent or time")
                committing=True
            return outcomes
        except _ReadyBatchDeferred:
            return None
        except sa.exc.SQLAlchemyError:
            if not committing:return None
            return {p["symbol"]:"BALANCE_REFRESH_BATCH_COMMIT_UNPROVEN" for p in plans}
        except (ValueError,TypeError,AttributeError,ArithmeticError):
            if not committing:return None
            return {p["symbol"]:"BALANCE_REFRESH_BATCH_COMMIT_UNPROVEN" for p in plans}
