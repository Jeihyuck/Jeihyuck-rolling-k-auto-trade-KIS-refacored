"""Exact local process binding for isolated boundary balance metadata.

Not a broker stop certificate. Trusted contained synchronous fixture adapters
only; no TTL takeover and no process discovery. Foreign/unproved rows stay
fenced. The parent retains its original child/pidfd and observes its wait.
"""
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path

from .decision_events import Scope


def _boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def _process_identity(pid):
    raw=Path(f"/proc/{pid}/stat").read_text()
    start_ticks=int(raw.rsplit(")",1)[1].split()[19])
    return pid,os.getpgid(pid),start_ticks,_boot_id()


def _generation(scope,identity,nonce):
    fields=(scope.market,sha256(scope.account.encode()).hexdigest(),scope.epoch,
            scope.trading_date.isoformat(),*map(str,identity),nonce)
    return sha256("".join(f"{len(x)}:{x}" for x in fields).encode()).hexdigest()


def _valid_identity(identity):
    return (type(identity) is tuple and len(identity)==4
            and all(type(x) is int and x>0 for x in identity[:3])
            and type(identity[3]) is str and bool(identity[3]))


def _hex_token(s):
    return type(s) is str and len(s)==32 and all(c in "0123456789abcdef" for c in s)


@dataclass(frozen=True)
class _OwnedChildBalance:
    """The exact process request, not persisted as any order/source proof."""
    scope: Scope
    lease_token: str
    generation: str
    attempt_ids: tuple[str,...]
    child_identity: tuple
    parent_identity: tuple
    nonce: str
    physical_token: str
    writer_term: int

    def valid(self):
        if (type(self.scope) is not Scope or not _hex_token(self.lease_token)
                or not _hex_token(self.nonce) or not _hex_token(self.physical_token)
                or type(self.attempt_ids) is not tuple or not 1<=len(self.attempt_ids)<=4
                or not all(type(x) is str and x for x in self.attempt_ids)
                or len(set(self.attempt_ids))!=len(self.attempt_ids)
                or not _valid_identity(self.child_identity) or not _valid_identity(self.parent_identity)
                or self.child_identity[0]!=self.child_identity[1]
                or self.child_identity[0]==self.parent_identity[0]
                or self.child_identity[3]!=self.parent_identity[3]
                or type(self.writer_term) is not int or self.writer_term<1):
            return False
        return self.generation==_generation(self.scope,self.child_identity,self.nonce)

    def matches_batch(self,batch):
        return (self.valid() and batch.scope==self.scope and batch.token==self.lease_token
                and batch.owner_generation==self.generation
                and tuple(t.attempt_id for t in batch.targets)==self.attempt_ids)

    def current_child(self):
        try:
            return (self.valid() and os.getpid()==self.child_identity[0]
                    and os.getppid()==self.parent_identity[0]
                    and _process_identity(os.getpid())==self.child_identity
                    and _process_identity(os.getppid())==self.parent_identity)
        except (OSError,ValueError,IndexError):return False

    def current_parent(self):
        try:return self.valid() and _process_identity(os.getpid())==self.parent_identity
        except (OSError,ValueError,IndexError):return False

    def matches_cursor(self,row):
        return (row is not None and row["active_token"]==self.lease_token
                and row["owner_generation"]==self.generation
                and row["batch_epoch"]==self.scope.epoch and row["batch_date"]==self.scope.trading_date
                and row["active_ids"]==list(self.attempt_ids))

    def metadata(self):
        return dict(market=self.scope.market,account=sha256(self.scope.account.encode()).hexdigest(),
            epoch=self.scope.epoch,trade_date=self.scope.trading_date.isoformat(),
            lease_token=self.lease_token,generation=self.generation,attempt_ids=list(self.attempt_ids),
            child_identity=list(self.child_identity),parent_identity=list(self.parent_identity),
            physical_token=self.physical_token,writer_term=self.writer_term)
