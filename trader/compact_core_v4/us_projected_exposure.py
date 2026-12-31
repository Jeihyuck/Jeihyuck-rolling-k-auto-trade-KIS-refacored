"""S08 isolated projection of existing US order_router cluster limits.

No new caps. Upstream must supply complete, independently verified projected
exposure (including already-accounted orders), caps and matching snapshot.
The gateway adds its own not-yet-reflected claims under the account lock.
"""
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from .decision_payload import _dump

# Exact set in native canonical_order_risk_check (dual-agent 55d18dca).
AI_TECH_COMBINED_CLUSTERS=frozenset({"AI_SEMI","AI_SOFTWARE","DATA_CENTER_POWER","MEGA_TECH"})
_MAX=2**62-1


def _amount(v):
    if type(v) not in (str,int,float,Decimal):raise ValueError("amount missing")
    d=Decimal(str(v))
    if not d.is_finite() or d<0:raise ValueError("nonnegative finite amount required")
    n,q=d.as_integer_ratio();m,r=divmod(n*1_000_000,q)
    if r or m>_MAX:raise ValueError("not exact micro-dollar amount")
    return m


def _optional(v):
    return None if v is None else _amount(v)


def _name(s):
    return isinstance(s,str) and bool(s) and s==s.strip() and len(s)<=64


@dataclass(frozen=True)
class ProjectedExposure:
    cluster: str
    exposures: tuple
    caps: tuple
    default_cap: int|None
    ai_cap: int|None
    witness: str

    @property
    def digest(self):
        # Deliberately independent of the candidate's cluster.
        return sha256(_dump(["US_NATIVE_EXPOSURE_V1",self.exposures,self.caps,
            self.default_cap,self.ai_cap,self.witness]).encode()).hexdigest()

    def valid(self):
        def amount(v,nullable=False):
            return (nullable and v is None) or (type(v) is int and 0<=v<=_MAX)
        def pairs(rows,nullable):
            return (isinstance(rows,tuple) and all(isinstance(r,tuple) and len(r)==2 and
                _name(r[0]) and amount(r[1],nullable) for r in rows)
                and list(k for k,v in rows)==sorted(set(k for k,v in rows)))
        return (_name(self.cluster) and isinstance(self.witness,str) and bool(self.witness.strip())
                and pairs(self.exposures,False) and pairs(self.caps,True)
                and amount(self.default_cap,True) and amount(self.ai_cap,True))

    def block_reason(self,pending,notional):
        if not self.valid() or type(notional) is not int or not 0<notional<=_MAX:
            return "US_PROJECTED_EXPOSURE_UNPROVEN"
        if any(not _name(k) or type(v) is not int or v<0 for k,v in pending.items()):
            return "US_PROJECTED_EXPOSURE_UNPROVEN"
        exp=dict(self.exposures);caps=dict(self.caps)
        combined={k:exp.get(k,0)+pending.get(k,0) for k in exp.keys()|pending.keys()}
        cap=caps.get(self.cluster,self.default_cap)
        current=combined.get(self.cluster,0)
        # Check both exact micros and existing native float comparison. The
        # latter preserves native conservative behavior at binary boundaries.
        if cap is not None and (current+notional>cap or current/1e6+notional/1e6>cap/1e6):
            return "projected_cluster_cap_exceeded"
        if self.ai_cap is not None and self.cluster in AI_TECH_COMBINED_CLUSTERS:
            ai=sum(combined.get(k,0) for k in AI_TECH_COMBINED_CLUSTERS)
            if ai+notional>self.ai_cap or sum(combined.get(k,0)/1e6 for k in AI_TECH_COMBINED_CLUSTERS)+notional/1e6>self.ai_cap/1e6:
                return "projected_ai_tech_combined_cap_exceeded"
        return None


def parse_projected_exposure(*,cluster,snapshot_at,proof):
    if (not isinstance(proof,dict) or proof.get("complete") is not True
            or proof.get("snapshot_at")!=snapshot_at.isoformat()
            or not isinstance(proof.get("source_witness"),str) or not proof["source_witness"].strip()
            or not isinstance(proof.get("cluster_exposure"),dict)
            or not isinstance(proof.get("cluster_caps_usd"),dict)
            or "default_cluster_cap_usd" not in proof or "ai_combined_cap_usd" not in proof):
        raise ValueError("complete matching projection required")
    out=ProjectedExposure(cluster,
        tuple(sorted((k,_amount(v)) for k,v in proof["cluster_exposure"].items())),
        tuple(sorted((k,_optional(v)) for k,v in proof["cluster_caps_usd"].items())),
        _optional(proof["default_cluster_cap_usd"]),_optional(proof["ai_combined_cap_usd"]),
        proof["source_witness"])
    if not out.valid():raise ValueError("invalid projection")
    return out
