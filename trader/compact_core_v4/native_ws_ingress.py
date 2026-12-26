"""Read-only native frame ingress for one externally authenticated socket generation.

The socket supervisor must call record_sent only after the corresponding native
request was sent, and ingest only with frames from that connection. No transport,
order routes, credentials, automatic durable release, or fallback synthesis.
"""
from dataclasses import dataclass
from datetime import datetime
import json
import re
from threading import RLock

from .native_ws_trade import NativeTradeParser
from .shared_quotes import QuoteSnapshot
from .ws_owner import ScopedWSOwner, WSOwner

_PREFIX = {"NASDAQ":"DNAS", "NYSE":"DNYS", "AMEX":"DAMS"}


@dataclass(frozen=True)
class NativeSubscription:
    symbol: str
    exchange: str | None = None

    def key(self, market):
        if market == "KR" and self.exchange is None and isinstance(self.symbol,str) and re.fullmatch(r"[0-9]{6}",self.symbol):
            return ("H0STCNT0",self.symbol)
        if (market == "US" and self.exchange in _PREFIX and isinstance(self.symbol,str)
                and re.fullmatch(r"[A-Z][A-Z0-9.\-]*",self.symbol)):
            return ("HDFSCNT0",_PREFIX[self.exchange]+self.symbol)
        raise ValueError("invalid native subscription identity")


@dataclass(frozen=True)
class IngressResult:
    status: str
    quotes: tuple[QuoteSnapshot,...] = ()
    subscription: tuple[str,str] | None = None
    fault_reason: str | None = None


class NativeWSIngress:
    def __init__(self, gate: ScopedWSOwner, owner: WSOwner, subscriptions):
        if not isinstance(gate,ScopedWSOwner) or not isinstance(owner,WSOwner):
            raise ValueError("scoped owner gate required")
        self.gate=gate
        self.owner=owner
        self._lock=RLock()
        self._wanted={}
        self._sent=set()
        self._acked=set()
        self._sequence=0
        self._faulted=False
        for sub in subscriptions:
            if not isinstance(sub,NativeSubscription):
                raise ValueError("native subscription required")
            key=sub.key(owner.scope.market)
            if key in self._wanted or any(s.symbol==sub.symbol for s in self._wanted.values()):
                raise ValueError("duplicate subscription identity")
            self._wanted[key]=sub
        if not self._wanted:
            raise ValueError("explicit subscription set required")

    def record_sent(self, owner, tr_id, tr_key):
        with self._lock:
            key=(tr_id,tr_key)
            if self._faulted or owner!=self.owner or key not in self._wanted or not self.gate.is_current(owner):
                return False
            self._sent.add(key)
            return True

    def forget_unacknowledged(self, owner, key):
        """Fence unanswered requests before retry; ignore ACKs until another send."""
        with self._lock:
            if self._faulted or owner!=self.owner or key not in self._sent or key in self._acked:
                return False
            self._sent.discard(key)
            return self.gate.revoke_subscription(owner,self._wanted[key].symbol)

    def _fault(self, reason):
        self._faulted=True
        self._acked.clear()
        self.gate.quarantine(self.owner)
        return IngressResult("FEED_QUARANTINED",fault_reason=reason)

    def ingest(self, owner, frame, *, received_at):
        with self._lock:
            if self._faulted or owner!=self.owner:
                return IngressResult("GENERATION_FENCED")
            if not isinstance(received_at,datetime) or received_at.tzinfo is None or received_at.utcoffset() is None:
                raise ValueError("explicit receipt clock required")
            if isinstance(frame,bytes):
                try: frame=frame.decode("utf-8")
                except UnicodeError: return IngressResult("INVALID_FRAME")
            if not isinstance(frame,str):
                return IngressResult("INVALID_FRAME")
            if frame.startswith("{"):
                try:
                    payload=json.loads(frame)
                    header=payload["header"]
                    if not isinstance(header,dict):raise ValueError()
                    if header.get("tr_id")=="PINGPONG":
                        return IngressResult("HEARTBEAT")
                    body=payload["body"]
                    if not isinstance(body,dict):raise ValueError()
                    key=(header.get("tr_id"),header.get("tr_key"))
                    if any(not isinstance(x,str) for x in key):
                        key=None
                    code=body.get("rt_cd")
                    msg=str(body.get("msg1") or "").upper()
                except (ValueError,TypeError,KeyError):
                    return IngressResult("INVALID_FRAME")
                # Native app-key contention can lack usable tr_id/tr_key.
                if code is not None and str(code)!="0" and "APPKEY" in msg and "ALREADY IN USE" in msg:
                    return self._fault("APPKEY_CONTENTION")
                if code is None or isinstance(code,bool):
                    return IngressResult("ACK_UNPROVEN")
                if str(code)!="0" and (key is None or not all(key)):
                    return self._fault("UNKNOWN_SUBSCRIPTION_REJECTION")
                if key not in self._sent:
                    return IngressResult("ACK_UNPROVEN")
                if str(code)!="0":
                    sub=self._wanted[key]
                    self._sent.discard(key)
                    self._acked.discard(key)
                    if not self.gate.revoke_subscription(owner,sub.symbol):
                        return IngressResult("GENERATION_FENCED")
                    return IngressResult("SUBSCRIPTION_REJECTED",subscription=key)
                sub=self._wanted[key]
                if not self.gate.acknowledge(owner,sub.symbol,exchange=sub.exchange,native_ack_verified=True):
                    return IngressResult("GENERATION_FENCED")
                self._acked.add(key)
                return IngressResult("ACK",subscription=key)
            parts=frame.split("|",3)
            expected="H0STCNT0" if owner.scope.market=="KR" else "HDFSCNT0"
            if len(parts)!=4 or parts[0]!="0" or parts[1]!=expected:
                return IngressResult("INVALID_FRAME")
            try: count=int(parts[2])
            except ValueError: return IngressResult("INVALID_FRAME")
            fields=parts[3].split("^")
            widths={46,47} if owner.scope.market=="KR" else {25,26}
            if count<=0 or len(fields)%count or len(fields)//count not in widths:
                return IngressResult("INVALID_FRAME")
            width=len(fields)//count
            quotes=[]
            for offset in range(0,len(fields),width):
                chunk=fields[offset:offset+width]
                raw="^".join(chunk)
                if owner.scope.market=="KR":
                    row=NativeTradeParser.parse_kr_trade(raw)
                    key=(expected,chunk[0])
                else:
                    row=NativeTradeParser.parse_us_trade(raw)
                    if not row or row["exchange"] not in _PREFIX:
                        continue
                    key=(expected,_PREFIX[row["exchange"]]+row["symbol"])
                    # Full wire symbol must agree with parsed identity. A
                    # legacy prefix-only realtime field may accompany ticker.
                    if chunk[0] not in (key[1],_PREFIX[row["exchange"]]):
                        continue
                if row is None or key not in self._acked:
                    continue
                sub=self._wanted[key]
                if row["symbol"]!=sub.symbol:
                    continue
                row.update(requested_symbol=sub.symbol,source_identity="KIS_WS_PARSED_SYMBOL",
                           received_at=received_at.timestamp())
                if owner.scope.market=="KR":
                    # Preserve the exact same-frame native volume and VWAP,
                    # rather than the float conversion or another cached row.
                    row.update(source="KIS_WEBSOCKET",shared_generation=owner.generation,
                               acml_vol=chunk[13].replace(",","").strip(),
                               wghn_avrg_stck_prc=chunk[6].replace(",","").strip())
                else:
                    row.update(source="KIS_WEBSOCKET_COLLECTOR",collector_generation=owner.generation)
                self._sequence+=1
                accepted=self.gate.publish_native_snapshot(owner,sub.symbol,row,local_sequence=self._sequence)
                if accepted is not None:
                    quotes.append(accepted)
            return IngressResult("TRADE" if quotes else "NO_VERIFIED_TRADE",tuple(quotes))
