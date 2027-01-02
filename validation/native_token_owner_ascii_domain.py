"""Validation-only exact old/new primitive domain, no external HTTP or token source."""
from datetime import datetime, timedelta
import hashlib
import hmac
import json
import os
import sys
from pathlib import Path

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("no external network/process")
sys.addaudithook(guard)
import requests
def deny(*a,**k):raise AssertionError("no HTTP in primitive predicate parity")
requests.sessions.Session.request=deny
from trader.us.execution import kis_us_client as m
p=Path(m.__file__).resolve()
assert p==Path(os.environ["SOURCE_ROOT"])/"trader/us/execution/kis_us_client.py"
data=p.read_bytes()
assert hashlib.sha1(b"blob "+str(len(data)).encode()+b"\0"+data).hexdigest()==os.environ["SOURCE_BLOB"]

def prior(v):
    return type(v) is str and 0 < len(v) <= 64*1024 and all(33 <= ord(c) <= 126 for c in v)

# Every Unicode scalar or surrogate code point, including all ASCII0..127.
for cp in range(0x110000):
    v=chr(cp)
    if m._safe_header_text(v) != prior(v):
        raise AssertionError("singleton domain mismatch")
class Sub(str):
    def isascii(self):raise AssertionError("must reject subtype before dispatch")
    def isprintable(self):raise AssertionError("must reject subtype before dispatch")
mixed=["","A","~","!", "A B","A\tB","A\nB","A\rB","A\0B","A\x7fB","A\u00a0B","A\ud800B","A\ufffdB","A\U0010ffffB",
       "A"*65535,"~"*65536,"!"*65537,"A"*65535+" ","A"*65535+"\u00e9","A"*65535+"\0",
       Sub("A"),None,True,False,123,b"A",bytearray(b"A"),["A"],{"A":"B"},object()]
for v in mixed:
    if m._safe_header_text(v) != prior(v):
        raise AssertionError("mixed/type/length parity mismatch")
# Actual captured owner fields and direct immutable token entry predicate.
# Values are synthetic; no token/cache issuance, no raw field values printed.
c=m.KisUSClient(env="practice",offline=False)
attrs=("_env","_base_url","_app_key","_app_secret")
valid=("practice","https://broker.invalid",hashlib.sha256(b"predicate-owner-key").hexdigest(),hashlib.sha256(b"predicate-owner-secret").hexdigest())
for field,v in zip(attrs,valid):setattr(c,field,v)
owner=c._capture_token_owner(); digest=owner.key
ref=hmac.new(valid[3].encode("ascii"),json.dumps(["us-kis-token-owner-v2",*valid[:3]],ensure_ascii=True,separators=(",",":")).encode("ascii"),hashlib.sha256).hexdigest()
assert digest==ref
owner_cases=0
for field,old in zip(attrs,valid):
    for v in mixed:
        setattr(c,field,v)
        accepted=False
        try:
            cand=c._capture_token_owner()
            # Exact accepted input must retain actual tuple and digest.
            expected=tuple(getattr(c,f) for f in attrs)
            refkey=hmac.new(expected[3].encode("ascii"),json.dumps(["us-kis-token-owner-v2",*expected[:3]],ensure_ascii=True,separators=(",",":")).encode("ascii"),hashlib.sha256).hexdigest()
            accepted=cand.key==refkey
        except m.KisUSClientError as e:
            if str(e)!="US_TOKEN_OWNER_UNPROVEN":
                raise AssertionError("unsanitized owner denial") from None
        if accepted != prior(v):
            raise AssertionError("captured owner/type parity mismatch")
        owner_cases+=1
        setattr(c,field,old)
now=datetime.utcnow()
for v in mixed:
    entry=m._TokenEntry(digest,v,now+timedelta(hours=23))
    if entry.usable(owner,now)!=prior(v):
        raise AssertionError("token/type parity mismatch")
assert c._capture_token_owner()==owner
print("US_TOKEN_ASCII_DOMAIN_PARITY "+json.dumps(dict(singletons=0x110000,ascii=128,mixed=len(mixed),owner_cases=owner_cases,token_cases=len(mixed),min_length=1,max_length=65536,actual_http=0,credentials_printed=0),sort_keys=True))
