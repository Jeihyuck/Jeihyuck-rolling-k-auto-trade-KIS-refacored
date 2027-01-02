"""Exact isolated V4 adapter prerequisite; no authenticated source asserted."""
from dataclasses import replace
from datetime import date,datetime,timezone,timedelta
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
at=datetime(2026,10,28,14,tzinfo=timezone.utc);d=date(2026,10,28)
rows=(CustodyRow("A",10,3),CustodyRow("B",4,4))
b=OriginalBalance("US","synthetic","epoch",d,at,"synthetic_unverified",False,True,True,rows,balance_rows_digest(rows))
kw=dict(market="US",account_scope="synthetic",epoch="epoch",trade_date=d,started=at-timedelta(seconds=1),ended=at+timedelta(seconds=1))
assert not b.verified(**kw)
# Existing contract shape positive only: explicitly constructed typed unit
# control, never a claim that the fake DA source is authenticated.
typed=replace(b,source="kis_authenticated_balance",authoritative=True)
assert typed.verified(**kw)
for bad in (replace(typed,authoritative=1),replace(typed,complete=1),replace(typed,all_exchanges=1),replace(typed,complete=False),replace(typed,rows_sha256="bad"),replace(typed,account_scope="foreign")):
    assert not bad.verified(**kw)
for rr in ((CustodyRow("A",10,11),),(CustodyRow("A",True,True),),(CustodyRow("A",10,3),CustodyRow("A",10,2))):
    assert not replace(typed,rows=rr,rows_sha256=balance_rows_digest(rr)).verified(**kw)
print("V4_ORIGINAL_BALANCE_CONTRACT synthetic_unverified_denied=true typed_fixture_only=true negatives=9 no_authority=true")
