"""Exact preceding validation prototype mutation witness, no product/source edit."""
import contextlib,io,json,runpy,sys
from decimal import Decimal
from pathlib import Path
base=Path(sys.argv[1]);prior=Path(sys.argv[2]);capture=io.StringIO()
with contextlib.redirect_stdout(capture):
    previous=runpy.run_path(str(prior),run_name="__main__")
marker=[x for x in capture.getvalue().splitlines() if x.startswith("KR401_OWNER_PAIR ")]
assert len(marker)==1 and json.loads(marker[0].split(" ",1)[1])["cases"]==54
w=previous["World"]()
def coherent():
    w.pending["raw"]["output1"]["bidp1"]="80000"
    w.pending["response"].body["output1"]["bidp1"]="80000"
    assert w.pending["raw"]==w.pending["response"].body
w.after_validator=coherent
with w.context():
    status,proof=w.read()
assert status=="PAIR_READ_ONLY" and proof.book_bid==Decimal("80100") and json.loads(proof.book_raw_body)["output1"]["bidp1"]=="80000" and len(w.calls)==1
assert not proof.order_authority and proof.synthetic and not proof.broker_authenticated
print("KR401_MUTATION_PRIOR "+json.dumps(dict(prior="185358b37053c939e454f25e737f795ed293a57a",prior_cases=54,old_false_certificate=True,old_book_bid=str(proof.book_bid),mutated_raw_bid="80000",fake_gets=1,order_authority=False),sort_keys=True))
