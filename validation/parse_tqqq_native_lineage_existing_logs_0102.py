"""Reparse existing exact raw job log files from run53201845198; no rerun."""
import json,sys,statistics
MARKER="TQQQ_LINEAGE_BASELINE "
all_rows=[]
for path in sys.argv[1:]:
    lines=open(path,encoding="utf-8").read().splitlines()
    rows=[json.JSONDecoder().raw_decode(l.split(MARKER,1)[1])[0] for l in lines if MARKER+"{" in l]
    assert len(rows)==16
    assert sum("Ran 1 test in" in x for x in lines)==16
    assert sum(x.endswith("Z OK") for x in lines)==16
    assert not any("FAIL:" in x or "ERROR:" in x or "FAILED (" in x for x in lines)
    for d in (1,2,4,8):
        p=[r for r in rows if r["depth"]==d and not r["overlap"]];o=[r for r in rows if r["depth"]==d and r["overlap"]]
        assert len(p)==3 and len(o)==1 and o[0]["actual_writer_edge"]
        for r in p+o:
            assert r["receipts"]==d+7 and r["apps"]==d+4 and r["fake"]==d+4
            assert r["tqqq_gross"]=="1568.71" and r["sibling_gross"]=="930" and r["cash_uncertain"] is True and r["order_authority"] is False
            assert r["cash_revision"]==d+8 and r["initial_postbuy_cash"]=="298.73"
        def phase(r,n):return next(x for x in r["phases"] if x["name"]==n)
        def stats(a):return dict(mean=statistics.mean(a),p95=max(a),raw=a)
        print("TQQQ_LINEAGE_REPARSED "+json.dumps(dict(n=p[0]["n"],depth=d,
            phases={n:dict(sql=stats([phase(r,n)["sql"] for r in p]),wall=stats([phase(r,n)["wall_ms"] for r in p]),
                           writer_commit=stats([max(phase(r,n)["writer_to_commit_event_ms"],default=0) for r in p]),
                           writer_return=stats([max(phase(r,n)["writer_to_return_ms"],default=0) for r in p])) for n in ("final_reserve","final_arm","final_dispatch","final_fill","terminal_read")},
            whole=stats([r["lineage_ms"] for r in p]),sibling=stats([r["sibling_quote_to_fake_ms"] for r in p]),overlap=o[0]["sibling_quote_to_fake_ms"],controlled=o[0]["controlled_hold_ms"])),flush=True)
    all_rows.extend(rows)
assert len(all_rows)==48 and {r["n"] for r in all_rows}=={5,10,15}
