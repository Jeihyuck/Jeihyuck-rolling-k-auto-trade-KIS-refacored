"""Apply the isolated original BUY contract prototype to a detached tree only."""
from pathlib import Path
import sys,ast
root=Path(sys.argv[1]).resolve()
assert root.is_dir() and (root/".git").is_file()
base=root/"trader/compact_core_v4"
def replace(path,updates):
    p=base/path;body=p.read_text()
    for old,new in updates:
        assert body.count(old)==1,(path,old,body.count(old))
        body=body.replace(old,new)
    ast.parse(body);p.write_text(body)
module=Path(__file__).with_name("cc_v4_original_buy_contract_module.txt").read_text()
assert not (base/"original_buy_contract.py").exists()
ast.parse(module);(base/"original_buy_contract.py").write_text(module)
replace("buy_decision_handoff.py",[
('sa.Column("native_quote_deadline_digest",sa.String(64)))',
 'sa.Column("native_quote_deadline_digest",sa.String(64)),\n            sa.Column("original_contract_body",sa.JSON(none_as_null=True)),\n            sa.Column("original_contract_digest",sa.String(64)))'),
('policy_witness, _ws_proof=None, kr_order_witness=None, **reservation):',
 'policy_witness, _ws_proof=None, kr_order_witness=None, original_buy_contract=None, **reservation):'),
('return self.reserve_then_complete(claim, _native_evidence=evidence, _kr_buy_proof=native, **reservation)',
 'return self.reserve_then_complete(claim, _native_evidence=evidence, _kr_buy_proof=native,\n            _original_input=original_buy_contract,_original_context=(style,policy_witness,policy_witness),**reservation)'),
('"_us_buy_proof","_prepared_us_policy_deadline"))):',
 '"_us_buy_proof","_prepared_us_policy_deadline","_original_context","_original_input"))):'),
('_prepared_us_policy_deadline=policy_deadline,**reservation)',
 '_prepared_us_policy_deadline=policy_deadline,_original_witnesses=(policy["original_setup_witness"],policy["final_preflight_witness"]),**reservation)'),
('policy_witness, **reservation):','policy_witness, original_buy_contract=None,_original_witnesses=None, **reservation):'),
('return self.reserve_then_complete(claim, _native_evidence=evidence, _us_buy_proof=native, **reservation)',
 'return self.reserve_then_complete(claim, _native_evidence=evidence, _us_buy_proof=native,\n            _original_input=original_buy_contract,_original_context=(style,*_original_witnesses) if _original_witnesses is not None else None,**reservation)'),
('_us_buy_proof=None,_prepared_us_policy_deadline=None):',
 '_us_buy_proof=None,_prepared_us_policy_deadline=None,_original_input=None,_original_context=None):'),
('        if _kr_infinite_add is not None and _kr_infinite_add.event_digest!=digest:',
 '''        if _original_input is not None:
            try:
                from .original_buy_contract import freeze_original,parse
                if (_original_context is None or claim.scope.market=="KR" and _kr_buy_proof is None
                        or claim.scope.market=="US" and _us_buy_proof is None):
                    return result("ORIGINAL_BUY_CONTRACT_UNPROVEN")
                style,setup,preflight=_original_context
                frozen=freeze_original(_original_input,claim,identity=identity,attempt_id=attempt_id,
                    client_order_key=client_order_key,qty=qty,limit_price=limit_price,fee_buffer=fee_buffer,currency=currency,
                    writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
                    style=style,native_evidence=_native_evidence,setup=setup,preflight=preflight,kr_proof=_kr_buy_proof)
                exact.update(original_contract_body=parse(frozen.envelope_json),original_contract_digest=frozen.digest)
            except (ValueError,RuntimeError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):
                return result("ORIGINAL_BUY_CONTRACT_UNPROVEN")
        else:exact.update(original_contract_body=None,original_contract_digest=None)
        if _kr_infinite_add is not None and _kr_infinite_add.event_digest!=digest:'''),
('if (quote_guard is not None and _us_buy_proof is not None and _slot_admission is not None',
 'if (_original_input is None and quote_guard is not None and _us_buy_proof is not None and _slot_admission is not None'),
('                    if row["state"] == "DONE" and all(old[key] == val for key,val in exact.items()):\n                        return result("ALREADY_LINKED_NO_DISPATCH")',
 '''                    if row["state"] == "DONE" and all(old[key] == val for key,val in exact.items()):
                        if exact["original_contract_digest"] is not None and c.execute(sa.select(
                                self.cash_gate.reserved.c.original_contract_digest).where(
                                self.cash_gate.reserved.c.attempt_id==attempt_id)).scalar_one_or_none()!=exact["original_contract_digest"]:
                            return result("ADVISORY_OUTCOME_CONFLICT")
                        return result("ALREADY_LINKED_NO_DISPATCH")'''),
('                c.execute(self.outcomes.insert().values(identity=claim.identity, **exact))',
 '''                if exact["original_contract_digest"] is not None:
                    updated=c.execute(self.cash_gate.reserved.update().where(
                        self.cash_gate.reserved.c.attempt_id==attempt_id,
                        self.cash_gate.reserved.c.original_contract_digest.is_(None)).values(
                            original_contract_digest=exact["original_contract_digest"]))
                    if updated.rowcount!=1:raise RuntimeError("original BUY contract CAS lost")
                c.execute(self.outcomes.insert().values(identity=claim.identity, **exact))'''),
])
replace("buy_cash_gate.py",[
('sa.Column("native_kr_order_required",sa.Boolean,nullable=False,server_default=sa.false()),',
 'sa.Column("native_kr_order_required",sa.Boolean,nullable=False,server_default=sa.false()),\n          sa.Column("original_contract_digest",sa.String(64)),')
])
replace("reservation_gateway.py",[
('sa.Column("kr_native_intent",sa.JSON),\n            # Isolated US prepared BUY',
 'sa.Column("kr_native_intent",sa.JSON),sa.Column("original_contract_digest",sa.String(64)),\n            # Isolated US prepared BUY')
])
replace("buy_preio_fence.py",[
('    us_buy_arm_quote_digest: str|None=None\n\n    def token_digest(self):',
 '''    us_buy_arm_quote_digest: str|None=None
    original_contract_digest: str|None=None

    def token_digest(self):
        base=self._existing_token_digest()
        if self.original_contract_digest is None:return base
        return sha256((base+":"+self.original_contract_digest).encode()).hexdigest()

    def _existing_token_digest(self):'''),
('        if tq is not None:return dict(t)|{"tqqq_proof_digest":tq[0],"tqqq_cash_deadline":tq[1]}',
 '''        try:
            from .original_buy_contract import preio_marker
            original=preio_marker(c,self._native_buy,p,r)
        except (ValueError,RuntimeError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,RecursionError):
            return None
        if p.original_contract_digest is not None and original!=p.original_contract_digest:return None
        if tq is not None:return dict(t)|{"tqqq_proof_digest":tq[0],"tqqq_cash_deadline":tq[1]}
        if original is not None:t=dict(t)|{"original_contract_digest":original}'''),
('            audit={}\n            if t.get("prepared_buy_quote") is not None:',
 '''            p=replace(p,original_contract_digest=t.get("original_contract_digest"))
            audit={}
            if t.get("prepared_buy_quote") is not None:'''),
('status="POSSIBLE_SEND",kr_native_intent=p.kr_native_intent,**audit))',
 'status="POSSIBLE_SEND",kr_native_intent=p.kr_native_intent,original_contract_digest=p.original_contract_digest,**audit))'),
('if t is None or t["attempt_state"]!="UNRESOLVED":return "FINAL_PREIO_FENCED"',
 'if t is None or t["attempt_state"]!="UNRESOLVED" or t.get("original_contract_digest")!=p.original_contract_digest:return "FINAL_PREIO_FENCED"'),
('or row["snapshot_id"]!=p.custody_snapshot_id or row["kr_native_intent"]!=p.kr_native_intent)',
 'or row["snapshot_id"]!=p.custody_snapshot_id or row["kr_native_intent"]!=p.kr_native_intent\n                    or row["original_contract_digest"]!=p.original_contract_digest)')
])
print("EXACT_ISOLATED_ORIGINAL_CONTRACT_PROTOTYPE",root)
