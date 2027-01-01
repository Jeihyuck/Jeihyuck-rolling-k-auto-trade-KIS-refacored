"""Only apply reviewed diagnostic candidate to an exact detached DA router."""
from pathlib import Path
import hashlib,sys
p=Path(sys.argv[1])
assert p.name=="order_router.py"
def blob(body):
    return hashlib.sha1(b"blob "+str(len(body)).encode()+b"\0"+body).hexdigest()
before=p.read_bytes()
assert blob(before)=="05997f00292c978b0b4d6770c4ff1d068ea8f05d"
source=before.decode("utf-8")
changes=[
    ("def us_add_contract_requires_lot_policy(intent: dict, original_contract: dict) -> bool:","def _vcp_has_breakout_timing_conflict(intent: dict) -> bool:\n    \"\"\"VCP is proofless at the original producer; don't hide a timing claim.\n\n    The caller has already identified the mutable VCP style. A BREAKOUT\n    proof (or malformed supplied timing marker) must not use that exemption.\n    Valid original non-BREAKOUT timing families retain their existing scope;\n    no absent proof is reconstructed and no signed material is changed.\n    \"\"\"\n    meta = intent.get(\"meta\")\n    if not isinstance(meta, dict) or \"us_entry_opportunity_v1\" not in meta:\n        return False\n    proof = meta[\"us_entry_opportunity_v1\"]\n    return (not isinstance(proof, dict)\n            or proof.get(\"entry_family\") not in (\"ENTRY_PULLBACK\", \"ENTRY_MOMENTUM\"))\n\n\ndef us_add_contract_requires_lot_policy(intent: dict, original_contract: dict) -> bool:"),
    ("        if (\n            side == \"BUY\"\n            and symbol_upper != \"TQQQ\"\n            and str(intent.get(\"position_action\") or \"\") == \"NEW_POSITION_BUY\"","        _timing_vcp_conflict = False\n        if (\n            side == \"BUY\"\n            and symbol_upper != \"TQQQ\"\n            and str(intent.get(\"position_action\") or \"\") == \"NEW_POSITION_BUY\""),
    ("            and str(\n                intent.get(\"entry_style_selected\") or intent.get(\"entry_style\")\n                or (intent.get(\"meta\") or {}).get(\"entry_style_selected\") or \"\"\n            ).upper() not in {\"ENTRY_VCP\", \"VCP\", \"ENTRY_VCP_CONFIRMED\"}\n        ):","            and (\n                str(\n                    intent.get(\"entry_style_selected\") or intent.get(\"entry_style\")\n                    or (intent.get(\"meta\") or {}).get(\"entry_style_selected\") or \"\"\n                ).upper() not in {\"ENTRY_VCP\", \"VCP\", \"ENTRY_VCP_CONFIRMED\"}\n                or (_timing_vcp_conflict := _vcp_has_breakout_timing_conflict(intent))\n            )\n        ):"),
    ("                raise KisUSPreSubmitError(\"US_ENTRY_\" + _timing_reason)\n            logger.info(\n                \"[US_ORDER][TIMING_PRE_HTTP_PASS]","                raise KisUSPreSubmitError(\"US_ENTRY_\" + _timing_reason)\n            if _timing_vcp_conflict:\n                # A valid fresh quote is not permission to relabel a signed\n                # BREAKOUT as VCP and bind a conflicting management contract.\n                raise KisUSPreSubmitError(\"US_ENTRY_TIMING_PROOF_INVALID\")\n            logger.info(\n                \"[US_ORDER][TIMING_PRE_HTTP_PASS]"),
]
for a,b in changes:
    assert source.count(a)==1
    source=source.replace(a,b)
after=source.encode("utf-8")
assert blob(after)=="47f7447b39dfc226aa720f80a0d592493756436a"
p.write_bytes(after)
