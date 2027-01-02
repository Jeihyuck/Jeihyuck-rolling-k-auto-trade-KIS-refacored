"""Exact detached validation-only page shape source transformation."""
import hashlib,sys
from pathlib import Path
root=Path(sys.argv[1])
def git_blob(b):return hashlib.sha1(b"blob "+str(len(b)).encode()+b"\0"+b).hexdigest()
for key,path,old,new in (
    ("client","trader/us/execution/kis_us_client.py","eb5e015fbeb40570a34afa7f9152f97280985a76","b88430a919f26bf29d084753978c27f41c43eeb7"),
    ("observer","trader/us/runner/protection_balance_observation.py","c9907a6b7c91dca5fb7fa6334c6ab7f3e6137c27","b8a4bb7200b644f95c189657676fa05d3057e15e"),
):
    p=root/path;raw=p.read_bytes();assert git_blob(raw)==old
    s=raw.decode()
    changes=[
        ("client","class KisUSClientError(Exception):","def _native_balance_page_shapes_verified(witness, row_count):\n    \"\"\"Shape/cursor continuity only; not authentication or quantity proof.\"\"\"\n    if (type(witness) is not tuple or not 1 <= len(witness) <= 10\n            or type(row_count) is not int or row_count < 0):\n        return False\n    total = 0\n    for index, page in enumerate(witness, 1):\n        if (type(page) is not tuple or len(page) != 4\n                or type(page[0]) is not int or page[0] != index\n                or page[1] is not True or type(page[2]) is not int or page[2] < 0):\n            return False\n        if index < len(witness):\n            if page[3] != \"CONTINUE\":\n                return False\n        elif page[3] not in (\"TERMINAL_D\", \"TERMINAL_E\", \"TERMINAL_EMPTY_CURSOR\"):\n            return False\n        total += page[2]\n    return total == row_count\n\n\nclass KisUSClientError(Exception):"),
        ("client","                    exchange_result_counts[exchange_code] = len(ex_output1)\n                \n                    # output2","                    exchange_result_counts[exchange_code] = len(ex_output1)\n                    # Generic legacy rows stay unchanged. A successful native\n                    # page with missing/non-list output cannot establish a\n                    # complete account or replace the last-good snapshot.\n                    if (\"native_balance_page_shapes\" in exchange_data\n                            and not _native_balance_page_shapes_verified(\n                                exchange_data[\"native_balance_page_shapes\"], len(ex_output1))):\n                        failed_exchanges[exchange_code] = \"BALANCE_PAGE_OUTPUT1_UNPROVEN\"\n                \n                    # output2"),
        ("client","        pagination_complete = False\n        \n        for page in range(1, max_pages + 1):","        pagination_complete = False\n        page_shapes = []\n        \n        for page in range(1, max_pages + 1):"),
        ("client","            # output1\n            page_output1 = result.get(\"output1\", [])","            # Capture actual successful response shape before legacy coercion.\n            original_output1 = result.get(\"output1\")\n            shape_ok = (type(original_output1) is list\n                        and all(type(row) is dict for row in original_output1))\n            original_count = len(original_output1) if type(original_output1) is list else None\n            # output1\n            page_output1 = result.get(\"output1\", [])"),
        ("client","            if tr_cont in {\"D\", \"E\"}:\n                pagination_complete = True","            if tr_cont in {\"D\", \"E\"}:\n                page_shapes.append((page, shape_ok, original_count, \"TERMINAL_\" + tr_cont))\n                pagination_complete = True"),
        ("client","                pagination_complete = True\n                logger.info(\n                    \"[US_BALANCE][EXCHANGE][PAGE_END] exchange=%s page=%d reason=empty_cursor rows=%d\",","                page_shapes.append((page, shape_ok, original_count, \"TERMINAL_EMPTY_CURSOR\"))\n                pagination_complete = True\n                logger.info(\n                    \"[US_BALANCE][EXCHANGE][PAGE_END] exchange=%s page=%d reason=empty_cursor rows=%d\","),
        ("client","            ctx_fk = next_fk\n            ctx_nk = next_nk\n\n            logger.debug(\n                \"[US_BALANCE][EXCHANGE][PAGE]","            page_shapes.append((page, shape_ok, original_count, \"CONTINUE\"))\n            ctx_fk = next_fk\n            ctx_nk = next_nk\n\n            logger.debug(\n                \"[US_BALANCE][EXCHANGE][PAGE]"),
        ("client","            \"output1\": all_output1,\n            \"output2\": output2,\n        }\n        return result_payload","            \"output1\": all_output1,\n            \"output2\": output2,\n            \"native_balance_page_shapes\": tuple(page_shapes),\n        }\n        return result_payload"),
        ("observer","        for venue in venues:\n            original = originals[venue]","        from trader.us.execution.kis_us_client import _native_balance_page_shapes_verified\n        for venue in venues:\n            original = originals[venue]"),
        ("observer","                    or counts[venue] != len(original[\"output1\"])):","                    or counts[venue] != len(original[\"output1\"])\n                    or not _native_balance_page_shapes_verified(\n                        original.get(\"native_balance_page_shapes\"), counts[venue])):"),
        ("observer","return {\"v\": 1, \"scope\": dict(scope)","return {\"v\": 2, \"scope\": dict(scope)"),
        ("observer","not isinstance(proof, dict) or proof.get(\"v\") != 1 or proof.get(\"scope\") != scope","not isinstance(proof, dict) or type(proof.get(\"v\")) is not int or proof[\"v\"] != 2 or proof.get(\"scope\") != scope"),
    ]
    for target,a,b in changes:
        if target!=key:continue
        assert s.count(a)==1
        s=s.replace(a,b)
    raw=s.encode();assert git_blob(raw)==new
    p.write_bytes(raw)
