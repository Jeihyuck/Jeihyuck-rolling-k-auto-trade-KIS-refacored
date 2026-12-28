"""Exact old PB1 pretrade no-send proof preview and separately approved repair."""
import argparse
import json
import os
from urllib.parse import urlsplit

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--order-id",required=True)
    p.add_argument("--archive",required=True)
    p.add_argument("--member",required=True)
    p.add_argument("--approved-preview-sha256",default=None,
                   help="Exact preview digest; only after explicit operator approval")
    a=p.parse_args(argv)
    required={"KIS_ENV":"practice","STRATEGY_ENV":"practice","PB1_SESSION":"close",
              "WSL_RUN_SESSION":"close","WSL_RUN_MARKET":"KR","NO_TRADE":"1","DISABLE_REAL_TRADING":"1"}
    if any(os.getenv(k)!=v for k,v in required.items()):
        print("PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED");return 3
    from settings import API_BASE_URL,KIS_ENV
    url=urlsplit(str(API_BASE_URL))
    if KIS_ENV!="practice" or url.scheme!="https" or url.hostname!="openapivts.koreainvestment.com":
        print("EFFECTIVE_KIS_PRACTICE_ENDPOINT_REQUIRED");return 3
    from trader.db.engine import get_engine
    from trader.kis_wrapper import KisAPI
    from trader.kr.historical_pretrade_sell_repair import recover_historical_pretrade_sell
    engine=get_engine()
    try:
        result=recover_historical_pretrade_sell(engine=engine,kis=KisAPI(kis_env="practice"),
            order_id=a.order_id,archive_path=a.archive,member=a.member,
            approved_preview_sha256=a.approved_preview_sha256)
        print(json.dumps(result,ensure_ascii=False,sort_keys=True))
        return 0
    except Exception as e:
        print(json.dumps({"state":"BLOCKED_NO_UNPROVEN_RELEASE","error_type":type(e).__name__,
                          "reason":str(e) if isinstance(e,ValueError) else "SOURCE_UNAVAILABLE"}))
        return 2
    finally:engine.dispose()

if __name__=="__main__":raise SystemExit(main())
