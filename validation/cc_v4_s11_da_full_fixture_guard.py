"""Read-only CI execution guard for exact existing fake-broker DA fixture only."""
import hashlib,os,sys
from urllib.parse import urlsplit
def check(event,args):
    if event in {"socket.connect","socket.connect_ex"}:
        addr=args[1]
        if not (isinstance(addr,tuple) and addr[:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only isolated local PG")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:
        raise RuntimeError("External DNS prohibited")
    if event in {"socket.sendto","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("External process/transport prohibited")
    if event=="subprocess.Popen":
        executable,argv,cwd,env=args
        url=urlsplit((env or {}).get("US353_PG_TEST_URL",""))
        if (os.path.realpath(os.fsdecode(executable))!=os.path.realpath(sys.executable)
                or url.scheme!="postgresql+psycopg" or url.hostname!="127.0.0.1" or url.port!=5432
                or url.path!="/us_ci_amgn_original_buy_proof" or url.username!="postgres"
                or url.query or url.fragment
                or (env or {}).get("PYTHONPATH")!=os.environ.get("PYTHONPATH")
                or (env or {}).get("S11_ALLOWED_PG_CHILD_SHA")!=os.environ.get("S11_ALLOWED_PG_CHILD_SHA")
                or (env or {}).get("DISABLE_REAL_TRADING")!="1"):
            raise RuntimeError("Only exact isolated PG readback identity permitted")
        if (not isinstance(argv,(list,tuple)) or len(argv)!=3 or argv[0]!=sys.executable
                or argv[1]!="-c" or not isinstance(argv[2],str)
                or hashlib.sha256(argv[2].encode()).hexdigest()!=os.getenv("S11_ALLOWED_PG_CHILD_SHA")):
            raise RuntimeError("Only exact existing isolated readback child permitted")
sys.addaudithook(check)
