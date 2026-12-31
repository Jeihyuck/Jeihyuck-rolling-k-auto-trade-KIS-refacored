"""Read-only CI execution guard for exact existing fake-broker DA fixture only."""
import hashlib,os,sys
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
        if (not isinstance(argv,(list,tuple)) or len(argv)!=3 or argv[0]!=sys.executable
                or argv[1]!="-c" or not isinstance(argv[2],str)
                or hashlib.sha256(argv[2].encode()).hexdigest()!=os.getenv("S11_ALLOWED_PG_CHILD_SHA")):
            raise RuntimeError("Only exact existing isolated readback child permitted")
sys.addaudithook(check)
