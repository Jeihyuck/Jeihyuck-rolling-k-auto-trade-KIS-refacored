"""Validation only: approved current base + immutable reviewed historical union.
Never merge a repository/operating branch. Incoming exact history and product
blob parity are verified for every detached worktree.
"""
import argparse,json,pathlib,subprocess

BASE="024862fdb3a163c448d7a8ad2bef0a1eb9453a81"
HISTORICAL_TREE="4a70771a674eaa5448456a3326a68d5aca13a588"
RETARGETS=("d616c92808510b22ad98763004697abef32ce31b","9c9a51493579352fae7fd695dd908cbbeec6323a","e7da212a2ec041441b3c299acda124739b1811d3")
ADMISSION="dcfa23b7c27aef5da686a45d924b90e64894047c"
SELECTOR="tests/compact_core_v4_db/run_isolated.py"
STALE_TEST="tests/compact_core_v4_db/test_us_stale_entry_retirement.py"
STALE_WORKFLOW=".github/workflows/compact-core-v4-us-stale-entry.yml"
ADMISSION_SOURCE="trader/compact_core_v4/us_prepared_roster.py"
ADMISSION_TEST="tests/compact_core_v4_db/test_owned_settled_us_holding.py"
CI_CAPS=("2675421f7081b05cf4f4341468b228c694c569ec","48d2d14a9823072c3d21ea762fe02df6b51f5670")
CI_PATH=".github/workflows/compact-core-v4-reservation-offline.yml"
SCOPE_DIAG="d355f90ed0ad1304586368ad3aa010bc712c8a5c"
SCOPE_TEST="tests/compact_core_v4_db/test_us_pb1_ready_hold_batch.py"
PHASE="ee2ab2138b0becd74c27729ac4be561d0e810455"
PHASE_BASE="f1254f18cd0c0022dce68e581af33474551b11ce"
PHASE_FILES=(".github/workflows/compact-core-v4-owned-phase-handoff-candidate.yml","tests/compact_core_v4_db/test_owned_phase_handoff_baseline.py","trader/compact_core_v4/owned_us_phase_handoff.py","trader/compact_core_v4/ws_reconnect_coordinator.py")
CLOSE="71d47daf8ea2bf83cbbf3ed0e4381127c300e694"
CLOSE_BASE="a5a03941cf6c87b892cbe333b740b14583dab6ba"
CLOSE_FILES=(".github/workflows/cc-v4-owned-close-zero-custody.yml","tests/compact_core_v4_db/test_owned_close_late_receipt_baseline.py","tests/compact_core_v4_db/test_owned_close_zero_custody.py","trader/compact_core_v4/balance_poll.py","trader/compact_core_v4/custody_refresh.py","trader/compact_core_v4/owned_close_zero_custody.py")

def git(root,*args,check=True):
    return subprocess.run(["git","-C",str(root),*args],text=True,stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,check=check)

def text(root,*args):return git(root,*args).stdout.strip()

def compare(root,a,b,paths):return git(root,"diff","--exit-code",a,b,"--",*paths,check=False).returncode==0

def assert_blob(root,path,pin):
    assert text(root,"rev-parse","HEAD:"+path)==text(root,"rev-parse",pin+":"+path),path

def run():
    ap=argparse.ArgumentParser();ap.add_argument("root");ap.add_argument("historical");ap.add_argument("report")
    args=ap.parse_args();root=pathlib.Path(args.root).resolve();historical=args.historical
    assert text(root,"branch","--show-current")=="" and text(root,"status","--porcelain")==""
    assert text(root,"rev-parse","HEAD")==BASE
    assert text(root,"rev-parse",historical+"^{tree}")==HISTORICAL_TREE
    log=[]
    for pin in (historical,*RETARGETS):
        r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
            "merge","--no-ff","--no-edit",pin,check=False)
        unresolved=text(root,"diff","--name-only","--diff-filter=U")
        log.append({"pin":pin,"raw_rc":r.returncode,"unresolved":unresolved,"raw_log":r.stdout})
        print("V4_CURRENT_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
        if r.returncode:
            assert pin==RETARGETS[-1] and unresolved==SELECTOR
            p=root/SELECTOR;body=p.read_text()
            marker=('<<<<<<< HEAD\n'
                    '    ("CC_V4_US_BUY_QUOTE_REPLAY","test_us_prepared_buy_quote.py"),\n'
                    '    ("CC_V4_US_BUY_RETIRE_REPLAY","test_us_prepared_buy_retirement.py"),\n'
                    '    ("CC_V4_READY_HOLD_REPLAY","test_us_pb1_ready_hold_batch.py"),\n'
                    '=======\n>>>>>>> '+pin+'\n')
            assert body.count(marker)==1 and body.count("<<<<<<< ")==1
            body=body.replace(marker,marker.split("<<<<<<< HEAD\n",1)[1].split("=======\n",1)[0],1)
            compile(body,str(p),"exec");p.write_text(body)
            git(root,"add","--",SELECTOR)
            git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid","commit","--no-edit")
            assert compare(root,historical,"HEAD",[SELECTOR])
    assert compare(root,historical,"HEAD",["trader","migrations"])
    delta=text(root,"diff","--name-only",historical,"HEAD").splitlines()
    assert set(delta)=={STALE_TEST,STALE_WORKFLOW},delta
    assert_blob(root,STALE_TEST,RETARGETS[-1]);assert_blob(root,STALE_WORKFLOW,RETARGETS[-1])
    retarget_tree=text(root,"rev-parse","HEAD^{tree}")
    assert retarget_tree=="b42895d31f0ed702186a4311ae7ed4dbea4a64ff",retarget_tree
    old=text(root,"rev-parse","HEAD")
    # Old #853 remains in immutable historical parent chain. Its one exact
    # descendant only classifies rolled-back 55P03 and adds actual tests.
    assert text(root,"rev-parse",ADMISSION+"^1")=="c9b2a1adaf44712d074f7719caebc27125c022dc"
    delta=text(root,"diff","--name-only",ADMISSION+"^1",ADMISSION).splitlines()
    assert set(delta)=={ADMISSION_SOURCE,ADMISSION_TEST},delta
    r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "merge","--no-ff","--no-edit",ADMISSION,check=False)
    log.append({"pin":ADMISSION,"raw_rc":r.returncode,"raw_log":r.stdout})
    print("V4_CURRENT_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
    assert r.returncode==0 and not text(root,"diff","--name-only","--diff-filter=U")
    assert set(text(root,"diff","--name-only",old,"HEAD").splitlines())=={ADMISSION_SOURCE,ADMISSION_TEST}
    assert_blob(root,ADMISSION_SOURCE,ADMISSION);assert_blob(root,ADMISSION_TEST,ADMISSION)
    prior_current=text(root,"rev-parse","HEAD^{tree}")
    assert prior_current=="e0d88e3116ff9fe552751e660b3eaa384dc3d69b",prior_current
    # Same host-only cap on independent retargets; both exact heads are
    # retained, second source merge introduces identical bytes (no delta).
    for pin,parent in zip(CI_CAPS,RETARGETS[:2]):
        assert text(root,"rev-parse",pin+"^1")==parent
        assert text(root,"diff","--name-only",pin+"^1",pin)==CI_PATH
    assert text(root,"rev-parse",CI_CAPS[0]+":"+CI_PATH)==text(root,"rev-parse",CI_CAPS[1]+":"+CI_PATH)
    assert text(root,"rev-parse",SCOPE_DIAG+"^1")=="bf9f434ac40adada188dac3fef325737ab837e8d"
    assert text(root,"diff","--name-only",SCOPE_DIAG+"^1",SCOPE_DIAG)==SCOPE_TEST
    for pin,delta,exact in ((CI_CAPS[0],{CI_PATH},CI_PATH),(CI_CAPS[1],set(),CI_PATH),(SCOPE_DIAG,{SCOPE_TEST},SCOPE_TEST)):
        old=text(root,"rev-parse","HEAD")
        r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
            "merge","--no-ff","--no-edit",pin,check=False)
        log.append({"pin":pin,"raw_rc":r.returncode,"raw_log":r.stdout})
        print("V4_CURRENT_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
        assert r.returncode==0 and not text(root,"diff","--name-only","--diff-filter=U")
        assert set(text(root,"diff","--name-only",old,"HEAD").splitlines())==delta
        assert_blob(root,exact,pin)
        assert compare(root,old,"HEAD",["trader","migrations"])
    assert text(root,"rev-parse","HEAD^{tree}")=="198bd99839f8df60a2adbb6f2972d52548449885"
    assert text(root,"rev-parse",PHASE+"^1")=="73bd353ed1472ad118e2147f90b2c80c6f867c4b"
    assert git(root,"merge-base","--is-ancestor",PHASE_BASE,PHASE,check=False).returncode==0
    assert text(root,"rev-parse",PHASE+"^{tree}")=="ab016035b6c08fa9798e421ca211c92540bce5ee"
    assert text(root,"rev-parse",PHASE_BASE+"^{tree}")=="d3a468fc7813d926c84adb4e0905727c842865d4"
    for parent in ("a5a03941cf6c87b892cbe333b740b14583dab6ba","23f069b9394dca2d09f2a7a877154c0269263fd4",
                   "01c230fb0c7c70cfb7163ce293def26abf458840","c9b2a1adaf44712d074f7719caebc27125c022dc"):
        assert git(root,"merge-base","--is-ancestor",parent,PHASE,check=False).returncode==0
        assert git(root,"merge-base","--is-ancestor",parent,"HEAD",check=False).returncode==0
    assert set(text(root,"diff","--name-only",PHASE_BASE,PHASE).splitlines())==set(PHASE_FILES)
    old=text(root,"rev-parse","HEAD")
    r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "merge","--no-ff","--no-edit",PHASE,check=False)
    log.append({"pin":PHASE,"raw_rc":r.returncode,"raw_log":r.stdout})
    print("V4_CURRENT_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
    if r.returncode:
        path="trader/compact_core_v4/isolated_us_session_driver.py"
        unresolved=text(root,"diff","--name-only","--diff-filter=U")
        assert unresolved==path
        stages=text(root,"ls-files","-u","--",path)
        assert stages.splitlines()==[
            "100644 0e90cf8ea62a9195ffafaea08b85181c3a7f8e39 1\t"+path,
            "100644 ea0b02af4dc3a982f24e89374c2beac552a73f8d 2\t"+path,
            "100644 a39864f371ac07d1e937a6512fcc675a617cd31a 3\t"+path]
        before=git(root,"show",":2:"+path).stdout
        incoming=git(root,"show",":3:"+path).stdout
        # #859's cumulative product delta does not edit this driver. Its
        # temporary dependency resolved the same workers with different
        # import, keyword-only argument, pure short-circuit validation,
        # and thread-start order. Preserve the exact previously integrated
        # driver bytes; verify no other differences before doing so.
        transformed=before
        pairs=(
            ("from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry\nfrom .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence\n",
             "from .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence\nfrom .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry\n"),
            ("                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None,\n                 kodex_terminal_cash_cadence=None):\n",
             "                 term, interval=.05, protection_workers=2,balance_cadence=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None,\n                 kodex_terminal_cash_cadence=None,minute_entry=None):\n"),
            ("                or minute_entry is not None and (type(minute_entry) is not IsolatedOwnedNativeMinuteEntry or minute_entry._rt is not rt)\n",""),
            ("                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5\n",
             "                or minute_entry is not None and (type(minute_entry) is not IsolatedOwnedNativeMinuteEntry or minute_entry._rt is not rt)\n                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5\n"),
            ('            if self._minute_entry is not None:\n                steps["entry"]=self._claim_entry\n                steps.update({f"minute:{i}":lambda:self._minute_entry.step(self) for i in range(self._minute_entry._workers)})\n            if self._terminal_cash_cadence is not None:\n                steps["native_terminal_cash"]=lambda:self._terminal_cash_cadence.step(self)\n',
             '            if self._terminal_cash_cadence is not None:\n                steps["native_terminal_cash"]=lambda:self._terminal_cash_cadence.step(self)\n            if self._minute_entry is not None:\n                steps["entry"]=self._claim_entry\n                steps.update({f"minute:{i}":lambda:self._minute_entry.step(self) for i in range(self._minute_entry._workers)})\n'))
        for a,b in pairs:
            assert transformed.count(a)==1
            transformed=transformed.replace(a,b,1)
        assert transformed==incoming
        p=root/path
        import re
        chunks=re.findall(r"(?ms)^<<<<<<< [^\n]*\n.*?^>>>>>>> [^\n]*\n",p.read_text())
        assert len(chunks)==5 and all(x.endswith(">>>>>>> "+PHASE+"\n") for x in chunks)
        compile(before,str(p),"exec")
        p.write_text(before)
        git(root,"add","--",path)
        git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid","commit","--no-edit")
        assert text(root,"rev-parse","HEAD:"+path)=="ea0b02af4dc3a982f24e89374c2beac552a73f8d"
        log[-1]["preserved_prior_driver_blob"]="ea0b02af4dc3a982f24e89374c2beac552a73f8d"
        print("V4_PHASE_DETACHED_EQUIVALENT_ORDER_RESOLUTION="+json.dumps(log[-1]),flush=True)
    assert not text(root,"diff","--name-only","--diff-filter=U")
    assert set(text(root,"diff","--name-only",old,"HEAD").splitlines())==set(PHASE_FILES)
    for path in PHASE_FILES:assert_blob(root,path,PHASE)
    assert git(root,"merge-base","--is-ancestor",CLOSE_BASE,CLOSE,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",CLOSE_BASE,"HEAD",check=False).returncode==0
    assert set(text(root,"diff","--name-only",CLOSE_BASE,CLOSE).splitlines())==set(CLOSE_FILES)
    old=text(root,"rev-parse","HEAD")
    r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "merge","--no-ff","--no-edit",CLOSE,check=False)
    log.append({"pin":CLOSE,"raw_rc":r.returncode,"raw_log":r.stdout})
    print("V4_CURRENT_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
    assert r.returncode==0 and not text(root,"diff","--name-only","--diff-filter=U")
    assert set(text(root,"diff","--name-only",old,"HEAD").splitlines())==set(CLOSE_FILES)
    for path in CLOSE_FILES:assert_blob(root,path,CLOSE)
    for pin in (BASE,historical,*RETARGETS,ADMISSION,*CI_CAPS,SCOPE_DIAG,PHASE,CLOSE):
        assert git(root,"merge-base","--is-ancestor",pin,"HEAD",check=False).returncode==0
    assert text(root,"status","--porcelain")==""
    # Retain the exact earlier 26-head proposed tree as an immutable
    # replay before checking the latest owner-approved #822 merge.
    previous=text(root,"rev-parse","HEAD")
    previous_tree=text(root,"rev-parse","HEAD^{tree}")
    assert previous_tree=="08f060d8638e0fbb9f863fb014c43de8eb32f782"
    latest="d232515e7375610fc4e94e9bcbdd788dbb818827"
    current_837="a42701a066f0a2d17f626b6dd301ec4bc893bf07"
    current_834="42f58bcfd65f8c5131b9700e57825d79c53a863a"
    assert git(root,"merge-base","--is-ancestor",CI_CAPS[1],latest,check=False).returncode==0
    assert text(root,"diff","--name-only",CI_CAPS[1],latest)==""
    assert git(root,"merge-base","--is-ancestor",latest,current_837,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",latest,current_834,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",CI_CAPS[0],current_837,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",RETARGETS[-1],current_834,check=False).returncode==0
    assert text(root,"rev-parse",current_834+"^1")=="87d9c6fb7fd7fe6cf613a8c0734e68f8c113c3fd"
    assert text(root,"diff","--name-only",current_834+"^1",current_834)==CI_PATH
    old_cap=git(root,"show",current_834+"^1:"+CI_PATH).stdout
    new_cap=git(root,"show",current_834+":"+CI_PATH).stdout
    assert old_cap.count("timeout-minutes: 15")==1 and old_cap.replace("timeout-minutes: 15","timeout-minutes: 20",1)==new_cap
    git(root,"switch","--detach",latest)
    for pin,delta in ((previous,None),(current_837,set()),(current_834,{CI_PATH})):
        prior=text(root,"rev-parse","HEAD")
        r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
            "merge","--no-ff","--no-edit",pin,check=False)
        log.append({"pin":pin,"raw_rc":r.returncode,"raw_log":r.stdout})
        print("V4_LATEST_BASE_RAW_STEP="+json.dumps(log[-1]),flush=True)
        assert r.returncode==0 and not text(root,"diff","--name-only","--diff-filter=U")
        if pin==previous:assert text(root,"rev-parse","HEAD^{tree}")==previous_tree
        else:assert set(text(root,"diff","--name-only",prior,"HEAD").splitlines())==delta
        assert compare(root,previous,"HEAD",["trader","migrations"])
    assert_blob(root,CI_PATH,current_834)
    for pin in (latest,previous,current_837,current_834):
        assert git(root,"merge-base","--is-ancestor",pin,"HEAD",check=False).returncode==0
    assert text(root,"status","--porcelain")==""
    # Exact current #845 source update after independently proven
    # shared-term/custody safety and original concurrent CLOSE gate.
    kr_prior="b58ada3c3dc29b6f689017cf06669c72080b1a62"
    kr_latest="3b34b90aaae2e6a674f4abe4c1109ba1cd338229"
    kr_files=["trader/compact_core_v4/durable_decision_inbox.py","trader/compact_core_v4/kr_native_hold_health.py","trader/compact_core_v4/decision_reservation_handoff.py","tests/compact_core_v4_db/test_kr_hold_lock_contention.py",".github/workflows/compact-core-v4-kr-native-hold-health.yml"]
    assert git(root,"merge-base","--is-ancestor",kr_prior,kr_latest,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",kr_prior,"HEAD",check=False).returncode==0
    assert set(text(root,"diff","--name-only",kr_prior,kr_latest).splitlines())==set(kr_files)
    pre_kr=text(root,"rev-parse","HEAD")
    pre_kr_tree=text(root,"rev-parse","HEAD^{tree}")
    assert pre_kr_tree=="7f491b579bdc96d0ba1d0a8ce707bbd9213fc798"
    # Independently derive the expected tree by applying the exact reviewed
    # candidate patch to the current detached tree, never referencing a
    # temporary integration parent or rewriting any product source.
    import tempfile
    with tempfile.TemporaryDirectory(prefix="exact-kr-patch-") as tmp:
        other=pathlib.Path(tmp)/"expected"
        git(root,"worktree","add","--detach",str(other),pre_kr)
        try:
            patch=git(root,"diff","--binary","--full-index",kr_prior,kr_latest).stdout
            p=pathlib.Path(tmp)/"exact.patch";p.write_text(patch)
            git(other,"apply","--check",str(p))
            git(other,"apply","--index",str(p))
            expected_kr_tree=text(other,"write-tree")
        finally:
            git(root,"worktree","remove","--force",str(other))
    result=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "merge","--no-ff","--no-edit",kr_latest,check=False)
    log.append({"pin":kr_latest,"raw_rc":result.returncode,"raw_log":result.stdout})
    print("V4_LATEST_KR_HOLD_RAW_STEP="+json.dumps(log[-1]),flush=True)
    assert result.returncode==0 and not text(root,"diff","--name-only","--diff-filter=U")
    assert text(root,"rev-parse","HEAD^{tree}")==expected_kr_tree
    assert set(text(root,"diff","--name-only",pre_kr,"HEAD").splitlines())==set(kr_files)
    assert git(root,"merge-base","--is-ancestor",kr_latest,"HEAD",check=False).returncode==0
    assert text(root,"status","--porcelain")==""
    # Exact #862 dependent Draft source; its temporary composite BASE is
    # never a merge target. Check its own eight-file delta only.
    close_controller_base="b64cdd2798093b82fb491d0134065ace86e8c59e"
    close_controller="0c4b5df61c24022144654ad648a15476dac48331"
    close_controller_files=[".github/workflows/cc-v4-owned-automatic-close-controller.yml","tests/compact_core_v4_db/owned_close_controller_fixture.py","tests/compact_core_v4_db/test_owned_close_controller.py","trader/compact_core_v4/boundary_recovery.py","trader/compact_core_v4/cancel_recovery.py","trader/compact_core_v4/isolated_us_session_driver.py","trader/compact_core_v4/owned_close_controller.py","trader/compact_core_v4/us_sell_cash_refresh.py"]
    assert git(root,"merge-base","--is-ancestor",CLOSE,close_controller_base,check=False).returncode==0
    assert git(root,"merge-base","--is-ancestor",close_controller_base,close_controller,check=False).returncode==0
    assert text(root,"diff","--name-only",close_controller,"ccaa0ce560830b36709066674f49da2d9637d854")==""
    assert set(text(root,"diff","--name-only",close_controller_base,close_controller).splitlines())==set(close_controller_files)
    for path in kr_files:assert text(root,"rev-parse",close_controller_base+":"+path)==text(root,"rev-parse",kr_latest+":"+path)
    pre_controller=text(root,"rev-parse","HEAD")
    pre_controller_tree=text(root,"rev-parse","HEAD^{tree}")
    assert pre_controller_tree=="14e6720999ee5cc2dce39ed82c36decf04dc426c"
    driver="trader/compact_core_v4/isolated_us_session_driver.py"
    old_line="        self._coordinator=coordinator;self._driver_token=None\n"
    new_line="        self._coordinator=coordinator;self._driver_token=None;self._close_controller_owner=None\n"
    old_driver=git(root,"show",close_controller_base+":"+driver).stdout
    new_driver=git(root,"show",close_controller+":"+driver).stdout
    prior_driver=git(root,"show",pre_controller+":"+driver).stdout
    # Candidate #862 changes exactly one constructor field. Prior composed
    # driver includes all independently owned workers in a different order.
    # Preserve all those bytes; install ONLY the original one-line change.
    assert old_driver.count(old_line)==prior_driver.count(old_line)==1
    assert new_driver==old_driver.replace(old_line,new_line,1)
    assert text(root,"rev-parse",pre_controller+":"+driver)=="ea0b02af4dc3a982f24e89374c2beac552a73f8d"
    proposed_driver=prior_driver.replace(old_line,new_line,1)
    compile(proposed_driver,driver,"exec")
    with tempfile.TemporaryDirectory(prefix="exact-owned-close-patch-") as tmp:
        other=pathlib.Path(tmp)/"expected"
        git(root,"worktree","add","--detach",str(other),pre_controller)
        try:
            patch=git(root,"diff","--binary","--full-index",close_controller_base,close_controller,
                "--",*(p for p in close_controller_files if p!=driver)).stdout
            patch_path=pathlib.Path(tmp)/"exact.patch";patch_path.write_text(patch)
            check=git(other,"apply","--check",str(patch_path),check=False)
            print("V4_OWNED_CLOSE_NON_DRIVER_PATCH",check.returncode,check.stdout,flush=True)
            assert check.returncode==0
            git(other,"apply","--index",str(patch_path))
            (other/driver).write_text(proposed_driver)
            git(other,"add","--",driver)
            expected_controller_tree=text(other,"write-tree")
        finally:
            git(root,"worktree","remove","--force",str(other))
    result=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "merge","--no-ff","--no-edit",close_controller,check=False)
    log.append({"pin":close_controller,"raw_rc":result.returncode,"raw_log":result.stdout})
    print("V4_LATEST_OWNED_CLOSE_RAW_STEP="+json.dumps(log[-1]),flush=True)
    if result.returncode:
        assert text(root,"diff","--name-only","--diff-filter=U")==driver
        stages=text(root,"ls-files","-u","--",driver)
        expected_stages=["100644 "+text(root,"rev-parse",CLOSE+":"+driver)+" 1\t"+driver,
            "100644 "+text(root,"rev-parse",pre_controller+":"+driver)+" 2\t"+driver,
            "100644 "+text(root,"rev-parse",close_controller+":"+driver)+" 3\t"+driver]
        assert stages.splitlines()==expected_stages
        assert git(root,"show",":2:"+driver).stdout==prior_driver and git(root,"show",":3:"+driver).stdout==new_driver
        (root/driver).write_text(proposed_driver)
        git(root,"add","--",driver)
        git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid","-c","commit.gpgsign=false","commit","--no-edit")
        log[-1]["exact_constructor_only_resolution"]=True
    assert not text(root,"diff","--name-only","--diff-filter=U")
    assert text(root,"rev-parse","HEAD^{tree}")==expected_controller_tree=="69e5628fe45cf443c746ca440a638a226be782c6"
    assert set(text(root,"diff","--name-only",pre_controller,"HEAD").splitlines())==set(close_controller_files)
    assert git(root,"merge-base","--is-ancestor",close_controller,"HEAD",check=False).returncode==0
    assert text(root,"status","--porcelain")==""
    latest_product_delta=text(root,"diff","--name-only",historical,"HEAD","--","trader","migrations").splitlines()
    expected_product=set([ADMISSION_SOURCE,*PHASE_FILES[2:],*CLOSE_FILES[3:],
        *(p for p in kr_files if p.startswith("trader/")),
        *(p for p in close_controller_files if p.startswith("trader/"))])
    assert set(latest_product_delta)==expected_product
    report={"historical_tree":HISTORICAL_TREE,"historical_head":historical,"approved_base":BASE,
        "retargets":RETARGETS,"retarget_tree":retarget_tree,"admission":ADMISSION,
        "prior_current_tree":prior_current,"ci_caps":CI_CAPS,"scope_diag":SCOPE_DIAG,"phase":PHASE,"phase_base":PHASE_BASE,"close":CLOSE,"close_base":CLOSE_BASE,
        "current_tree":text(root,"rev-parse","HEAD^{tree}"),"current_head":text(root,"rev-parse","HEAD"),
        "previous_proposed_tree":previous_tree,"latest_approved_base":latest,"latest_retarget_837":current_837,"latest_retarget_834":current_834,"kr_hold_latest":kr_latest,"kr_hold_prior":kr_prior,"pre_kr_tree":pre_kr_tree,"expected_kr_tree":expected_kr_tree,"close_controller":close_controller,"close_controller_base":close_controller_base,"pre_controller_tree":pre_controller_tree,"expected_controller_tree":expected_controller_tree,"latest_production_delta_from_historical":latest_product_delta,"raw_steps":log,"production_delta_from_historical":[ADMISSION_SOURCE,*PHASE_FILES[2:],*CLOSE_FILES[3:]],"test_delta_from_historical":[STALE_TEST,STALE_WORKFLOW,ADMISSION_TEST,CI_PATH,SCOPE_TEST,*PHASE_FILES[:2],*CLOSE_FILES[:3]]}
    pathlib.Path(args.report).write_text(json.dumps(report,indent=2))
    print("V4_CURRENT_BASE_UNION="+json.dumps(report),flush=True)

if __name__=="__main__":run()
