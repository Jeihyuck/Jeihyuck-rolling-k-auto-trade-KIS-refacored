import pathlib,subprocess
p=pathlib.Path("tests/compact_core_v4_db/test_owned_native_balance_cadence.py")
body=p.read_text()
exact=subprocess.check_output(["git","show","f33b020b858d3591581a82a446cd402a8117a198:"+str(p)],text=True)
assert body==exact,"unexpected cadence fixture divergence"
old='        target=self.healthy[1];self.send(target,False)\n'
new=("        target=self.healthy[1]\n"
     "        if market==\"US\":\n"
     "            from unittest.mock import patch\n"
     "            original=self.driver._claim\n"
     "            with patch.object(self.driver,\"_claim\",side_effect=lambda lane:\n"
     "                    \"FIXTURE_ORDINARY_PB1_PAUSED\" if lane is Lane.PB1_PROTECTION else original(lane)):\n"
     "                self.send(target,False)\n"
     "        else:self.send(target,False)\n")
assert body.count(old)==1;body=body.replace(old,new,1)
anchor='                old=db.execute(sa.select(e).where(e.c.symbol==target,e.c.state=="CLAIMED")).mappings().one()'
assert body.count(anchor)==1
body=body.replace(anchor,'''                actual=db.execute(sa.select(e).where(e.c.symbol==target,e.c.urgent_hard.is_(True))).mappings().one()
                self.assertEqual(("NO_ORDER","US_NATIVE_HARD_STOP_EXPIRED_BALANCE_NO_RESERVATION",None,None),
                    (actual["state"],actual["no_order_reason"],actual["token"],actual["term"]))
                self.assertIsNone(db.execute(sa.select(self.g.reservations.c.attempt_id)
                    .where(self.g.reservations.c.symbol==target)).scalar_one_or_none())
                self.assertEqual(2,len(self.h.fake.requests))
                print("RAW_CADENCE_ACTUAL_URGENT_RETIRED",dict(state=actual["state"],reason=actual["no_order_reason"],
                    no_token=True,no_term=True,no_reservation=True,stale_fake=0),flush=True)
'''+anchor,1)
p=p.with_name("test_legacy_raw_cadence_old_row.py")
compile(body,str(p),"exec");p.write_text(body)
