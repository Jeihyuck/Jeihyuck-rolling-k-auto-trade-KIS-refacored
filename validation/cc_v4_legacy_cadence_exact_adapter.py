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
old=("        # Cadence owns freshness, not unrelated advisory lifecycle. KR can\n"
     "        # re-evaluate the same symbol. US has a separately reproduced old\n"
     "        # urgent CLAIMED pre-reservation stale-custody gap; keep that symbol\n"
     "        # explicitly fenced here and verify another fresh-sourced symbol.\n"
     "        urgent_gap=False\n"
     "        if market==\"US\":\n"
     "            e=self.rt._inbox.events\n"
     "            with self.engine.connect() as db:\n"
     "                old=db.execute(sa.select(e).where(e.c.symbol==target,e.c.state==\"CLAIMED\")).mappings().one()\n"
     "                self.assertIs(type(old[\"urgent_hard\"]),bool);self.assertIsNotNone(old[\"token\"])\n"
     "                urgent_gap=old[\"urgent_hard\"]\n"
     "                self.assertIsNone(db.execute(sa.select(self.g.reservations.c.attempt_id)\n"
     "                    .where(self.g.reservations.c.symbol==target)).scalar_one_or_none())\n"
     "            target=self.healthy[0]\n")
new=("        urgent_gap=False;exact_urgent_retired=False\n"
     "        if market==\"US\":\n"
     "            e=self.rt._inbox.events\n"
     "            with self.engine.connect() as db:\n"
     "                old=db.execute(sa.select(e).where(e.c.symbol==target,e.c.urgent_hard.is_(True))).mappings().one()\n"
     "                self.assertEqual((\"NO_ORDER\",\"US_NATIVE_HARD_STOP_EXPIRED_BALANCE_NO_RESERVATION\",None,None),\n"
     "                    (old[\"state\"],old[\"no_order_reason\"],old[\"token\"],old[\"term\"]))\n"
     "                self.assertIsNone(db.execute(sa.select(self.g.reservations.c.attempt_id)\n"
     "                    .where(self.g.reservations.c.symbol==target)).scalar_one_or_none())\n"
     "            exact_urgent_retired=True\n")
assert body.count(old)==1;body=body.replace(old,new,1)
old="            US_same_symbol_urgent_gap=urgent_gap),flush=True)"
new="            US_same_symbol_urgent_gap=urgent_gap,US_exact_stale_urgent_retired=exact_urgent_retired),flush=True)"
assert body.count(old)==1;body=body.replace(old,new,1)
compile(body,str(p),"exec");p.write_text(body)
