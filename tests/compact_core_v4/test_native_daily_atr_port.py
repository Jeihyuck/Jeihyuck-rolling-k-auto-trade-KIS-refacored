"""Regression for dual-agent #530 on the independent V4 native input boundary.

Extract only the exact native pure functions/constants, so offline CI does
not import a broker, DB engine or the live PREP runner.
"""
import ast
from datetime import date,datetime,timedelta
from decimal import Decimal
import logging
import math
import os
from pathlib import Path
from typing import Any
import unittest

ROOT=Path(__file__).resolve().parents[2]

def load_native(path, names, namespace):
    source=ast.parse((ROOT/path).read_text(encoding="utf-8"))
    selected=[]
    for node in source.body:
        if isinstance(node,ast.FunctionDef) and node.name in names:
            selected.append(node)
        elif isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id in names for t in node.targets):
            selected.append(node)
    exec(compile(ast.Module(body=selected,type_ignores=[]),str(path),"exec"),namespace)
    return namespace

class NativeDailyATRPort(unittest.TestCase):
    def setUp(self):
        n=dict(Any=Any,Decimal=Decimal,math=math,date=date,datetime=datetime,os=os,logger=logging.getLogger(__name__))
        load_native("trader/us/dates.py",{"canonical_us_bar_date"},n)
        load_native("trader/us/db/price_daily_repo.py",{"normalize_us_price_symbol","_to_provider_row"},n)
        load_native("trader/us/data_provider.py",{"_safe_int","_safe_float","_get_first_valid","_daily_ohlc_price","normalize_daily_row","_CLOSE_KEYS","_OPEN_KEYS","_HIGH_KEYS","_LOW_KEYS","_VOLUME_KEYS","_VALUE_KEYS","_DATE_KEYS"},n)
        load_native("trader/us/universe_builder.py",{"_env_float","_compute_atr_pct"},n)
        self.n=n
        self.normalize=n["normalize_daily_row"]
        self.atr=n["_compute_atr_pct"]

    def rows(self):
        return [self.n["_to_provider_row"](dict(date=date(2026,12,23)-timedelta(days=14-i),
            open=Decimal("100.25")+i,high=Decimal("101.50")+i,low=Decimal("99.25")+i,
            close=Decimal("100.75")+i,volume=Decimal("1234567"),source="KIS_US_DAILY"),"V") for i in range(15)]

    def test_decimal_native_atr_not_zero(self):
        rows=self.rows()
        normalized=list(map(self.normalize,rows))
        for raw,row in zip(rows,normalized):
            for field in ("open","high","low","close"):
                self.assertEqual(float(raw[field]),row[field])
            self.assertEqual(1234567,row["volume"])
        self.assertEqual((round(2.25/114.75,4),"OK"),self.atr(normalized,"V",return_status=True))

    def test_invalid_not_fabricated(self):
        for invalid in (None,"","bad",0,-1,True,Decimal("NaN"),Decimal("Infinity"),float("nan"),"inf"):
            for field in ("open","high","low","close"):
                with self.subTest(field=field,invalid=str(invalid)):
                    self.assertIsNone(self.normalize({field:invalid})[field])
        for missing in ("high","low"):
            rows=self.rows()
            for row in rows: row[missing]=None
            self.assertEqual((None,"INSUFFICIENT_VALID_TR"),self.atr(list(map(self.normalize,rows)),"V",return_status=True))

    def test_existing_kis_strings_and_float_unchanged(self):
        for kind in (str,float):
            row=self.normalize(dict(xymd="20261223",clos=kind(101.25),open=kind(100.25),
                high=kind(102.50),low=kind(99.25),tvol="1,234"))
            self.assertEqual((100.25,102.50,99.25,101.25,1234),
                             tuple(row[k] for k in ("open","high","low","close","volume")))
