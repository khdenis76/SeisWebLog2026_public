"""Run: python -m unittest rov.reports.battery_report_checks"""
from datetime import datetime,timedelta,timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import sqlite3
import unittest
from ..battery_report_config import load,save,ConfigConflict
from .battery_report import (classify,config,parse_epoch,parse_time,make_snapshot,read_project,
    summary,distribution,activation_distribution,activation_audit,risk,ReportError,
    endurance_color,endurance_bin,present_types,ENDURANCE_COLORS,ENDURANCE_LABELS)
UTC=timezone.utc
NOW=datetime(2026,9,15,12,tzinfo=UTC)

def row(ru="123 297080001",au="",start=None,deploy=None,**kw):
    return dict(Line=1337,Station=1001,Status="Deployed",RemoteUnit=ru,AUQRCode=au,
                StartTimeEpoch=int(start.timestamp()*1e6) if start else None,
                DeployTimeUTC=deploy.isoformat() if deploy else None,ActualX=770000,ActualY=3000000,**kw)

class BatteryReportTests(unittest.TestCase):
    def test_types_normalized_and_original(self):
        c=config()
        for ru,au,expected in [
            ("297080001/123","","ZXPLR"),("123 297080001","","ZXPLR"),
            ("20125/55","","OBX2-125"),("55 20125","","OBX2-125"),
            ("268620004/77","","Z700"),("77 268620004","","Z700"),
            ("123 3","AU100","MASS"),("","","Unknown")]:
            self.assertEqual(classify(ru,au,c)[0],expected)
        self.assertIn("V5 default",classify("77 9999","",c)[1])
        self.assertEqual(classify("77 9999","",config({"legacy_zxplr":False}))[0],"Unknown")
    def test_epoch_units(self):
        v=int(NOW.timestamp())
        for f in (1,1000,1_000_000,1_000_000_000):
            self.assertEqual(parse_epoch(v*f),NOW)
        self.assertIsNone(parse_epoch(-1));self.assertIsNone(parse_epoch(0))
        self.assertEqual(parse_time("09/15/2026 12:00:00.000000"),NOW)
        self.assertEqual(parse_time("2026-09-15T14:00:00+02:00"),NOW)
    def test_runtime_and_buffers(self):
        entries=[
            row(start=NOW-timedelta(days=130)),
            row("123 3","AU-1",deploy=NOW-timedelta(days=120)),
            row("55 20125",deploy=NOW-timedelta(days=124)),
            row("77 268620004",start=NOW-timedelta(days=70)),
        ]
        r=make_snapshot(entries,{"mass_buffer":2,"obx_buffer":-3},as_of=NOW)
        by={n["kind"]:n for n in r["nodes"]}
        self.assertEqual(by["ZXPLR"]["days"],5)
        self.assertEqual(query(by,"MASS"),(12,"Warning"))
        self.assertEqual(query(by,"OBX2-125"),(-2,"Expired"))
        self.assertEqual(query(by,"Z700"),(-10,"Expired"))
        self.assertEqual(summary(r)["total"],4)
        self.assertEqual(sum(sum(distribution(r,t)[1]) for t in ("ZXPLR","MASS","Z700","OBX2-125")),4)
        self.assertEqual(sum(activation_distribution(r)[1]),4)
        self.assertEqual(len(activation_audit(r)),15)
        # Valid real activation timestamp wins regardless of fallback buffer.
        rr=make_snapshot([row("79 3","AU-2",start=NOW-timedelta(days=120))],{"mass_buffer":2},as_of=NOW)
        self.assertEqual(rr["nodes"][0]["days"],10)
    def test_fixed_endurance_scale_and_present_models(self):
        vals=[-2,0,.001,10,10.001,120,120.001,130,130.001,None]
        self.assertEqual([endurance_bin(v) for v in vals],[0,0,1,1,2,12,13,13,14,15])
        self.assertEqual(endurance_color(-2),endurance_color(0))
        self.assertNotEqual(endurance_color(-2),endurance_color(.01))
        self.assertEqual(endurance_color(131),endurance_color(130))
        r=make_snapshot([row("79 3","AU-2",deploy=NOW-timedelta(days=120))],as_of=NOW)
        self.assertEqual(present_types(r),("MASS",))
        self.assertEqual([entry["kind"] for entry in summary(r)["types"]],["MASS"])
        self.assertEqual(summary(make_snapshot([],as_of=NOW))["types"],[])
        self.assertEqual(distribution(r,"MASS")[0],list(ENDURANCE_LABELS))
        self.assertEqual(sum(distribution(r,"MASS")[1]),1)
        self.assertEqual(sum(distribution(r,"Z700")[1]),0)
    def test_mass_dsr_timestamp(self):
        r=make_snapshot([row("79 3","AU-2",deploy=NOW-timedelta(days=110),TimeStamp=(NOW-timedelta(days=120)).isoformat())],as_of=NOW)
        self.assertEqual(r["nodes"][0]["days"],10)
    def test_exclusions_and_data_quality(self):
        r1=row(start=NOW-timedelta(days=1))
        conflict=row("88 268620004",start=NOW-timedelta(days=1),TimeStamp1=NOW.isoformat())
        dup=row("55 297080001",start=NOW-timedelta(days=3))
        dup2=dict(dup,Station=1002)
        missing=dict(row("66 297080001"),ActualX=None)
        unimported=dict(row(),Status=None,TimeStamp=NOW.isoformat())
        r=make_snapshot([r1,conflict,dup,dup2,missing,unimported],as_of=NOW)
        self.assertEqual((r["conflicts"],r["duplicates"],r["missing_sm"]),(1,2,1))
        self.assertEqual(summary(r)["total"],2)
        self.assertEqual(summary(r)["mapped"],1)
        self.assertEqual(summary(r)["known"],1)
        self.assertTrue(any("Missing valid start" in x["issue"] for x in r["issues"]))
    def test_delayed_and_future(self):
        r=make_snapshot([row("9 3","AU-3",deploy=NOW-timedelta(days=1))],{"mass_buffer":2},as_of=NOW)
        n=r["nodes"][0];self.assertEqual(n["age"],0);self.assertEqual(n["days"],131)
        self.assertEqual(distribution(r,"MASS")[1][-2],1)
        rr=make_snapshot([row(start=NOW+timedelta(days=1))],as_of=NOW)
        self.assertIsNone(rr["nodes"][0]["days"])
    def test_validation(self):
        for invalid in ({"obx_buffer":1},{"caps":{"MASS":0}},{"critical":20,"warning":10},{"ranges":{"Z700":"abc"}},{"ranges":{"Z700":"20125"}}):
            with self.assertRaises(ReportError):config(invalid)
    def test_custom_model_masks_and_ambiguity(self):
        models=[{"name":"NEW-100","part_mask":"98####","cap":90,"buffer":-2,"marker":"hex"},
                {"name":"QR-A","au_mask":"AU98*","cap":75,"start_mode":"start_only"}]
        c=config({"models":models})
        self.assertEqual(classify("123 981234","",c),("NEW-100","Custom model mask"))
        self.assertEqual(classify("981234/123","",c)[0],"NEW-100")
        self.assertEqual(classify("1 3","AU98XYZ",c)[0],"QR-A")
        self.assertIn("Ambiguous",classify("123 981234","AU98XYZ",c)[1])
        r=make_snapshot([row("123 981234",deploy=NOW-timedelta(days=10))],c,as_of=NOW)
        self.assertEqual(r["nodes"][0]["days"],78)
        self.assertEqual([entry["kind"] for entry in summary(r)["types"]],["NEW-100"])
        self.assertEqual(sum(distribution(r,"NEW-100")[1]),1)
        self.assertEqual(r["nodes"][0]["marker"],"hex")
        with self.assertRaises(ReportError):config({"models":[{"name":"MASS","remote_mask":"*"}]})
    def test_project_model_json(self):
        with TemporaryDirectory() as directory:
            p=Path(directory)/"project.sqlite3";p.touch()
            self.assertEqual(load(p)["revision"],0)
            cfg={"models":[{"name":"NEW-100","remote_mask":"98*/*","cap":90}]}
            v=save(p,cfg,0)
            self.assertEqual(v["revision"],1)
            self.assertEqual(load(p)["config"]["models"][0]["name"],"NEW-100")
            self.assertTrue((p.parent/"node_battery_models.json").is_file())
            with self.assertRaises(ConfigConflict):save(p,cfg,0)
    def test_read_only_exact_project_schema(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)/"project.sqlite3"
            schema=Path(__file__).resolve().parents[2]/"core/newproject.sql"
            with sqlite3.connect(p) as conn:
                conn.executescript(schema.read_text(encoding="utf-8"))
                conn.executemany("INSERT INTO RPPreplot (Line,Point,X,Y) VALUES (?,?,?,?)",[
                    (1337,1001,770000,3000000),(1337,1002,770050,3000000),
                    (1337,1003,0,0),(1337,1004,None,3000000),(1337,1005,770050,3000000)])
                conn.execute('INSERT INTO DSR (Line,Station,NODE_HEX_ID,RemoteUnit,Status,StartTimeEpoch,ActualX,ActualY) VALUES (1337,1001,1,?,?,?,?,?)',
                             ("55 297080001","Deployed",int((NOW-timedelta(days=30)).timestamp()),770000,3000000))
            before=hashlib.sha256(p.read_bytes()).hexdigest()
            r=read_project(p,"Test",as_of=NOW)
            self.assertEqual(r["nodes"][0]["days"],105)
            self.assertEqual(r["preplot"],[(770000.0,3000000.0),(770050.0,3000000.0)])
            self.assertEqual(r["meta"]["preplot_source"],"Project receiver preplot (RPPreplot)")
            self.assertEqual(before,hashlib.sha256(p.read_bytes()).hexdigest())

def query(by,k):
    return by[k]["days"],by[k]["risk"]

if __name__=="__main__": unittest.main()
