import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class CleanerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "input"
        self.source.mkdir()
        self.dest = self.root / "out"
        self.batch = self.dest / "2026-10"
        self.write("ข้อมูลโครงการที่ทำสัญญา",
            "เลขที่โครงการ|ชื่อโครงการ|ประเภทหน่วยงานภาครัฐ|รหัสหน่วยงาน|ชื่อหน่วยงาน|รหัสหน่วยงานย่อย|ชื่อหน่วยงานย่อย|ตำบลของหน่วยงานย่อย|อำเภอของหน่วยงานย่อย|จังหวัดของหน่วยงานย่อย|วันที่ประกาศจัดซื้อจัดจ้าง|วงเงินงบประมาณ|ราคากลาง|วิธีการจัดซื้อจัดจ้าง|ประเภทการจัดซื้อจัดจ้าง|เลขประจำตัวผู้เสียภาษีอากรคู่สัญญา|ชื่อคู่สัญญา|มูลค่าสัญญา|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ|วันที่ลงนามในสัญญา|วันที่เริ่มต้น_สิ้นสุดสัญญา|ประเภทคู่สัญญา",
            "69000000001|งานถนน|รัฐ| 0030 |หน่วยงาน|003001|หน่วยย่อย|ตำบล|อำเภอ|จังหวัด||1000.50||e-bidding|งานจ้าง|0123456789012|บริษัท ก|450.00|00001|ส.1|01/10/2569|02/10/2569-03/10/2569|นิติบุคคล",
            "69000000001|งานถนน|รัฐ|0030|หน่วยงาน|003001|หน่วยย่อย|ตำบล|อำเภอ|จังหวัด||1000.50||e-bidding|งานจ้าง|0123456789012|บริษัท ก|450.00|00002|ส.2|01/10/2569|03/10/5569-04/10/5569|นิติบุคคล")
        self.write("ข้อมูลผู้เสนอราคาของโครงการที่ทำสัญญา",
            "เลขที่โครงการ|ลำดับที่|รายการพิจารณา|เลขประจำตัวผู้เสียภาษีผู้เสนอราคา|ชื่อผู้เสนอราคา|ราคาที่เสนอ|ประเภทผู้ค้า",
            "69000000001|1|รายการ A|0234567890123|บริษัท ข|390.00|นิติบุคคล",
            "69000000001|1|รายการ B|0234567890123|บริษัท ข|490.00|นิติบุคคล",
            "69000000002|1|รายการ A|0xx|ไม่เปิดเผย|390.00|บุคคลธรรมดา")
        self.write("ข้อมูลละติจูดลองติจูดโครงการก่อสร้าง",
            "เลขที่โครงการ|ประเภทพิกัด|ลำดับ|ละติจูด|ลองติจูด",
            "69000000001|จุด|1|100.5|13.5",
            "69000000001|จุด|2|13.8|100.8")
        self.write("ข้อมูลโครงการที่เสร็จสิ้นเรียบร้อยแล้ว",
            "เลขที่โครงการ|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ",
            "69000000001|00002|ส.2")

    def write(self, name, *lines):
        (self.source / (name + "_256910.csv")).write_text(
            "\n".join(lines) + "\n", encoding="utf-8-sig")

    def run_cli(self):
        return subprocess.run([
            sys.executable, "-m", "EGP.batch_file_pipeline.cleaner",
            "--input-dir", str(self.source), "--output-dir", str(self.dest),
            "--batch", "256910",
        ], capture_output=True, text=True, encoding="utf-8",
            env={**os.environ, "PYTHONIOENCODING": "utf-8"})

    def rows(self, name):
        with (self.batch / (name + ".csv")).open(encoding="utf-8", newline="") as stream:
            return list(csv.DictReader(stream))

    def test_four_sources_produce_clean_tables_and_handoffs(self):
        run = self.run_cli()
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(len(self.rows("projects")), 1)
        self.assertEqual([r["contract_control_id"] for r in self.rows("contracts")],
                         ["00001", "00002"])
        self.assertEqual(self.rows("contracts")[0]["contract_start_date"], "2026-10-02")
        self.assertEqual(self.rows("contracts")[1]["contract_start_date"], "")
        self.assertEqual(len(self.rows("bidders")), 3)
        self.assertEqual([r["latitude"] for r in self.rows("coordinates")], ["13.5", "13.8"])
        self.assertEqual(self.rows("completed_contracts")[0]["contract_control_id"], "00002")
        self.assertEqual(self.rows("jp_no"), [{"jp_no": "0123456789012"}, {"jp_no": "0234567890123"}])
        self.assertEqual(self.rows("dept_code"), [{"dept_code": "0030"}])
        manifest = json.loads((self.batch / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["batch_month"], "2026-10")
        self.assertEqual(manifest["coordinate_rows_swapped"], 1)
        self.assertIn("project_not_in_batch", {r["issue"] for r in self.rows("quality_issues")})

    def test_identical_rerun_and_changed_source_do_not_overwrite(self):
        run = self.run_cli()
        self.assertEqual(run.returncode, 0, run.stderr)
        manifest = self.batch / "manifest.json"
        previous = manifest.read_bytes()
        rerun = self.run_cli()
        self.assertEqual(rerun.returncode, 0, rerun.stderr)
        self.assertIn("already_complete", rerun.stdout)
        self.assertEqual(manifest.read_bytes(), previous)
        self.write("ข้อมูลโครงการที่เสร็จสิ้นเรียบร้อยแล้ว",
                   "เลขที่โครงการ|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ",
                   "69000000001|00001|ส.1")
        self.assertNotEqual(self.run_cli().returncode, 0)
        self.assertEqual(manifest.read_bytes(), previous)

    def test_missing_or_changed_schema_cannot_publish_a_batch(self):
        path = next(self.source.glob("*เสร็จสิ้น*.csv"))
        for invalid in ("invalid|schema", None):
            with self.subTest(invalid=invalid):
                if invalid:
                    path.write_text(invalid, encoding="utf-8")
                else:
                    path.unlink()
                run = self.run_cli()
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("completed_contracts", run.stderr)
                self.assertFalse(self.batch.exists())

    def test_department_handoff_preserves_real_alphanumeric_codes(self):
        path = next(p for p in self.source.glob("ข้อมูลโครงการที่ทำสัญญา_*.csv"))
        payload = path.read_text(encoding="utf-8-sig").replace("| 0030 |", "| S506 |")
        path.write_text(payload, encoding="utf-8")
        run = self.run_cli()
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(self.rows("dept_code"), [{"dept_code": "0030"}, {"dept_code": "S506"}])


if __name__ == "__main__":
    unittest.main()
