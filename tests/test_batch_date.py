import csv
from datetime import date
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


class BatchDateTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cwd = Path(tmp.name)
        self.output = self.cwd / "data-generator/output"
        self.output.mkdir(parents=True)
        for name in ("customers.csv", "products.csv"):
            shutil.copy(ROOT / "data-generator/output" / name, self.output)

    def generate(self, *args):
        return subprocess.run(
            [sys.executable, ROOT / "data-generator/generate_daily_batch.py", *args],
            cwd=self.cwd, capture_output=True, text=True,
        )

    def test_backfill(self):
        day = "2024-02-29"
        result = self.generate("--date", day)
        self.assertEqual(result.returncode, 0, result.stderr)
        for table, field, count in (("orders", "order_date", 150),
                                    ("inventory", "snapshot_date", 200)):
            with (self.output / f"{table}_{day}.csv").open() as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), count)
            self.assertEqual({row[field] for row in rows}, {day})
            if table == "orders":
                self.assertTrue(all(row["order_id"].startswith("20240229-") for row in rows))

    def test_default_today(self):
        today = date.today()
        result = self.generate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.output / f"orders_{today}.csv").exists())

    def test_invalid_dates(self):
        for value in ("2025-02-29", "20240229"):
            self.assertEqual(self.generate("--date", value).returncode, 2)
        self.assertEqual(len(list(self.output.glob("*.csv"))), 2)

    @patch.dict("os.environ", MINIO_ROOT_USER="test", MINIO_ROOT_PASSWORD="test")
    @patch("minio.Minio")
    def test_missing_input_fails_upload(self, client):
        loader = runpy.run_path(str(ROOT / "ingestion/batch-loader/load_to_minio.py"))
        load = loader["load_daily_data"]
        with patch.dict(load.__globals__, OUTPUT_DIR=str(self.output)):
            with self.assertRaisesRegex(SystemExit, "2024-02-29"):
                load("2024-02-29")
        client.return_value.fput_object.assert_not_called()
