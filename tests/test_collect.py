"""Offline pilot tests using the two verified archives."""
import json
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import collect


class PilotTests(unittest.TestCase):
    def test_units_and_invalid_values(self):
        for day, factor in zip(collect.DAYS, (1000, 1)):
            start = collect.midnight(day)
            row = [str(start // factor), "2", "3", "1", "2", "0",
                   str((start + collect.MINUTE) // factor - 1)] + ["0"] * 5
            self.assertEqual(collect.parse(row, start)[0], start)
            for index, bad in [(0, "1"), (2, "1"), (5, "-1"), (6, "0")]:
                corrupt = row.copy()
                corrupt[index] = bad
                with self.assertRaises(ValueError):
                    collect.parse(corrupt, start)

    @patch("archive.download", side_effect=AssertionError("network"))
    def test_restart_and_conflict(self, download):
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(
            collect, DB=Path(tmp) / "db", OUT=Path(tmp) / "out"
        ):
            collect.main()
            collect.main()
            with closing(sqlite3.connect(collect.DB)) as db:
                runs = db.execute("SELECT details FROM import_runs ORDER BY id")
                self.assertEqual([json.loads(r[0])["added"] for r in runs],
                                 [2880, 0])
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(),
                                 ("ok",))
                ts = collect.midnight(collect.DAYS[0])
                db.execute("UPDATE candles SET volume='1' WHERE open_time_utc=?",
                           (ts,))
                db.commit()
                with self.assertRaises(ValueError):
                    collect.main()
                self.assertEqual(db.execute("SELECT kind FROM data_issues").fetchall(),
                                 [("conflict",)])
                self.assertEqual(db.execute("SELECT volume FROM candles WHERE "
                                            "open_time_utc=?", (ts,)).fetchone(),
                                 ("1",))

    def test_missing_minute(self):
        with patch("collect.fetch") as fetch, patch("collect.ZipFile") as archive:
            from io import BytesIO
            fetch.return_value = (Path("empty.zip"), "hash")
            archive.return_value.__enter__.return_value.open.side_effect = [
                BytesIO(), BytesIO()]
            issues = collect.read_day(collect.DAYS[0], False)[3]
            self.assertEqual(len(issues), 1440)
            fetch.assert_called_with(collect.DAYS[0], True)
