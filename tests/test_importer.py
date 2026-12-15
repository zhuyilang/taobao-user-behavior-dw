import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "importer"))

from validator import (  # noqa: E402
    build_csv_from_records,
    parse_event_timestamp,
    sanitize_filename,
    validate_csv_content,
)


class ImporterValidatorTests(unittest.TestCase):
    def test_sanitize_filename_removes_unsafe_chars_and_adds_csv(self):
        self.assertEqual(sanitize_filename("../../evil file!.txt"), "evil_file_.txt.csv")
        self.assertEqual(sanitize_filename("batch_01.csv"), "batch_01.csv")

    def test_parse_event_timestamp_accepts_unix_and_shanghai_datetime(self):
        self.assertEqual(parse_event_timestamp("1512306000"), 1512306000)
        ts = parse_event_timestamp("2017-12-03 21:00:00")
        self.assertEqual(ts, 1512306000)

    def test_validate_csv_content_parses_valid_rows_and_optional_header(self):
        sample = (
            "user_id,item_id,category_id,behavior_type,ts\n"
            "1001,2002,3003,pv,1512306000\n"
            "1001,2002,3003,buy,2017-12-03 21:05:00\n"
        )
        result = validate_csv_content(sample)
        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["counts"]["pv"], 1)
        self.assertEqual(result["counts"]["buy"], 1)

    def test_validate_csv_content_rejects_bad_behavior(self):
        with self.assertRaises(ValueError):
            validate_csv_content("1001,2002,3003,click,1512306000\n")

    def test_build_csv_from_records_serializes_manual_entries(self):
        result = build_csv_from_records(
            [
                {
                    "user_id": "9900001",
                    "item_id": "812879",
                    "category_id": "4756105",
                    "behavior_type": "buy",
                    "event_time": "2017-12-03 21:15:00",
                }
            ]
        )
        self.assertEqual(result["rows"], 1)
        self.assertIn("9900001,812879,4756105,buy,", result["normalized_csv"])


if __name__ == "__main__":
    unittest.main()
