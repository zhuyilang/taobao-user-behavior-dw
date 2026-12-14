import tempfile
import unittest
from pathlib import Path

from scripts.validate_source import validate_file


class ValidateSourceTests(unittest.TestCase):
    def test_counts_supported_behaviors_and_rejects_bad_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "fixture.csv"
            path.write_text(
                "1,10,100,pv,1511544070\n"
                "1,10,100,buy,1511544071\n"
                "bad,row\n"
                "1,10,100,refund,1511544072\n",
                encoding="utf-8",
            )

            result = validate_file(str(path))

        self.assertEqual(result["rows_checked"], 4)
        self.assertEqual(result["invalid_rows"], 2)
        self.assertEqual(result["behavior_counts"], {"buy": 1, "pv": 1})
        self.assertEqual(result["minimum_ts"], 1511544070)
        self.assertEqual(result["maximum_ts"], 1511544071)

    def test_limit_checks_only_the_requested_prefix(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "fixture.csv"
            path.write_text(
                "1,10,100,pv,1511544070\n"
                "broken\n"
                "1,10,100,buy,1511544071\n",
                encoding="utf-8",
            )

            result = validate_file(str(path), limit=1)

        self.assertEqual(result["rows_checked"], 1)
        self.assertEqual(result["invalid_rows"], 0)
        self.assertEqual(result["behavior_counts"], {"pv": 1})


if __name__ == "__main__":
    unittest.main()
