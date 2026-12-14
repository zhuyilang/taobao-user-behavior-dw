import sys
import unittest
from pathlib import Path

SPARK_DIR = str(Path(__file__).resolve().parents[1] / "spark")
if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

from dim_defs import (
    BEHAVIOR_DIM_ROWS,
    DAY_OF_WEEK_NAMES,
    SUPPORTED_BEHAVIORS,
    build_hour_dim_rows,
    classify_time_period,
)


class DimDefsTests(unittest.TestCase):
    def test_behavior_dim_rows_cover_supported_behaviors(self):
        self.assertEqual([row[1] for row in BEHAVIOR_DIM_ROWS], list(SUPPORTED_BEHAVIORS))
        self.assertEqual([row[0] for row in BEHAVIOR_DIM_ROWS], [1, 2, 3, 4])
        self.assertEqual([row[3] for row in BEHAVIOR_DIM_ROWS], [1, 2, 3, 4])

    def test_hour_dim_rows_cover_24_hours(self):
        rows = build_hour_dim_rows()
        self.assertEqual(len(rows), 24)
        self.assertEqual(rows[0], (0, "00", "凌晨"))
        self.assertEqual(rows[9], (9, "09", "上午"))
        self.assertEqual(rows[12], (12, "12", "中午"))
        self.assertEqual(rows[15], (15, "15", "下午"))
        self.assertEqual(rows[20], (20, "20", "晚上"))

    def test_classify_time_period_rejects_out_of_range(self):
        with self.assertRaises(ValueError):
            classify_time_period(24)
        with self.assertRaises(ValueError):
            classify_time_period(-1)

    def test_day_of_week_names_cover_1_to_7(self):
        self.assertEqual(set(DAY_OF_WEEK_NAMES.keys()), {1, 2, 3, 4, 5, 6, 7})


if __name__ == "__main__":
    unittest.main()
