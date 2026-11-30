import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src/pipeline'))
from charts.change import changes


def row(year, value, sex='female', age=0):
    return dict(series='AAA', sex=sex, age=age, year=year, value=value)


class ChangeTests(unittest.TestCase):
    def test_complete_trailing_window_and_negative_change(self):
        result = changes([row(2000 + i, 80 - i * .5) for i in range(12)])
        self.assertIsNone(result[0]['annual_value'])
        self.assertIsNone(result[9]['smooth_value'])
        self.assertEqual(result[10]['smooth_value'], -.5)
        self.assertEqual(result[11]['annual_value'], -.5)

    def test_gap_is_not_bridged(self):
        result = changes([row(2000 + i, 60 + i) for i in range(13) if i != 2])
        self.assertIsNone(next(r for r in result if r['year'] == 2003)['annual_value'])
        self.assertIsNone(next(r for r in result if r['year'] == 2012)['smooth_value'])

    def test_sex_and_age_are_isolated(self):
        result = changes([row(2000, 50), row(2001, 70, 'male'), row(2001, 20, age=65)])
        self.assertTrue(all(r['annual_value'] is None for r in result))

    def test_duplicate_rejected(self):
        with self.assertRaises(ValueError):
            changes([row(2000, 50), row(2000, 50)])

    def test_trailing_mean_matches_endpoint_gain_divided_by_ten(self):
        values = [60, 63, 61, 62, 64, 66, 65, 69, 70, 68, 73]
        result = changes([row(2000 + i, v) for i, v in enumerate(values)])
        self.assertAlmostEqual(result[-1]['smooth_value'], (73 - 60) / 10)
        self.assertEqual(result[-1]['annual_value'], 5)
