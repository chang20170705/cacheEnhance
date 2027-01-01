"""Positive and negative controls for the soak evidence checker."""
from io import StringIO
import unittest

from check_soak import validate


STATUS = dict(mode="soak", state="passed", seconds=120,
              start="2027-01-01T00:00:00+00:00", end="2027-01-01T00:02:08+00:00")
HEADER = "utc,elapsed_s,cycles,commits,rollbacks,invalidations,max_cycle_gap_ms\n"
FIRST = "2027-01-01T00:00:05.400123456Z,0,1,1,0,0,400\n"
MIDDLE = "2027-01-01T00:01:05.600Z,60,182,61,61,60,550\n"
LAST = "2027-01-01T00:02:05.200Z,120,362,121,121,120,550\n"
CSV = HEADER + FIRST + MIDDLE + LAST


class CheckSoakTest(unittest.TestCase):
    def test_complete_with_shorter_utc_span_between_first_and_last_observation(self):
        self.assertEqual(validate(STATUS, StringIO(CSV), 120),
                         dict(elapsed_s=120, cycles=362, commits=121, rollbacks=121,
                              invalidations=120, max_cycle_gap_ms=550))

    def test_first_and_final_cycle_can_have_same_integer_second(self):
        short = (HEADER + "2027-01-01T00:00:01.100Z,1,1,1,0,0,1100\n"
                 "2027-01-01T00:00:01.900Z,1,3,1,1,1,1100\n")
        self.assertEqual(validate(dict(STATUS, seconds=1), StringIO(short), 1)["cycles"], 3)

    def test_status_and_duration_are_required(self):
        for change in [dict(mode="mysql"), dict(state="running"), dict(state="failed"),
                       dict(seconds=15), dict(end=None), dict(start="2027-01-01T00:03:00Z")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate(dict(STATUS, **change), StringIO(CSV), 120)
        with self.assertRaises(ValueError):
            validate(STATUS, StringIO(CSV), 12600)

    def test_invalid_checkpoints_fail_even_if_last_line_looks_valid(self):
        for text in [
            HEADER, HEADER + FIRST + MIDDLE, HEADER + FIRST + LAST, HEADER + MIDDLE + LAST,
            CSV.replace("61,61,60", "61,60,61"),  # same sum, wrong sequence
            CSV.replace("60,182,61,61,60", "60,1,1,0,0"),
            CSV.replace("00:01:05", "00:00:04"), CSV.replace("00:01:05", "00:00:11"), CSV.replace("00:02:05", "00:02:09"),
            CSV.replace("550", "120000"), CSV.replace("550", "399", 1),
            CSV.replace("120,362", "119,362"), CSV.replace(",182,", ",,"),
            CSV.replace(MIDDLE, MIDDLE + MIDDLE),
        ]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                validate(STATUS, StringIO(text), 120)


if __name__ == "__main__":
    unittest.main()
