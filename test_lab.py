import unittest
import run


class Checks(unittest.TestCase):
    def test_no_click(self):
        self.assertEqual(run.classify(200, 0, 1), "attribution_gap")

    def test_no_activity(self):
        self.assertEqual(run.classify(0, 0, 0), "ok")

    def test_bad_input(self):
        self.assertEqual(run.classify(1, 2, 0), "invalid")
