import unittest

from calculator import add, average


class CalculatorTests(unittest.TestCase):
    def test_add(self):
        print("sample: standard output is captured")
        self.assertEqual(add(2, 3), 5)

    def test_average(self):
        self.assertEqual(average([2, 4, 6]), 4)
        with self.assertRaises(ValueError):
            average([])
