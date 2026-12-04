import unittest


class IntentionalFailure(unittest.TestCase):
    def test_incorrect_expected_value(self):
        self.assertEqual(2 + 2, 5, "intentional assertion failure")
