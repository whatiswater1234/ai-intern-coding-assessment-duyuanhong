import time
import unittest


class SlowTests(unittest.TestCase):
    def test_slow(self):
        print("slow fixture is running", flush=True)
        time.sleep(20)
