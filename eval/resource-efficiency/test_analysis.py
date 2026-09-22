import unittest
from analyze import expected,percentile
from codec import unpack

class AnalysisTests(unittest.TestCase):
    def test_codec_wrap_and_truncation(self):
        self.assertEqual(list(unpack(bytes([2,1,4,2]),2,2)),[[1,(1<<64)-1],[3,0]])
        with self.assertRaises(ValueError):list(unpack(bytes([128]),1,1))
        with self.assertRaises(ValueError):list(unpack(bytes([2]),2,1))

    def test_empty_distribution_is_missing(self):
        self.assertIsNone(percentile([],.99))
    def test_interpolated_tail(self):
        self.assertAlmostEqual(percentile(list(range(101)),.99),99)
    def test_independent_integer_oracle(self):
        # Golden outputs from the actual checked guest pilot, all eight workers.
        self.assertEqual(expected(10000),[14357108277013590482,16558506867687780002,
            6594319822833324530,6517652923123661029,18140918303444476259,
            9035982311696339901,3729713902957475600,11648817750540102567])
if __name__=='__main__':unittest.main()
