import unittest
from tempfile import TemporaryDirectory
from member4_demo import demonstrate, mart_equal


class Member4Tests(unittest.TestCase):
    def test_critical_reconciliation_blocks_and_recovers(self):
        with TemporaryDirectory() as tmp:
            data = demonstrate(tmp)
        self.assertTrue(data['passed'])
        self.assertTrue(mart_equal(data['before'], data['blocked']))
        self.assertTrue(mart_equal(data['before'], data['recovered']))
        self.assertIn('orphan_payment_pct', data['blocked_by'])
        self.assertGreater(data['audit']['quarantined'], 0)
        self.assertTrue(all(actual <= threshold for _, actual, threshold in data['recovery_checks']))
