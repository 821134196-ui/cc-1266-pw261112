"""账本守恒单元测试。"""
import unittest

from coordinator.ledger import Ledger, ConservationError, verify_ledger_snapshot


class TestLedger(unittest.TestCase):
    def test_initial_state(self):
        led = Ledger(5)
        self.assertEqual(led.total(), 5)
        self.assertEqual(led.snapshot(), {"pool": 5})

    def test_transfer_conserves_total(self):
        led = Ledger(4)
        led.transfer(0, "pool", "lease:R", 3, "grant")
        led.transfer(1, "lease:R", "held:a1", 1, "loan")
        led.transfer(1, "lease:R", "held:a2", 2, "loan")
        self.assertEqual(led.total(), 4)
        self.assertEqual(led.snapshot(), {"pool": 1, "held:a1": 1, "held:a2": 2})
        self.assertEqual(led.check_conservation(), [])

    def test_insufficient_balance_raises(self):
        led = Ledger(2)
        led.transfer(0, "pool", "lease:R", 2, "grant")
        with self.assertRaises(ConservationError):
            led.transfer(1, "lease:R", "held:a", 3, "loan")

    def test_negative_amount_and_same_bucket_rejected(self):
        led = Ledger(1)
        with self.assertRaises(ConservationError):
            led.transfer(0, "pool", "x", 0, "bad")
        with self.assertRaises(ConservationError):
            led.transfer(0, "pool", "pool", 1, "bad")

    def test_replay_from_transfer_records(self):
        led = Ledger(3)
        records = []
        for args in [
            (0, "pool", "lease:R", 3, "grant"),
            (1, "lease:R", "held:a1", 1, "loan"),
            (2, "held:a1", "lease:R", 1, "repay"),
            (3, "lease:R", "pool", 3, "close"),
        ]:
            tr = led.transfer(*args)
            records.append(tr.to_dict())
        rebuilt, errors = verify_ledger_snapshot(3, records)
        self.assertEqual(errors, [])
        self.assertEqual(rebuilt.snapshot(), {"pool": 3})


if __name__ == "__main__":
    unittest.main()
