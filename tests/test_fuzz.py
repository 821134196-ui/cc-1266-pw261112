"""确定性随机场景性质测试：大规模验证守恒、回放、确定性与死锁处置。"""
import unittest

from coordinator.compare import run_one
from coordinator.replay import determinism_check
from coordinator.scenarios import generate_random_scenario


class TestRandomizedProperties(unittest.TestCase):
    SEEDS = 40

    def test_conservation_and_replay_across_random_scenarios(self):
        failures = []
        runs = 0
        for seed in range(self.SEEDS):
            for strategy in ("reserved", "sliced"):
                sc = generate_random_scenario(seed, strategy=strategy)
                result = run_one(sc, strategy=None, verify=True)
                runs += 1
                if not result["replay_ok"]:
                    failures.append((seed, strategy, result["replay_errors"][:3]))
                if result["metrics"]["invariant_violations"]:
                    failures.append(
                        (seed, strategy,
                         f"violations={result['metrics']['invariant_violations']}")
                    )
                # 无论完成/僵局/超时，账本总额必须恒等于容量
                self.assertEqual(
                    result["replay_report"]["final_total"], sc.capacity,
                    msg=f"seed={seed} strategy={strategy}",
                )
        self.assertEqual(failures, [], msg=f"失败场景: {failures[:5]}; 总运行 {runs}")

    def test_deterministic_reruns(self):
        for seed in range(15):
            sc = generate_random_scenario(seed, strategy="sliced")
            check = determinism_check(sc, runs=2)
            self.assertTrue(
                check["identical"],
                msg=f"seed={seed} hashes={check['hashes']} counts={check['event_counts']}",
            )

    def test_break_policy_scenarios_always_close_or_deadlock_cleanly(self):
        # policy=break 的随机场景不应产生守恒违规；若走到结束，额度回池或
        # 以显式 deadlocked/timeout 状态截断（轨迹仍可回放）。
        for seed in range(20):
            sc = generate_random_scenario(seed + 1000, strategy="reserved")
            # 强制 break 策略
            sc = type(sc)(
                name=sc.name, requests=sc.requests, capacity=sc.capacity,
                strategy=sc.strategy, slice_period=sc.slice_period,
                slice_batch=sc.slice_batch, horizon=sc.horizon,
                detect_interval=sc.detect_interval, deadlock_policy="break",
                break_drain=sc.break_drain, deadlock_grace=sc.deadlock_grace,
                description=sc.description,
            )
            result = run_one(sc, strategy=None, verify=True)
            self.assertTrue(result["replay_ok"], result["replay_errors"][:3])
            self.assertEqual(result["metrics"]["invariant_violations"], 0)
            self.assertIn(result["metrics"]["status"],
                          ("completed", "deadlocked", "timeout", "stalled"))


if __name__ == "__main__":
    unittest.main()
