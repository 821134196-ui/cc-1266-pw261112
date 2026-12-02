"""事件回放、守恒证明与确定性重跑测试。"""
import json
import tempfile
import unittest
from pathlib import Path

from coordinator.compare import run_one
from coordinator.replay import verify_trace, determinism_check, Trace
from coordinator.scenarios import all_functional_scenarios, generate_random_scenario


class TestReplayConservation(unittest.TestCase):
    def test_all_functional_scenarios_both_strategies_replay_ok(self):
        for sc in all_functional_scenarios():
            for strategy in ("reserved", "sliced"):
                with self.subTest(sc=sc.name, strategy=strategy):
                    result = run_one(sc, strategy=strategy)
                    self.assertTrue(result["replay_ok"], result["replay_errors"])
                    self.assertEqual(result["metrics"]["invariant_violations"], 0)
                    # 回放重建的总额始终等于容量
                    rep = result["replay_report"]
                    self.assertEqual(rep["final_total"], sc.capacity)

    def test_completed_traces_return_all_credits_to_pool(self):
        for sc in all_functional_scenarios():
            for strategy in ("reserved", "sliced"):
                result = run_one(sc, strategy=strategy)
                trace = result["trace"]
                if trace.status == "completed":
                    self.assertEqual(
                        trace.final_balances, {"pool": sc.capacity},
                        msg=f"{sc.name}/{strategy} final={trace.final_balances}",
                    )

    def test_trace_roundtrip_via_json_file(self):
        sc = all_functional_scenarios()[0]
        result = run_one(sc, strategy="reserved")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "trace.json"
            result["trace"].save(str(path))
            loaded = Trace.load(str(path))
            report = verify_trace(loaded)
            self.assertTrue(report["ok"], report["errors"])
            # 重新加载的轨迹 hash 一致
            self.assertEqual(loaded.hash(), result["trace"].hash())
            # 原始 JSON 可被标准 json 解析
            json.loads(path.read_text(encoding="utf-8"))

    def test_determinism_rerun_identical(self):
        for sc in all_functional_scenarios()[:5]:
            check = determinism_check(sc, runs=3)
            self.assertTrue(check["identical"], check)

    def test_sliced_strategy_deterministic_across_runs(self):
        sc = generate_random_scenario(7, strategy="sliced")
        check = determinism_check(sc, runs=2)
        self.assertTrue(check["identical"], check)


if __name__ == "__main__":
    unittest.main()
