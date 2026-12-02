"""僵局服务顺序枚举与回放确认测试。"""
import unittest

from coordinator.compare import run_deadlock_analysis, realizes_cycle_order
from coordinator.deadlock import enumerate_service_orders, enumerate_cycles, build_service_graph
from coordinator.scenarios import (
    CATALOG_EDGES,
    cycle_witness_scenario,
    deadlock_reverse_ab_scenario,
    deadlock_cycle_abc_scenario,
    deadlock_break_scenario,
)
from coordinator.engine import run_scenario
from coordinator.replay import verify_trace


class TestStaticEnumeration(unittest.TestCase):
    def test_catalog_contains_expected_reverse_cycles(self):
        report = enumerate_service_orders(list(CATALOG_EDGES), budget=3)
        orders = [tuple(c["order"]) for c in report["cyclic_orders"]]
        # 关键反向调用环都必须被枚举到
        self.assertIn(("order", "user"), orders)
        self.assertIn(("inventory", "order"), orders)
        self.assertIn(("order", "shipping"), orders)
        self.assertIn(("order", "payment", "risk"), orders)
        self.assertIn(("gateway", "order", "shipping"), orders)
        self.assertGreaterEqual(len(orders), 8)

    def test_each_cycle_has_witness_budget_formula(self):
        report = enumerate_service_orders(list(CATALOG_EDGES), budget=3)
        for cyc in report["cyclic_orders"]:
            k = len(cyc["order"])
            self.assertEqual(cyc["witness_budget"], cyc["cycle_stack_cost"])
            self.assertGreaterEqual(cyc["witness_budget"], k)
            lo, hi = cyc["deadlock_budget_range"]
            self.assertEqual(lo, cyc["cycle_stack_cost"])
            self.assertEqual(hi - lo + 1, cyc["closing_call_cost"])

    def test_linear_chain_overrun_detected(self):
        report = enumerate_service_orders(list(CATALOG_EDGES), budget=3)
        # 预算 3 时，长度 >=4 的链必然在第 4 帧阻塞
        self.assertTrue(any(c["blocked_frame"] == 3 for c in report["chain_orders"]))
        for ch in report["chain_orders"]:
            self.assertGreater(ch["required_budget"], 3)

    def test_graph_builder_from_scenarios(self):
        sc = deadlock_reverse_ab_scenario()
        adj = build_service_graph([sc])
        self.assertIn("A", adj)
        self.assertIn("B", adj["A"])


class TestWitnessReplay(unittest.TestCase):
    def test_ab_reverse_call_deadlocks_with_cycle_services(self):
        trace = run_scenario(deadlock_reverse_ab_scenario())
        self.assertEqual(trace.status, "deadlocked")
        self.assertEqual(len(trace.deadlocks), 1)
        seen = [c["services"] for c in trace.deadlocks[0]["all_cycles"]]
        self.assertTrue(realizes_cycle_order(["A", "B"], seen))
        # 三个帧各持 1 额度，期末 held 总额 = 容量 2? 不：B=2 但栈上
        # 根 A 与 B 各持 1（闭合 A 重入在排队），held 合计 2 = capacity
        held_total = sum(v for k, v in trace.final_balances.items() if k.startswith("held:"))
        self.assertEqual(held_total, 2)
        self.assertTrue(verify_trace(trace)["ok"])

    def test_abc_cycle_deadlocks(self):
        trace = run_scenario(deadlock_cycle_abc_scenario())
        self.assertEqual(trace.status, "deadlocked")
        seen = [c["services"] for c in trace.deadlocks[0]["all_cycles"]]
        self.assertTrue(realizes_cycle_order(["A", "B", "C"], seen))
        self.assertTrue(verify_trace(trace)["ok"])

    def test_cycle_witness_under_sliced_strategy_also_deadlocks(self):
        wit = cycle_witness_scenario(["A", "B", "C"], strategy="sliced")
        trace = run_scenario(wit)
        self.assertEqual(trace.status, "deadlocked")
        self.assertTrue(verify_trace(trace)["ok"])

    def test_break_policy_recovers_and_conserves(self):
        trace = run_scenario(deadlock_break_scenario())
        self.assertEqual(trace.status, "completed")
        self.assertGreaterEqual(
            sum(1 for e in trace.events if e["kind"] == "deadlock_break"), 1
        )
        # 受害节点走取消排空：3 个尝试全部 cancelled 退出
        self.assertEqual(
            sum(1 for e in trace.events if e["kind"] == "attempt_exited"
                and e.get("outcome") == "cancelled"),
            3,
        )
        report = verify_trace(trace)
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(trace.final_balances, {"pool": 2})

    def test_full_analysis_report_all_cycles_confirmed(self):
        report = run_deadlock_analysis(outdir=None, confirm_chain_limit=5)
        self.assertTrue(report["all_cycles_confirmed"])
        cycle_confs = [c for c in report["confirmations"] if c["kind"] == "cycle"]
        self.assertEqual(len(cycle_confs), len(report["cyclic_orders"]) * 2)
        self.assertTrue(all(c["confirmed_deadlock"] for c in cycle_confs))
        self.assertGreaterEqual(report["chain_confirmed_count"], 5)


class TestCycleEnumerationHelpers(unittest.TestCase):
    def test_simple_two_node_cycle(self):
        adj = {"A": {"B": None}, "B": {"A": None}}
        # dict 值可能是 ServiceEdge 或任意对象；enumerate_cycles 只取 keys
        cycles = enumerate_cycles(adj, max_len=4)  # type: ignore[arg-type]
        self.assertIn(("A", "B"), cycles)


if __name__ == "__main__":
    unittest.main()
