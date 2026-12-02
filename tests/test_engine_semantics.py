"""协调器核心语义测试：并行扇出、额度借贷、重试重新取额、
取消排空（不得把仍占资源的调用当作已退出）、朴素实现对照。"""
import unittest

from coordinator.engine import run_scenario, NaiveCancelEngine
from coordinator.model import CallSpec, RequestSpec, Scenario
from coordinator.replay import verify_trace
from coordinator.scenarios import (
    fanout_scenario,
    lend_queue_scenario,
    retry_reacquire_scenario,
    cancel_drain_scenario,
    multi_request_admission_scenario,
)


def kinds(trace, kind):
    return [e for e in trace.events if e.get("kind") == kind]


def grants_by_nid(trace):
    return {e["nid"]: e for e in kinds(trace, "quota_granted")}


class TestFanout(unittest.TestCase):
    def test_parallel_fanout_completes_with_full_return(self):
        trace = run_scenario(fanout_scenario())
        self.assertEqual(trace.status, "completed")
        report = verify_trace(trace)
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(trace.final_balances, {"pool": 6})
        # 根 + user + order + inventory + payment + shipping = 6 次授予
        self.assertEqual(len(kinds(trace, "quota_granted")), 6)
        # 每个请求结果为成功结算
        self.assertEqual(trace.request_results["R1"]["terminal"], "success")

    def test_all_children_spawned_in_parallel(self):
        trace = run_scenario(fanout_scenario())
        dispatched = kinds(trace, "rpc_dispatched")
        services = [e["service"] for e in dispatched]
        # 根 + 三层全部 6 个服务调用都被派发（并行扇出）
        for svc in ("gateway", "user", "order", "shipping", "inventory", "payment"):
            self.assertIn(svc, services)
        # 三个顶层下游作为并行兄弟在同一逻辑时刻 t=0 发起获取
        req_top = [e for e in kinds(trace, "acquire_requested")
                   if e["nid"] in ("R1/root/0", "R1/root/1", "R1/root/2")]
        self.assertEqual(len(req_top), 3)
        self.assertTrue(all(e["t"] == 0 for e in req_top))
        # 预算紧张时未立即拿到额度的兄弟进入 FIFO 等待，最终全部派发完成
        self.assertEqual(len(dispatched), 6)


class TestLendingQueue(unittest.TestCase):
    def test_idle_budget_lent_fifo_and_reused_on_return(self):
        trace = run_scenario(lend_queue_scenario())
        self.assertEqual(trace.status, "completed")
        g = grants_by_nid(trace)
        # 根帧 t0 取 1；预算 B=2 只剩 1 个可借额度
        self.assertEqual(g["L/root"]["t"], 0)
        self.assertEqual(g["L/root/0"]["t"], 0)
        self.assertEqual(g["L/root/0"]["wait_ticks"], 0)
        # 三个并行后代按 FIFO 在归还后依次获得
        self.assertEqual((g["L/root/1"]["t"], g["L/root/1"]["wait_ticks"]), (1, 1))
        self.assertEqual((g["L/root/2"]["t"], g["L/root/2"]["wait_ticks"]), (2, 2))
        # 借贷事件链完整：每笔贷款授予一次、还款一次
        report = verify_trace(trace)
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(report["loan_check"]["fully_repaid"], 4)
        self.assertEqual(report["loan_check"]["outstanding"], [])
        self.assertEqual(trace.final_balances, {"pool": 2})


class TestRetryReacquire(unittest.TestCase):
    def test_failed_attempt_repays_before_retry_reacquires(self):
        trace = run_scenario(retry_reacquire_scenario())
        self.assertEqual(trace.status, "completed")
        pay_nid = "RT/root/0"
        requested = [e for e in kinds(trace, "acquire_requested") if e["nid"] == pay_nid]
        granted = [e for e in kinds(trace, "quota_granted") if e["nid"] == pay_nid]
        self.assertEqual([e["attempt_no"] for e in requested], [1, 2, 3])
        self.assertEqual(len(granted), 3)
        self.assertEqual(len(kinds(trace, "retry_started")), 2)

        # 两次失败尝试的 held 桶都必须在重试前全额还款
        transfers = kinds(trace, "credit_transfer")
        for failed_aid in ("RT/root/0#a1", "RT/root/0#a2"):
            repay = [
                e for e in transfers
                if e.get("src") == f"held:{failed_aid}"
                and e.get("reason") == "loan_repaid_reserved"
            ]
            self.assertEqual(len(repay), 1, f"{failed_aid} 未在退出时还款")
            self.assertEqual(repay[0]["amount"], 1)
            # 还款时刻早于下一次获取请求
            repay_t = repay[0]["t"]
            next_req = next(
                e for e in requested if e["attempt_no"] == (
                    int(failed_aid.split("#a")[1]) + 1
                )
            )
            self.assertLessEqual(repay_t, next_req["t"])

        report = verify_trace(trace)
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(trace.final_balances, {"pool": 4})


class TestCancelDrain(unittest.TestCase):
    def test_builtin_cancel_scenario_settles_after_all_drains(self):
        trace = run_scenario(cancel_drain_scenario())
        self.assertEqual(trace.status, "completed")
        rr = trace.request_results["CD"]
        self.assertEqual(rr["terminal"], "cancelled")
        # cancel_at=2；两个子调用 drain_duration=2 -> t=4 全部真实退出
        self.assertEqual(rr["settled_at"], 4)
        cancel_signals = kinds(trace, "cancel_signaled")
        self.assertTrue(all(e["t"] == 2 for e in cancel_signals))
        canceling = [e for e in kinds(trace, "attempt_canceling")]
        self.assertEqual(len(canceling), 3)  # 根 + 2 下游
        # 两个下游的额度在 t=4 排空退出时才归还
        for child in ("CD/root/0#a1", "CD/root/1#a1"):
            repays = [
                e for e in kinds(trace, "credit_transfer")
                if e.get("src") == f"held:{child}" and e.get("reason") == "loan_repaid_reserved"
            ]
            self.assertEqual(len(repays), 1)
            self.assertEqual(repays[0]["t"], 4)
        self.assertEqual(len(kinds(trace, "drain_completed")), 3)
        report = verify_trace(trace)
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(trace.final_balances, {"pool": 4})

    def test_cancel_does_not_release_credits_while_still_running(self):
        # 更长排空窗口：取消 t=2，子调用 drain=4 -> t=6 才退出；
        # 子调用原始 duration=10（未到自然完成时间），证明取消不等于退出。
        root = CallSpec(
            service="order", cost=1, duration=0, drain_duration=1,
            children=(
                CallSpec(service="inventory", cost=1, duration=10, drain_duration=4),
                CallSpec(service="payment", cost=1, duration=10, drain_duration=4),
            ),
        )
        sc = Scenario(
            name="cancel-long-drain",
            requests=(RequestSpec(rid="X", root=root, budget=3, cancel_at=2),),
            capacity=4, horizon=20,
        )
        trace = run_scenario(sc)
        self.assertEqual(trace.request_results["X"]["settled_at"], 6)
        transfers = kinds(trace, "credit_transfer")
        for child in ("X/root/0#a1", "X/root/1#a1"):
            outflows = [e for e in transfers if e.get("src") == f"held:{child}"]
            self.assertEqual(len(outflows), 1)
            self.assertEqual(outflows[0]["t"], 6)  # 取消后 4 tick 才还款
        # 根在 t=3 排空完成、但还款事件发生在 drain_completed 之后；
        # 该事件快照里三个 held 桶仍各持 1（两个下游要到 t=6）
        root_drain = next(
            e for e in kinds(trace, "drain_completed") if e["aid"] == "X/root#a1"
        )
        self.assertEqual(root_drain["t"], 3)
        held_now = sum(v for k, v in root_drain["bal"].items() if k.startswith("held:"))
        self.assertEqual(held_now, 3)

    def test_naive_immediate_cancel_is_observably_wrong(self):
        """对照实现：取消信号时刻立即释放并宣布结束——与正确实现形成行为对照。"""
        root = CallSpec(
            service="order", cost=1, duration=0, drain_duration=1,
            children=(
                CallSpec(service="inventory", cost=1, duration=10, drain_duration=4),
                CallSpec(service="payment", cost=1, duration=10, drain_duration=4),
            ),
        )
        sc = Scenario(
            name="cancel-naive-compare",
            requests=(RequestSpec(rid="N", root=root, budget=3, cancel_at=2),),
            capacity=4, horizon=20,
        )
        correct = run_scenario(sc)
        naive = run_scenario(sc, engine_cls=NaiveCancelEngine)

        self.assertEqual(correct.request_results["N"]["settled_at"], 6)
        # 朴素实现把请求在取消信号时刻就标记为已结束
        self.assertEqual(naive.request_results["N"]["settled_at"], 2)
        immediate = [
            e for e in kinds(naive, "credit_transfer")
            if e.get("reason") == "naive_cancel_immediate_release"
        ]
        self.assertEqual(len(immediate), 3)
        self.assertTrue(all(e["t"] == 2 for e in immediate))
        self.assertEqual(kinds(naive, "drain_completed"), [])
        # 朴素实现的账本数字仍然守恒——说明仅查总额无法发现语义错误，
        # 必须核对“持有额度 ↔ 调用真实退出”的时序
        self.assertTrue(verify_trace(naive)["ok"])


class TestAdmissionCancel(unittest.TestCase):
    def test_cancel_while_waiting_admission_releases_nothing(self):
        r1 = RequestSpec(
            rid="A", budget=3, arrive_at=0,
            root=CallSpec(service="slow", cost=1, duration=5),
        )
        r2 = RequestSpec(
            rid="B", budget=3, arrive_at=0, cancel_at=1,
            root=CallSpec(service="fast", cost=1, duration=1),
        )
        sc = Scenario(name="cancel-admission", requests=(r1, r2), capacity=3, horizon=12)
        trace = run_scenario(sc)
        self.assertEqual(trace.request_results["B"]["status"], "settled")
        self.assertIn("waiting_admission", trace.request_results["B"]["terminal"])
        self.assertEqual(trace.request_results["B"]["settled_at"], 1)
        # B 从未拿到租约：不存在 lease:B 转移
        self.assertFalse(
            any(e.get("dst") == "lease:B" or e.get("src") == "lease:B"
                for e in kinds(trace, "credit_transfer"))
        )
        self.assertEqual(trace.request_results["A"]["settled_at"], 5)
        self.assertEqual(trace.final_balances, {"pool": 3})
        self.assertTrue(verify_trace(trace)["ok"])

    def test_multi_request_admission_fifo(self):
        trace = run_scenario(multi_request_admission_scenario())
        self.assertEqual(trace.status, "completed")
        self.assertEqual(trace.request_results["R2"]["admitted_at"], 3)
        self.assertEqual(trace.request_results["R2"]["settled_at"], 5)
        self.assertEqual(trace.final_balances, {"pool": 5})
        self.assertTrue(verify_trace(trace)["ok"])


if __name__ == "__main__":
    unittest.main()
