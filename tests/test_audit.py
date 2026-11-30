# -*- coding: utf-8 -*-
"""
sandbox_audit 的端到端 unittest（纯标准库，python -m unittest 即可运行）。

覆盖任务的每一项硬性要求：
  - 双世界只在私有工作队列上不同；公开回执前缀集合的等价/差分；
  - 小模型独立枚举器对每个乱序窗口交叉复验，且正常世界零不变量违例；
  - 重复取消/晚完成不得各占回收名额、槽位复用不继承旧编号、窗口、水位、重发；
  - 单侧前缀给出最短前缀 + 抽象轨迹 + 排除另一侧的可验证证据；
  - 大样本隔离结构性证明，以及改一条确认的影响面度量与确定性。
"""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import sandbox_audit as sa  # noqa: E402


class FixtureLoadingTests(unittest.TestCase):
    def setUp(self):
        self.spec = sa.load_fixture(ROOT / "fixture.json")

    def test_schema_matches_fixture(self):
        data = json.loads((ROOT / "fixture.json").read_text(encoding="utf-8"))
        self.assertEqual([r.rid for r in self.spec.reqs], data["requests"])
        self.assertEqual(self.spec.window, data["window"])
        # 每个 canceled 请求都必须配一个延后隐藏 ack（lazy 世界可终止的前提）。
        canceled = [r for r in self.spec.reqs if r.ret == sa.RET_CANCELED]
        self.assertEqual(len(self.spec.ack_seqs), len(canceled))

    def test_reused_rid_rejected_at_load(self):
        bad = dict(json.loads((ROOT / "fixture.json").read_text(encoding="utf-8")))
        bad["requests"] = [0, 0, 2]
        tmp = ROOT / "_bad_fixture.json"
        tmp.write_text(json.dumps(bad), encoding="utf-8")
        try:
            with self.assertRaises(ValueError):
                sa.load_fixture(tmp)
        finally:
            tmp.unlink(missing_ok=True)


class TwoWorldEquivalenceTests(unittest.TestCase):
    def test_fixture_worlds_externally_equivalent(self):
        spec = sa.load_fixture(ROOT / "fixture.json")
        report = sa.compare_worlds(spec)
        self.assertTrue(report["equivalent"])
        self.assertEqual(report["only_in_eager"], [])
        self.assertEqual(report["only_in_lazy"], [])
        self.assertEqual(report["left_violations"], {})
        self.assertEqual(report["right_violations"], {})

    def test_equivalent_but_internally_different(self):
        # 外部前缀集合相同，但两个世界的私有队列状态确实不同：
        # lazy 会出现“已标记死亡、槽位仍占用、等待 ack 回收”的中间态；eager 不会。
        spec = sa.build_spec("internal-diff", (
            sa.Req(0, 1, 0, sa.RET_CANCELED),
            sa.Req(1, 1, 1, sa.RET_DONE),
        ), 2)
        eager = sa.enumerate_world(spec, sa.WORLD_EAGER)
        lazy = sa.enumerate_world(spec, sa.WORLD_LAZY)
        self.assertEqual(eager.prefixes(), lazy.prefixes())

        def has_pending_dead(en, rid):
            return any(rid in n.state.dead
                       and n.state.owner[spec.req_of(rid).slot] == (rid, 1)
                       for n in en.nodes)

        self.assertTrue(has_pending_dead(lazy, 0),
                        "lazy 世界应存在 cancel 后、ack 前的待回收占用态")
        self.assertFalse(has_pending_dead(eager, 0),
                         "eager 世界在取消步即回收，不存在待回收死亡态")
        # eager 永远不使用 dead 标记；lazy 使用。
        self.assertTrue(all(not n.state.dead for n in eager.nodes))
        self.assertTrue(any(n.state.dead for n in lazy.nodes))

    def test_all_receipt_prefixes_are_actual_prefixes(self):
        # 任何记录到的前缀，逐回执重放都必须能在所属世界里复现。
        spec = sa.load_fixture(ROOT / "fixture.json")
        for world in (sa.WORLD_EAGER, sa.WORLD_LAZY):
            en = sa.enumerate_world(spec, world)
            for pfx in en.prefixes():
                verdict = sa.attempt_replay(spec, world, pfx)
                self.assertTrue(verdict["reachable"], f"{world} 无法重放自己的前缀 {pfx}")


class SmallModelCrossCheckTests(unittest.TestCase):
    def test_independent_enumerator_agrees_per_window(self):
        report = sa.small_model_cross_check(sa.battery_specs())
        self.assertTrue(report["passed"])
        self.assertTrue(report["cases"])
        for case in report["cases"]:
            self.assertTrue(case["main_eager_vs_independent"])
            self.assertTrue(case["main_lazy_vs_independent"])
            self.assertEqual(case["independent_violations"], [])

    def test_each_finite_window_is_exercised(self):
        report = sa.small_model_cross_check(sa.battery_specs())
        windows = {case["window"] for case in report["cases"]}
        self.assertGreaterEqual(min(windows), 1)
        self.assertIn(1, windows)  # 最紧窗口：回执必须严格按序

    def test_window_one_forces_in_order_delivery(self):
        spec = sa.build_spec("order", (
            sa.Req(0, 1, 0, sa.RET_DONE),
            sa.Req(1, 1, 1, sa.RET_DONE),
            sa.Req(2, 2, 0, sa.RET_DONE),
        ), 1)
        en = sa.enumerate_world(spec, sa.WORLD_EAGER)
        canonical = [f"{sa.RCPT_DONE}:{r.rid}" for r in spec.reqs]
        for pfx in en.prefixes():
            self.assertEqual(list(pfx), canonical[: len(pfx)])


class InvariantTests(unittest.TestCase):
    def test_invariant_probes(self):
        demo = sa.invariant_demo()
        self.assertEqual(demo["double_reclaim_probe"], sa.V_DOUBLE_RECLAIM)
        self.assertEqual(demo["stale_identity_probe"], sa.V_STALE_IDENTITY)
        self.assertEqual(demo["window_escape_probe"], sa.V_WINDOW_ESCAPE)
        self.assertEqual(demo["reused_rid_probe"], sa.V_REUSED_RID)

    def test_double_reclaim_bug_is_caught_in_enumeration(self):
        spec = sa.build_spec("double", (
            sa.Req(0, 1, 0, sa.RET_CANCELED),
            sa.Req(1, 2, 0, sa.RET_DONE),
        ), 2)
        buggy = sa.enumerate_world(spec, sa.WORLD_LAZY, bug="double_reclaim")
        self.assertIn(sa.V_DOUBLE_RECLAIM, buggy.violations)

    def test_late_ack_after_reclaim_is_orphan_not_violation(self):
        # 取消回收后迟到的 ack 必须是静默 no-op，而不是第二次回收。
        spec = sa.build_spec("orphan", (
            sa.Req(0, 1, 0, sa.RET_CANCELED),
        ), 2)
        en = sa.enumerate_world(spec, sa.WORLD_EAGER)
        self.assertEqual(en.violations, {})
        self.assertGreaterEqual(en.orphaned, 1)
        # 该请求的回收账恰好一次。
        for node in en.nodes:
            self.assertLessEqual(max(node.state.reclaim_count), 1)

    def test_watermark_is_monotone_and_contiguous(self):
        spec = sa.load_fixture(ROOT / "fixture.json")
        en = sa.enumerate_world(spec, sa.WORLD_EAGER)
        mach = sa.Machine(spec, sa.WORLD_EAGER)
        prev = {}
        for node in en.nodes:
            wm = mach._watermark(node.state)
            if node.parent is not None:
                self.assertGreaterEqual(wm, prev[node.parent])
            prev[en.index[node.state]] = wm
            delivered = set(node.state.delivery_order)
            for k, s in enumerate(spec.receipt_seqs):
                if s not in delivered:
                    self.assertLessEqual(wm, k)
                    break


class EvidencePipelineTests(unittest.TestCase):
    def setUp(self):
        self.report = sa.divergence_demo()

    def test_divergence_is_detected(self):
        self.assertFalse(self.report["equivalent"])
        self.assertTrue(self.report["only_in_eager"])
        self.assertEqual(self.report["only_in_lazy"], [])

    def test_witness_has_trace_and_exclusion_evidence(self):
        for ev in self.report["only_in_eager"]:
            pfx = tuple(ev["shortest_prefix"])
            # 1) 该前缀在本侧确实可达。
            self.assertTrue(sa.attempt_replay(
                self._spec(), sa.WORLD_EAGER, pfx)["reachable"])
            # 2) 在另一侧不可达，且带可验证的阻塞原因。
            exclusion = ev["exclusion_in_other_world"]
            self.assertFalse(exclusion["reachable"])
            self.assertTrue(exclusion["blocker"])
            # 3) 抽象轨迹把公开步与隐藏步分列。
            vis = {step["visibility"] for step in ev["abstract_trace"]}
            self.assertIn("public", vis)
            self.assertTrue(any(v == "hidden" for v in vis))

    def test_shortest_witness_is_globally_minimal(self):
        w = self.report["shortest_witness_only_in_eager"]
        self.assertIsNotNone(w)
        min_len = min(len(e["shortest_prefix"]) for e in self.report["only_in_eager"])
        self.assertEqual(w["prefix_length"], min_len)
        # 任何比它更短的前缀都不应是单侧前缀（应在两侧都可见或不可见）。
        eager = {tuple(p) for p in self._all(self.report, "eager")}
        lazy = {tuple(p) for p in self._all(self.report, "lazy")}
        short = tuple(w["shortest_prefix"])
        for n in range(len(short)):
            for pfx in eager:
                if len(pfx) == n:
                    self.assertIn(pfx, lazy, f"更短的单侧前缀被漏掉: {pfx}")

    def _spec(self):
        return sa.build_spec("leak-demo", (
            sa.Req(0, 1, 0, sa.RET_CANCELED),
            sa.Req(1, 2, 0, sa.RET_DONE),
            sa.Req(2, 1, 1, sa.RET_DONE),
        ), 2)

    def _all(self, report, world):
        en = sa.enumerate_world(self._spec(),
                                sa.WORLD_EAGER if world == "eager" else sa.WORLD_LAZY,
                                bug=None if world == "eager" else "lazy_leak")
        return [list(p) for p in en.prefixes()]


class LargeSampleTests(unittest.TestCase):
    def test_isolation_and_blast_radius(self):
        report = sa.large_sample(n_scenarios=12, seed=20261201)
        self.assertTrue(report["structural_isolation_proof"])
        self.assertTrue(report["set_disjointness_check"])
        self.assertTrue(report["isolation_holds"])
        self.assertTrue(report["rows"])
        for row in report["rows"]:
            self.assertTrue(row["other_processes_unchanged"])
            self.assertGreater(row["affected_prefix_states"], 0)
        self.assertGreater(report["total_affected_by_one_confirmation_change"], 0)

    def test_deterministic_under_same_seed(self):
        a = sa.large_sample(n_scenarios=8, seed=7)
        b = sa.large_sample(n_scenarios=8, seed=7)
        self.assertEqual(json.dumps(a, sort_keys=True), json.dumps(b, sort_keys=True))


if __name__ == "__main__":
    unittest.main(verbosity=2)
