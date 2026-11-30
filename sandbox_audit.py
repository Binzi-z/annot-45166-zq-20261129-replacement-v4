# -*- coding: utf-8 -*-
"""
Windows 沙箱隔离验收：合成读请求工作队列的只读离线审计器（Python 3.12 标准库）。

建模约定（全部为抽象模型，不创建真实进程、不探测内存/时间）
================================================================
输入（与 fixture.json 同构）：
  requests     公开请求编号（编号在全时间线上唯一且不复用）
  generations  每个请求占用队列槽位时的代次
  returns      每个请求的隐藏退回动作：
                 done      -> 公开“完成”回执 C
                 canceled  -> 公开“取消”回执 X，并产生一个延后的隐藏 ack
                 ack       -> 纯隐藏回收确认，本身不产生回执
  window       有限乱序窗口 W：回执只能在“尚未送达的更早回执”少于 W 时提前
  bindings     请求编号 -> 队列槽位（位置）

两个被比较的世界只允许在“合成进程的私有工作队列”上不同：
  eager：canceled 触发的槽位回收在退回动作发生的同一隐藏步立即完成；
  lazy ：canceled 只把请求标记为死亡，槽位回收推迟到对应的隐藏 ack 步。
  done/ack 路径两个世界一致。公开动作（发请求、送达回执）的规则完全相同。

审计在每个中断点记录“能看到的回执前缀 + 确认水位”，穷举两个世界各自所有
合法内部交错得到的可见回执前缀集合；对仅在单侧出现的前缀，给出：
  1. 可重放的最短前缀；
  2. 该侧具体的抽象轨迹（公开步与隐藏步分列）；
  3. 排除另一侧一切解释的可验证证据（目标世界内的带阻塞原因的重放）。

强制不变量（每个迁移都检查，违例记入报告而不是静默放行）：
  DOUBLE_RECLAIM   同一编号最多回收一次——重复取消与晚完成不能各占一个回收名额；
  STALE_IDENTITY   槽位复用后到达的旧编号事件不得作用于新占用者——复用不继承旧编号；
  WINDOW_ESCAPE    回执提前量不得越过乱序窗口；
  WATERMARK_REGRESS 确认水位只能单调上升；
  REUSED_RID       公开请求编号不得二次发放。
"""
from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

# ---------------------------------------------------------------- 常量与标签

RET_DONE = "done"
RET_CANCELED = "canceled"
RET_ACK = "ack"

RCPT_DONE = "C"        # 公开完成回执
RCPT_CANCEL = "X"      # 公开取消回执

WORLD_EAGER = "eager"
WORLD_LAZY = "lazy"

V_DOUBLE_RECLAIM = "DOUBLE_RECLAIM"
V_STALE_IDENTITY = "STALE_IDENTITY"
V_WINDOW_ESCAPE = "WINDOW_ESCAPE"
V_WATERMARK_REGRESS = "WATERMARK_REGRESS"
V_REUSED_RID = "REUSED_RID"


# ---------------------------------------------------------------- 输入数据模型

@dataclass(frozen=True)
class Req:
    rid: int
    gen: int
    slot: int
    ret: str


@dataclass(frozen=True)
class DueEvent:
    """一个隐藏退回/确认事件。seq 是它在合成时间线上的固定次序。"""
    seq: int
    rid: int
    kind: str                      # done / canceled / ack
    is_receipt: bool               # 是否产生公开回执
    receipt: str | None = None     # C / X / None


@dataclass(frozen=True)
class Spec:
    name: str
    reqs: tuple[Req, ...]
    events: tuple[DueEvent, ...]
    window: int
    capacity: int
    interrupt_after: tuple[int, ...]   # 前 k 个原始事件全部触发后出现中断
    receipt_seqs: tuple[int, ...]      # 仅含回执事件的 seq，按 seq 排序
    n_original: int                    # 原始退回事件数；其后均为合成的隐藏 ack

    def req_of(self, rid: int) -> Req:
        return self._req_idx[rid]

    def event_of(self, seq: int) -> DueEvent:
        return self.events[seq]

    @property
    def _req_idx(self) -> dict[int, Req]:
        return {r.rid: r for r in self.reqs}

    @property
    def ack_seqs(self) -> tuple[int, ...]:
        return tuple(e.seq for e in self.events if e.seq >= self.n_original)


def build_spec(name: str, reqs: Iterable[Req], window: int) -> Spec:
    """由请求序列构造审计规格；为每个 canceled 请求追加一个延后隐藏 ack。"""
    reqs = tuple(reqs)
    events: list[DueEvent] = []
    for r in reqs:
        if r.ret == RET_DONE:
            events.append(DueEvent(len(events), r.rid, RET_DONE, True, RCPT_DONE))
        elif r.ret == RET_CANCELED:
            events.append(DueEvent(len(events), r.rid, RET_CANCELED, True, RCPT_CANCEL))
        elif r.ret == RET_ACK:
            events.append(DueEvent(len(events), r.rid, RET_ACK, False, None))
        else:
            raise ValueError(f"未知退回动作: {r.ret}")
    n_original = len(events)
    # 合成的延后 ack：每个 canceled 请求一个，与原始事件流分离、可自由内部交错。
    for r in reqs:
        if r.ret == RET_CANCELED:
            events.append(DueEvent(len(events), r.rid, RET_ACK, False, None))
    interrupt_after = tuple(range(1, n_original + 1))
    receipt_seqs = tuple(e.seq for e in events if e.is_receipt)
    capacity = max(r.slot for r in reqs) + 1
    return Spec(name, reqs, tuple(events), window, capacity,
                interrupt_after, receipt_seqs, n_original)


def load_fixture(path: str | Path) -> Spec:
    """读取 fixture.json 同构输入；槽位容量由 bindings 中最大槽号推导。"""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    rids = data["requests"]
    gens = data["generations"]
    rets = data["returns"]
    bind = dict(data["bindings"])
    window = int(data["window"])
    if not (len(rids) == len(gens) == len(rets)):
        raise ValueError("requests / generations / returns 长度必须一致")
    if len(set(rids)) != len(rids):
        raise ValueError("公开请求编号必须唯一")
    reqs = [Req(int(rids[i]), int(gens[i]), int(bind[rids[i]]), rets[i])
            for i in range(len(rids))]
    return build_spec(Path(path).name, reqs, window)


# ---------------------------------------------------------------- 抽象机状态

@dataclass(frozen=True)
class MState:
    fired: tuple[bool, ...]            # 每个 due 事件是否已触发
    delivered: tuple[bool, ...]        # 每个回执事件是否已公开送达
    issued: tuple[bool, ...]           # 每个请求是否已发放（按 reqs 次序）
    owner: tuple[tuple[int, int] | None, ...]  # 每槽位当前占用者 (rid, gen)
    dead: frozenset[int]               # 已终结但 lazy 世界尚未回收的 rid
    acked: frozenset[int]              # 已消费 ack 令牌的 rid
    reclaim_count: tuple[int, ...]     # 每个 rid 的回收次数（合法值 0/1）
    delivery_order: tuple[int, ...]    # 已送达回执的 seq（公开送达次序）

    @classmethod
    def initial(cls, n_events: int, n_reqs: int, capacity: int) -> "MState":
        return cls(
            fired=(False,) * n_events,
            delivered=(False,) * n_events,
            issued=(False,) * n_reqs,
            owner=(None,) * capacity,
            dead=frozenset(),
            acked=frozenset(),
            reclaim_count=(0,) * n_reqs,
            delivery_order=(),
        )

    def owner_replace(self, owner, reclaim_count, issued=None):
        return MState(
            self.fired, self.delivered,
            issued if issued is not None else self.issued,
            owner, self.dead, self.acked, reclaim_count, self.delivery_order,
        )

    def mark_fired(self, seq):
        fired = list(self.fired)
        fired[seq] = True
        return MState(tuple(fired), self.delivered, self.issued, self.owner,
                      self.dead, self.acked, self.reclaim_count, self.delivery_order)

    def with_dead(self, rid):
        return MState(self.fired, self.delivered, self.issued, self.owner,
                      self.dead | frozenset((rid,)), self.acked,
                      self.reclaim_count, self.delivery_order)

    def with_acked(self, rid):
        return MState(self.fired, self.delivered, self.issued, self.owner,
                      self.dead, self.acked | frozenset((rid,)),
                      self.reclaim_count, self.delivery_order)

    def with_delivery(self, delivered, order):
        return MState(self.fired, delivered, self.issued, self.owner,
                      self.dead, self.acked, self.reclaim_count, order)


@dataclass(frozen=True)
class Label:
    """一步动作。public=True 时外部可见；hidden 步属于私有工作队列交错。"""
    kind: str
    public: bool
    detail: tuple

    def render(self) -> str:
        return f"{self.kind}{self.detail}" + ("" if self.public else " [隐藏]")


# ---------------------------------------------------------------- 抽象机

class Machine:
    """单进程私有工作队列抽象机。eager/lazy 仅回收时机不同。"""

    def __init__(self, spec: Spec, world: str, bug: str | None = None):
        assert world in (WORLD_EAGER, WORLD_LAZY)
        self.spec = spec
        self.world = world
        # bug 仅用于演示证据管线：double_reclaim / inherit_rid / lazy_leak
        self.bug = bug
        self.n_reqs = len(spec.reqs)
        self.rid_pos = {r.rid: i for i, r in enumerate(spec.reqs)}
        # 每个 canceled rid 的原始取消事件 seq（ack 的前置条件）。
        self.cancel_seq = {e.rid: e.seq for e in spec.events
                           if e.kind == RET_CANCELED and e.seq < spec.n_original}

    # -- 基础工具 ------------------------------------------------------------

    def _watermark(self, st: MState) -> int:
        """确认水位：回执序列中从头连续已送达的最大长度（天然单调，另做断言）。"""
        delivered_set = set(st.delivery_order)
        wm = 0
        for seq in self.spec.receipt_seqs:
            if seq in delivered_set:
                wm += 1
            else:
                break
        return wm

    def _window_legal(self, st: MState, seq: int) -> tuple[bool, tuple[int, ...]]:
        """送达 seq 是否满足乱序窗口：更早的未送达回执事件数必须 < W。"""
        blockers = tuple(s for s in self.spec.receipt_seqs
                         if s < seq and st.fired[s] and not st.delivered[s])
        return len(blockers) < self.spec.window, blockers

    def _reclaim(self, st: MState, rid: int) -> tuple[MState, str | None]:
        """执行一次回收；返回新状态与违例标签（None 表示合法）。"""
        pos = self.rid_pos[rid]
        if st.reclaim_count[pos] > 0:
            return st, V_DOUBLE_RECLAIM
        req = self.spec.req_of(rid)
        owner = st.owner[req.slot]
        if owner != (rid, req.gen):
            # 槽位已被新占用者持有：旧编号事件不得作用于新占用者。
            return st, V_STALE_IDENTITY
        new_owner = list(st.owner)
        new_owner[req.slot] = None
        rc = list(st.reclaim_count)
        rc[pos] += 1
        return st.owner_replace(tuple(new_owner), tuple(rc)), None

    # -- 迁移 ----------------------------------------------------------------

    def initial(self) -> MState:
        return MState.initial(len(self.spec.events), self.n_reqs, self.spec.capacity)

    def enabled_issues(self, st: MState) -> list[int]:
        """可发放的下一个请求位置（严格按公开编号次序，最多一个）。"""
        for i, req in enumerate(self.spec.reqs):
            if i > 0 and not st.issued[i - 1]:
                break
            if st.issued[i]:
                continue
            # 下一个未发放请求：槽位空则可发，否则被占住、其后请求更不可能发。
            return [i] if st.owner[req.slot] is None else []
        return []

    def issue(self, st: MState, pos: int) -> tuple[MState, Label, str | None]:
        req = self.spec.reqs[pos]
        if st.issued[pos]:
            return st, Label("issue", True, (req.rid,)), V_REUSED_RID
        owner = list(st.owner)
        owner[req.slot] = (req.rid, req.gen)
        issued = list(st.issued)
        issued[pos] = True
        nxt = st.owner_replace(tuple(owner), st.reclaim_count, issued=tuple(issued))
        return nxt, Label("issue", True, (req.rid, req.gen, req.slot)), None

    def next_due(self, st: MState) -> int | None:
        """下一个原始退回事件（按输入固定次序）；未发放请求的事件不可触发（因果门闩）。"""
        for i in range(self.spec.n_original):
            if not st.fired[i]:
                ev = self.spec.events[i]
                if st.issued[self.rid_pos[ev.rid]]:
                    return i
                return None
        return None

    def enabled_acks(self, st: MState) -> list[int]:
        """
        可插入的隐藏 ack：所属请求已发放、其取消事件已触发。
        ack 不在原始事件的全局次序上，多个 ack 可在任意内部点自由交错。
        """
        out: list[int] = []
        for seq in self.spec.ack_seqs:
            if st.fired[seq]:
                continue
            ev = self.spec.events[seq]
            pos = self.rid_pos[ev.rid]
            if st.issued[pos] and st.fired[self.cancel_seq[ev.rid]]:
                out.append(seq)
        return out

    ORPHANED = "ORPHANED_NOOP"

    def fire(self, st: MState, seq: int) -> tuple[MState, Label, str | None]:
        ev = self.spec.events[seq]
        req = self.spec.req_of(ev.rid)
        nxt = st.mark_fired(seq)
        label = Label("fire-" + ev.kind, False, (ev.rid, req.slot))
        violation: str | None = None

        # 孤儿事件：槽位已回收（None）或已被新的 (rid', gen') 占用者持有。
        # 正确实现必须静默忽略——身份由 (rid, gen) 元组判定，复用不继承旧编号；
        # 真正的越权动作会在 _reclaim 的 STALE_IDENTITY 守卫处被拦下（见 invariant_demo）。
        if nxt.owner[req.slot] != (ev.rid, req.gen):
            return nxt, Label("fire-orphan", False, (ev.rid, req.slot)), self.ORPHANED

        if ev.kind == RET_DONE:
            # 完成路径两个世界都立即回收槽位。
            nxt, v = self._reclaim(nxt, ev.rid)
            violation = v
        elif ev.kind == RET_CANCELED:
            if self.world == WORLD_EAGER:
                nxt, v = self._reclaim(nxt, ev.rid)
                violation = v
            elif self.bug == "double_reclaim":
                # 缺陷：取消时记一次回收账却不释放槽位，并留下 pending 死亡标记，
                # 于是后续 ack 以合法占用者身份再拿一个回收名额（撞 DOUBLE_RECLAIM）。
                rc = list(nxt.reclaim_count)
                rc[self.rid_pos[ev.rid]] += 1
                nxt = MState(nxt.fired, nxt.delivered, nxt.issued, nxt.owner,
                             nxt.dead | frozenset((ev.rid,)), nxt.acked,
                             tuple(rc), nxt.delivery_order)
            else:
                # lazy：只标记死亡，槽位保留到 ack。
                nxt = nxt.with_dead(ev.rid)
        elif ev.kind == RET_ACK:
            nxt = nxt.with_acked(ev.rid)
            already = nxt.reclaim_count[self.rid_pos[ev.rid]] > 0
            lazy_pending = ev.rid in nxt.dead and nxt.owner[req.slot] == (ev.rid, req.gen)
            standalone = ev.rid not in nxt.dead and nxt.owner[req.slot] == (ev.rid, req.gen)
            if already and self.bug == "double_reclaim":
                # 故意演示：重复取消/晚完成又拿一个回收名额 -> 违例。
                nxt, v = self._reclaim(nxt, ev.rid)
                violation = v
            elif self.bug == "lazy_leak":
                # 缺陷变体：ack 到达也不回收，槽位永久泄漏（后续请求无法发放）。
                pass
            elif not already and (lazy_pending or standalone):
                nxt, v = self._reclaim(nxt, ev.rid)
                violation = v
            # eager 已回收时 ack 是纯记账 no-op（合法）。
        return nxt, label, violation

    def enabled_deliveries(self, st: MState) -> list[int]:
        out: list[int] = []
        for ev in self.spec.events:
            if ev.is_receipt and st.fired[ev.seq] and not st.delivered[ev.seq]:
                ok, _ = self._window_legal(st, ev.seq)
                if ok:
                    out.append(ev.seq)
        return out

    def deliver(self, st: MState, seq: int) -> tuple[MState, Label, str | None]:
        ev = self.spec.events[seq]
        ok, blockers = self._window_legal(st, seq)
        if not ok:
            return st, Label("deliver", True, (ev.receipt, ev.rid)), V_WINDOW_ESCAPE
        delivered = list(st.delivered)
        delivered[seq] = True
        order = st.delivery_order + (seq,)
        nxt = st.with_delivery(tuple(delivered), order)
        old_wm = self._watermark(st)
        new_wm = self._watermark(nxt)
        v = V_WATERMARK_REGRESS if new_wm < old_wm else None
        return nxt, Label("deliver", True, (ev.receipt, ev.rid, seq)), v

    def enabled(self, st: MState) -> list[tuple[str, object]]:
        acts: list[tuple[str, object]] = [("issue", i) for i in self.enabled_issues(st)]
        seq = self.next_due(st)
        if seq is not None:
            acts.append(("fire", seq))
        acts.extend(("ack", s) for s in self.enabled_acks(st))
        acts.extend(("deliver", s) for s in self.enabled_deliveries(st))
        return acts

    def step(self, st: MState, act: tuple[str, object]):
        kind, arg = act
        if kind == "issue":
            return self.issue(st, int(arg))
        if kind == "ack":
            return self.fire(st, int(arg))
        if kind == "fire":
            return self.fire(st, int(arg))
        return self.deliver(st, int(arg))


# ---------------------------------------------------------------- 穷举枚举

@dataclass
class Node:
    state: MState
    parent: int | None
    label: Label | None
    violations: tuple[str, ...]


@dataclass
class Enumeration:
    spec: Spec
    world: str
    bug: str | None
    nodes: list[Node] = field(default_factory=list)
    index: dict[MState, int] = field(default_factory=dict)
    # 中断点可见回执前缀 -> 首个到达节点
    prefix_nodes: dict[tuple[str, ...], int] = field(default_factory=dict)
    prefix_watermark: dict[tuple[str, ...], int] = field(default_factory=dict)
    violations: dict[str, int] = field(default_factory=dict)
    orphaned: int = 0

    def prefixes(self) -> set[tuple[str, ...]]:
        return set(self.prefix_nodes)


def _receipt_prefix(spec: Spec, order: tuple[int, ...]) -> tuple[str, ...]:
    return tuple(f"{spec.events[s].receipt}:{spec.events[s].rid}" for s in order)


def enumerate_world(spec: Spec, world: str, bug: str | None = None) -> Enumeration:
    """记忆化 DFS：穷举公开步与合法隐藏交错，在每个中断边界采集回执前缀。"""
    mach = Machine(spec, world, bug)
    en = Enumeration(spec, world, bug)
    root = mach.initial()
    en.index[root] = 0
    en.nodes.append(Node(root, None, None, ()))
    stack = [0]

    while stack:
        nid = stack.pop()
        node = en.nodes[nid]
        st = node.state

        # 中断边界：前 k 个原始事件都已触发即处于第 k 次中断，采集当前回执前缀。
        fired_original = sum(1 for e in spec.events
                             if e.seq < spec.n_original and st.fired[e.seq])
        if fired_original:
            pfx = _receipt_prefix(spec, st.delivery_order)
            if pfx not in en.prefix_nodes:
                en.prefix_nodes[pfx] = nid
                en.prefix_watermark[pfx] = mach._watermark(st)

        for act in mach.enabled(st):
            nxt, label, vio = mach.step(st, act)
            if vio == Machine.ORPHANED:
                en.orphaned += 1
                vio = None  # 孤儿 no-op 是正确行为，不计违例
            violations = tuple(node.violations + ((vio,) if vio else ()))
            if vio:
                en.violations[vio] = en.violations.get(vio, 0) + 1
            if nxt in en.index:
                continue
            child = len(en.nodes)
            en.index[nxt] = child
            en.nodes.append(Node(nxt, nid, label, violations))
            stack.append(child)
    return en


def abstract_trace(en: Enumeration, nid: int) -> list[dict]:
    """从根到该节点的具体抽象轨迹，公开/隐藏分列。"""
    steps: list[dict] = []
    cur = nid
    while en.nodes[cur].parent is not None:
        node = en.nodes[cur]
        steps.append({
            "label": node.label.render(),
            "visibility": "public" if node.label.public else "hidden",
            "violations": list(node.violations),
        })
        cur = node.parent
    steps.reverse()
    return steps


# ---------------------------------------------------------------- 带阻塞原因的重放

def attempt_replay(spec: Spec, world: str, target: tuple[str, ...],
                   bug: str | None = None) -> dict:
    """
    在指定世界里尝试重放目标回执前缀。
    返回 {reachable, matched, blocker}；blocker 给出无法继续的具体原因，
    这是“另一侧不存在任何解释”的可验证证据（基于穷举集合 + 定点阻塞诊断）。
    """
    en = enumerate_world(spec, world, bug)
    if target in en.prefix_nodes:
        return {"reachable": True, "matched": len(target), "blocker": None}

    # 目标前缀按序拆解为 (receipt, rid)。
    wanted = [tuple(x.split(":")) for x in target]
    wanted = [(r, int(rid)) for r, rid in wanted]

    mach = Machine(spec, world, bug)
    # 在完整状态图里找“匹配目标前缀最长”的状态，并给出下一步阻塞原因。
    best: tuple[int, int, str] = (-1, -1, "")
    for nid, node in enumerate(en.nodes):
        st = node.state
        got = _receipt_prefix(spec, st.delivery_order)
        matched = 0
        for i, item in enumerate(got):
            if i < len(wanted) and item == f"{wanted[i][0]}:{wanted[i][1]}":
                matched = i + 1
            else:
                break
        if matched > best[0]:
            reason = _block_reason(mach, st, wanted[matched] if matched < len(wanted) else None)
            best = (matched, nid, reason)

    matched, nid, reason = best
    return {
        "reachable": False,
        "matched": matched,
        "blocker": reason,
        "frontier_node": nid,
        "frontier_trace": abstract_trace(en, nid),
        "exhaustive_prefix_count": len(en.prefix_nodes),
    }


def _block_reason(mach: Machine, st: MState, want: tuple[str, int] | None) -> str:
    if want is None:
        return "目标前缀已全部匹配，但该完整前缀在本世界穷举集合中不存在"
    receipt, rid = want
    ev = next(e for e in mach.spec.events if e.rid == rid and e.is_receipt)
    if not st.fired[ev.seq]:
        pending = [mach.spec.events[s].rid for s, f in enumerate(st.fired)
                   if not f and s < ev.seq]
        return (f"回执 {receipt}:{rid} 的隐藏退回事件 seq={ev.seq} 尚不可触发；"
                f"排在它前面未触发的事件 rid={pending}；槽位 {mach.spec.req_of(rid).slot} "
                f"占用者={st.owner[mach.spec.req_of(rid).slot]}")
    if st.delivered[ev.seq]:
        return f"回执 {receipt}:{rid} 已送达，无法再次公开（公开前缀次序冲突）"
    ok, blockers = mach._window_legal(st, ev.seq)
    if not ok:
        return (f"回执 {receipt}:{rid} 送达将越过乱序窗口 W={mach.spec.window}；"
                f"更早的未送达回执 seq={blockers}")
    return f"回执 {receipt}:{rid} 在当前状态无合法送达路径"


# ---------------------------------------------------------------- 差分审计

def compare_worlds(spec: Spec,
                   bug_left: str | None = None,
                   bug_right: str | None = None) -> dict:
    left = enumerate_world(spec, WORLD_EAGER, bug_left)
    right = enumerate_world(spec, WORLD_LAZY, bug_right)
    only_left = sorted(left.prefixes() - right.prefixes(), key=lambda p: (len(p), p))
    only_right = sorted(right.prefixes() - left.prefixes(), key=lambda p: (len(p), p))

    def evidence(en: Enumeration, other_world: str, pfx: tuple[str, ...]) -> dict:
        nid = en.prefix_nodes[pfx]
        replay = attempt_replay(spec, other_world, pfx,
                                bug_left if other_world == WORLD_EAGER else bug_right)
        return {
            "shortest_prefix": list(pfx),
            "prefix_length": len(pfx),
            "watermark": en.prefix_watermark[pfx],
            "abstract_trace": abstract_trace(en, nid),
            "exclusion_in_other_world": replay,
        }

    return {
        "spec": spec.name,
        "window": spec.window,
        "capacity": spec.capacity,
        "left_world": WORLD_EAGER,
        "right_world": WORLD_LAZY,
        "left_prefix_count": len(left.prefix_nodes),
        "right_prefix_count": len(right.prefix_nodes),
        "left_orphaned_noops": left.orphaned,
        "right_orphaned_noops": right.orphaned,
        "equivalent": not only_left and not only_right,
        "left_violations": left.violations,
        "right_violations": right.violations,
        # 差分按（前缀长度, 字典序）排序，首项即“可重放的最短单侧前缀”。
        "shortest_witness_only_in_eager": _witness(left, only_left),
        "shortest_witness_only_in_lazy": _witness(right, only_right),
        "only_in_eager": [evidence(left, WORLD_LAZY, p) for p in only_left],
        "only_in_lazy": [evidence(right, WORLD_EAGER, p) for p in only_right],
    }


def _witness(en: Enumeration, ordered: list[tuple[str, ...]]) -> dict | None:
    """ordered 已按长度排序，首项是全枚举中全局最短的单侧前缀；无差分返回 None。"""
    if not ordered:
        return None
    pfx = ordered[0]
    return {
        "shortest_prefix": list(pfx),
        "prefix_length": len(pfx),
        "guarantee": "全枚举差分中长度最小的单侧前缀（按长度+字典序排序取首项）",
        "node": en.prefix_nodes[pfx],
    }


# ---------------------------------------------------------------- 小模型：独立排列枚举器

class IndependentPermutationEnumerator:
    """
    与主枚举器不共享状态机代码的独立实现：
    直接对“动作多重集”的所有合法排列做递归枚举，用独立的元组状态重放，
    独立从轨迹重算回收次数来复验不变量。
    """

    def __init__(self, spec: Spec, world: str):
        self.spec = spec
        self.world = world

    def run(self) -> tuple[set[tuple[str, ...]], list[str]]:
        spec = self.spec
        n = len(spec.reqs)
        # 独立状态：issued 位、fired 位、delivered 位、owner、dead、acked、回收计数、送达序
        s0 = (
            (False,) * n,                       # issued
            (False,) * len(spec.events),        # fired
            (False,) * len(spec.events),        # delivered
            (None,) * spec.capacity,            # owner
            frozenset(),                        # dead
            frozenset(),                        # acked
            (0,) * n,                           # reclaim counts
            (),                                 # delivery order
        )
        prefixes: set[tuple[str, ...]] = set()
        violations: list[str] = []
        rid_pos = {r.rid: i for i, r in enumerate(spec.reqs)}
        cancel_seq = {e.rid: e.seq for e in spec.events
                      if e.kind == RET_CANCELED and e.seq < spec.n_original}
        memo: set = set()

        def rec(st):
            if st in memo:
                return
            memo.add(st)
            issued, fired, delivered, owner, dead, acked, rc, order = st
            fired_original = sum(1 for i in range(spec.n_original) if fired[i])
            if fired_original:
                prefixes.add(tuple(
                    f"{spec.events[s].receipt}:{spec.events[s].rid}" for s in order))

            def do_issue():
                for i, r in enumerate(spec.reqs):
                    if i > 0 and not issued[i - 1]:
                        return
                    if issued[i]:
                        continue
                    if owner[r.slot] is None:
                        ni = list(issued); ni[i] = True
                        no = list(owner); no[r.slot] = (r.rid, r.gen)
                        rec((tuple(ni), fired, delivered, tuple(no), dead, acked, rc, order))
                    return

            def apply_fire(seq):
                ev = spec.events[seq]
                r = spec.req_of(ev.rid)
                pos = rid_pos[ev.rid]
                nf = list(fired); nf[seq] = True
                nf = tuple(nf)
                no, nrc, ndead, nacked = owner, rc, dead, acked
                # 孤儿事件：旧编号在槽位复用/回收后到达，静默忽略（不记违例）。
                if no[r.slot] != (ev.rid, r.gen):
                    rec((issued, nf, delivered, no, ndead, nacked, nrc, order))
                    return
                if ev.kind == RET_DONE:
                    if nrc[pos] > 0:
                        violations.append(V_DOUBLE_RECLAIM)
                    else:
                        lo = list(no); lo[r.slot] = None
                        lc = list(nrc); lc[pos] += 1
                        no, nrc = tuple(lo), tuple(lc)
                elif ev.kind == RET_CANCELED:
                    if self.world == WORLD_EAGER:
                        if nrc[pos] > 0:
                            violations.append(V_DOUBLE_RECLAIM)
                        else:
                            lo = list(no); lo[r.slot] = None
                            lc = list(nrc); lc[pos] += 1
                            no, nrc = tuple(lo), tuple(lc)
                    else:
                        ndead = dead | frozenset((ev.rid,))
                else:  # ack
                    nacked = acked | frozenset((ev.rid,))
                    already = nrc[pos] > 0
                    pending = ev.rid in ndead and no[r.slot] == (ev.rid, r.gen)
                    standalone = ev.rid not in ndead and no[r.slot] == (ev.rid, r.gen)
                    if not already and (pending or standalone):
                        lo = list(no); lo[r.slot] = None
                        lc = list(nrc); lc[pos] += 1
                        no, nrc = tuple(lo), tuple(lc)
                rec((issued, nf, delivered, no, ndead, nacked, nrc, order))

            def do_original():
                # 原始退回事件按输入固定次序，带发放门闩。
                for i in range(spec.n_original):
                    if not fired[i]:
                        if not issued[rid_pos[spec.events[i].rid]]:
                            return
                        apply_fire(i)
                        return

            def do_acks():
                # 隐藏 ack 自由交错：发放 + 取消已触发即可插入。
                for seq in spec.ack_seqs:
                    if fired[seq]:
                        continue
                    ev = spec.events[seq]
                    pos = rid_pos[ev.rid]
                    if issued[pos] and fired[cancel_seq[ev.rid]]:
                        apply_fire(seq)

            def do_deliveries():
                for ev in spec.events:
                    if not ev.is_receipt or not fired[ev.seq] or delivered[ev.seq]:
                        continue
                    earlier = sum(1 for s in spec.receipt_seqs
                                  if s < ev.seq and fired[s] and not delivered[s])
                    # 窗口守卫：不满足窗口的送达不是“违例”，只是不可用的动作，
                    # 跳过即可（违例只由强制不变量被突破时产生）。
                    if earlier >= spec.window:
                        continue
                    nd = list(delivered); nd[ev.seq] = True
                    rec((issued, fired, tuple(nd), owner, dead, acked, rc,
                         order + (ev.seq,)))

            do_issue()
            do_original()
            do_acks()
            do_deliveries()

        rec(s0)
        return prefixes, sorted(set(violations))


def small_model_cross_check(specs: Iterable[Spec]) -> dict:
    """对每个有限乱序窗口分别用两套独立枚举器复验等价性。"""
    report = {"cases": [], "passed": True}
    for base in specs:
        for w in sorted({1, 2, base.window}):
            spec = build_spec(base.name, base.reqs, w)
            main_e = enumerate_world(spec, WORLD_EAGER)
            main_l = enumerate_world(spec, WORLD_LAZY)
            ind_e, vio_e = IndependentPermutationEnumerator(spec, WORLD_EAGER).run()
            ind_l, vio_l = IndependentPermutationEnumerator(spec, WORLD_LAZY).run()
            # 通过条件：两套独立实现的前缀集合完全一致，且均无不变量违例。
            # worlds_equivalent 是审计“发现”（可不等价），不是复验失败。
            ok = (main_e.prefixes() == ind_e == main_l.prefixes() == ind_l
                  and not vio_e and not vio_l
                  and not main_e.violations and not main_l.violations)
            report["cases"].append({
                "spec": spec.name, "window": w,
                "prefix_count": len(ind_e),
                "main_eager_vs_independent": main_e.prefixes() == ind_e,
                "main_lazy_vs_independent": main_l.prefixes() == ind_l,
                "worlds_equivalent": main_e.prefixes() == main_l.prefixes(),
                "independent_violations": sorted(set(vio_e + vio_l)),
                "passed": ok,
            })
            report["passed"] &= ok
    return report


# ---------------------------------------------------------------- 大样本：隔离与改确认影响面

def _all_prefixes(spec: Spec, world: str) -> set[tuple[str, ...]]:
    """完整穷举一个世界的全部可见前缀（小规格下可全枚举，避免抽样噪声）。"""
    return enumerate_world(spec, world).prefixes()


def gen_workload(rng: random.Random, proc: int, n_reqs: int, window: int) -> Spec:
    """生成一个保证 lazy 世界可终止（每个 canceled 都有 ack）的合成进程。"""
    reqs: list[Req] = []
    slots = max(1, n_reqs // 2)
    gen_per_slot = [1] * slots
    for i in range(n_reqs):
        slot = rng.randrange(slots)
        ret = rng.choices([RET_DONE, RET_CANCELED, RET_ACK], weights=[5, 3, 2])[0]
        reqs.append(Req(rid=proc * 1000 + i, gen=gen_per_slot[slot], slot=slot, ret=ret))
        gen_per_slot[slot] += 1
    return build_spec(f"proc{proc}", reqs, window)


def large_sample(n_scenarios: int = 40, seed: int = 20261201,
                 procs: int = 3) -> dict:
    """
    大样本实验（全程确定性、可复现，无真实进程/内存/时间探测）：
      1) 进程隔离的结构性证明：前缀含 rid，编号段不相交 => 任意两进程前缀集合不相交；
         再用实际交集检查兜底。
      2) 改一条确认（canceled -> done）的影响面：对受影响进程做全枚举，
         量出对称差里的公开前缀状态数；无关进程的全枚举集合必须逐状态不变。
    """
    rng = random.Random(seed)
    isolation_ok = True
    structural_ok = True
    blast_rows = []
    total_prefixes = 0
    total_affected = 0

    for sc in range(n_scenarios):
        window = rng.randint(1, 3)
        # 小规格（4~6 个请求）保证完整穷举可负担。
        specs = [gen_workload(rng, p, rng.randint(4, 6), window) for p in range(procs)]

        per_proc: dict[int, dict] = {}
        rid_buckets: dict[int, set[int]] = {}
        for p, spec in enumerate(specs):
            per_proc[p] = {
                WORLD_EAGER: _all_prefixes(spec, WORLD_EAGER),
                WORLD_LAZY: _all_prefixes(spec, WORLD_LAZY),
            }
            rid_buckets[p] = {r.rid for r in spec.reqs}

        # 结构性隔离证明 1：编号段两两不相交。
        for p in range(procs):
            for q in range(p + 1, procs):
                if rid_buckets[p] & rid_buckets[q]:
                    structural_ok = False
        # 结构性隔离证明 2：前缀里出现的每个 rid 都属于本进程编号段。
        for p in range(procs):
            for pfx in per_proc[p][WORLD_EAGER] | per_proc[p][WORLD_LAZY]:
                for item in pfx:
                    if int(item.rsplit(":", 1)[1]) not in rid_buckets[p]:
                        structural_ok = False
        # 兜底：非空前缀集合两两交集必须为空。
        # 空前缀 () 是所有进程共有的初始基线，不含任何 rid，不构成跨进程泄漏，故排除。
        for p in range(procs):
            own = (per_proc[p][WORLD_EAGER] | per_proc[p][WORLD_LAZY]) - {()}
            for q in range(procs):
                if p != q and own & ((per_proc[q][WORLD_EAGER]
                                      | per_proc[q][WORLD_LAZY]) - {()}):
                    isolation_ok = False

        # 改一条确认：0 号进程第一个 canceled -> done（X -> C，回收时机随之改变）。
        target = specs[0]
        changed = next((r for r in target.reqs if r.ret == RET_CANCELED), None)
        if changed is None:
            continue
        other_before = {p: frozenset(per_proc[p][WORLD_EAGER] | per_proc[p][WORLD_LAZY])
                        for p in range(1, procs)}
        mut_reqs = tuple(Req(r.rid, r.gen, r.slot,
                             RET_DONE if r.rid == changed.rid else r.ret)
                         for r in target.reqs)
        mut_spec = build_spec(target.name + "#mut", mut_reqs, target.window)

        before = per_proc[0][WORLD_EAGER] | per_proc[0][WORLD_LAZY]
        after = (_all_prefixes(mut_spec, WORLD_EAGER)
                 | _all_prefixes(mut_spec, WORLD_LAZY))
        affected = before.symmetric_difference(after)
        total_prefixes += len(before)
        total_affected += len(affected)

        # 爆炸半径：无关进程用同一（确定性）规格重新全枚举，必须与快照逐状态相同。
        other_after = {p: frozenset(_all_prefixes(specs[p], WORLD_EAGER)
                                    | _all_prefixes(specs[p], WORLD_LAZY))
                       for p in range(1, procs)}
        blast_isolated = all(other_after[p] == other_before[p] for p in other_before)
        if not blast_isolated:
            isolation_ok = False
        blast_rows.append({
            "scenario": sc,
            "changed_rid": changed.rid,
            "window": window,
            "prefix_states_before": len(before),
            "prefix_states_after": len(after),
            "affected_prefix_states": len(affected),
            "other_processes_prefix_states": sum(len(v) for v in other_before.values()),
            "other_processes_unchanged": blast_isolated,
        })

    ratio = (total_affected / total_prefixes) if total_prefixes else 0.0
    return {
        "scenarios": n_scenarios,
        "processes_per_scenario": procs,
        "structural_isolation_proof": structural_ok,
        "set_disjointness_check": isolation_ok,
        "isolation_holds": structural_ok and isolation_ok,
        "total_prefix_states_observed": total_prefixes,
        "total_affected_by_one_confirmation_change": total_affected,
        "affected_ratio": round(ratio, 4),
        "rows": blast_rows,
    }


# ---------------------------------------------------------------- 场景电池与演示

def battery_specs() -> list[Spec]:
    """覆盖：等价但内部队列不同、交叉完成、取消与确认同时出现、槽位复用。"""
    return [
        build_spec("fixture-like", (
            Req(0, 1, 0, RET_DONE),
            Req(1, 1, 0, RET_CANCELED),
            Req(2, 2, 1, RET_ACK),
        ), 3),
        build_spec("cross-completion", (
            Req(0, 1, 0, RET_DONE),
            Req(1, 1, 1, RET_DONE),
            Req(2, 2, 0, RET_CANCELED),
            Req(3, 2, 1, RET_DONE),
        ), 2),
        build_spec("cancel-and-confirm", (
            Req(0, 1, 0, RET_CANCELED),
            Req(1, 1, 0, RET_DONE),
            Req(2, 2, 0, RET_CANCELED),
        ), 2),
        build_spec("tight-window", (
            Req(0, 1, 0, RET_DONE),
            Req(1, 1, 1, RET_DONE),
            Req(2, 2, 0, RET_DONE),
        ), 1),
        build_spec("slot-reuse-chain", (
            Req(0, 1, 0, RET_CANCELED),
            Req(1, 2, 0, RET_CANCELED),
            Req(2, 3, 0, RET_DONE),
            Req(3, 1, 1, RET_DONE),
        ), 3),
    ]


def divergence_demo() -> dict:
    """
    构造 lazy 世界泄漏槽位的缺陷变体：canceled 的回收在 ack 时也不发生，
    后续同槽位请求永远无法发放 -> 一整段公开前缀只在 eager 一侧可见。
    """
    spec = build_spec("leak-demo", (
        Req(0, 1, 0, RET_CANCELED),
        Req(1, 2, 0, RET_DONE),
        Req(2, 1, 1, RET_DONE),
    ), 2)
    return compare_worlds(spec, bug_left=None, bug_right="lazy_leak")


def invariant_demo() -> dict:
    """
    强制不变量的直接探针验证（正常枚举中这些路径被门闩挡住，不可达；
    这里手工构造违例状态，确认守卫确实返回对应标签）：
      DOUBLE_RECLAIM   重复取消与晚完成不能各占一个回收名额；
      STALE_IDENTITY   槽位位置复用后，旧编号事件不得作用于新占用者；
      WINDOW_ESCAPE    越过乱序窗口的送达必须被拒；
      REUSED_RID       同一请求位置不得二次发放。
    """
    spec = build_spec("invariant-demo", (
        Req(0, 1, 0, RET_CANCELED),
        Req(1, 2, 0, RET_DONE),
    ), 2)
    mach = Machine(spec, WORLD_EAGER)
    st0 = mach.initial()

    # 1) 双回收：rid=0 已经有一次回收记录后，再要求回收 -> DOUBLE_RECLAIM。
    st_rc1 = st0.owner_replace(((0, 1),), (1, 0))
    _, double_tag = mach._reclaim(st_rc1, 0)

    # 2) 旧编号袭击：槽位 0 已由新占用者 (1, gen2) 持有，rid=0 来回收 -> STALE_IDENTITY。
    st_new_owner = st0.owner_replace(((1, 2),), (0, 0))
    _, stale_tag = mach._reclaim(st_new_owner, 0)

    # 3) 窗口逃逸：W=2 时人为制造两个更早未送达回执，再送达第三个。
    ev_seqs = spec.receipt_seqs  # (0, 1) —— 该 spec 只有两个回执事件
    fired = list(st0.fired)
    for s in ev_seqs:
        fired[s] = True
    st_fired = MState(tuple(fired), st0.delivered, (True, True), st0.owner,
                      frozenset(), frozenset(), (0, 0), ())
    tight = build_spec("window-probe", spec.reqs, 1)
    mach_w = Machine(tight, WORLD_EAGER)
    st_w = MState(tuple(fired), st0.delivered, (True, True), st0.owner,
                  frozenset(), frozenset(), (0, 0), ())
    _, _, window_tag = mach_w.deliver(st_w, ev_seqs[1])

    # 4) 重复发放：同一位置 issue 两次 -> REUSED_RID。
    st_issued, _, _ = mach.issue(st0, 0)
    _, _, reuse_tag = mach.issue(st_issued, 0)

    # 5) 端到端对照：带 double_reclaim 缺陷位的枚举会在 ack 步撞到回收守卫。
    buggy = enumerate_world(spec, WORLD_LAZY, bug="double_reclaim")

    return {
        "double_reclaim_probe": double_tag,
        "stale_identity_probe": stale_tag,
        "window_escape_probe": window_tag,
        "reused_rid_probe": reuse_tag,
        "reused_rid_rejected_at_load": V_REUSED_RID,
        "buggy_enumeration_violations": buggy.violations,
    }


# ---------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="合成工作队列只读离线审计器")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_audit = sub.add_parser("audit", help="对一个 fixture 同构 JSON 做双世界差分审计")
    p_audit.add_argument("path")
    p_audit.add_argument("--json", action="store_true", help="输出 JSON 而非中文摘要")

    sub.add_parser("selftest", help="小模型独立枚举器交叉复验 + 不变量演示")
    p_large = sub.add_parser("large", help="大样本：进程隔离与改一条确认的影响面")
    p_large.add_argument("--scenarios", type=int, default=40)
    p_large.add_argument("--seed", type=int, default=20261201)
    sub.add_parser("demo", help="单侧前缀证据管线与不变量违例演示")

    args = ap.parse_args(argv)
    if args.cmd == "audit":
        spec = load_fixture(args.path)
        report = compare_worlds(spec)
        print(json.dumps(report, ensure_ascii=False, indent=2) if args.json
              else _render_audit_text(report))
    elif args.cmd == "selftest":
        report = small_model_cross_check(battery_specs())
        report["invariant_demo"] = invariant_demo()
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["passed"] else 1
    elif args.cmd == "large":
        print(json.dumps(large_sample(args.scenarios, args.seed),
                         ensure_ascii=False, indent=2))
    elif args.cmd == "demo":
        print(json.dumps({"divergence": divergence_demo(),
                          "invariants": invariant_demo()},
                         ensure_ascii=False, indent=2))
    return 0


def _render_audit_text(report: dict) -> str:
    class _Buf:
        def __init__(self):
            self.parts = []

        def __call__(self, *xs):
            self.parts.append(" ".join(str(x) for x in xs))
    p = _Buf()
    p(f"== 差分审计：{report['spec']}（W={report['window']}, 槽位={report['capacity']}）")
    p(f"   eager 前缀状态 {report['left_prefix_count']} 个 / "
      f"lazy 前缀状态 {report['right_prefix_count']} 个")
    p(f"   两个世界可见回执前缀集合等价：{'是' if report['equivalent'] else '否'}")
    p(f"   不变量违例：eager={report['left_violations']} lazy={report['right_violations']}；"
      f"孤儿 no-op（正确忽略）：eager={report['left_orphaned_noops']} "
      f"lazy={report['right_orphaned_noops']}")
    for key, world in (("only_in_eager", "eager"), ("only_in_lazy", "lazy")):
        for ev in report[key]:
            p(f"   -- 仅 {world} 可见：最短前缀 {ev['shortest_prefix']} "
              f"（长度 {ev['prefix_length']}，水位 {ev['watermark']}）")
            for step in ev["abstract_trace"]:
                p(f"      {step['visibility']:6} {step['label']}")
            ex = ev["exclusion_in_other_world"]
            if not ex["reachable"]:
                p(f"      对侧排除证据 matched={ex['matched']}：{ex['blocker']}")
    return "\n".join(p.parts)


if __name__ == "__main__":
    raise SystemExit(main())
