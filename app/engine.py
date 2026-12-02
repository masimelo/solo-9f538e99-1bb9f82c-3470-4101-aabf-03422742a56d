"""IGMPv2 退组演练 —— 确定性离散拍（beat）模拟引擎。

场景
----
一台组播交换机挂着两个端口，每个端口后面接若干解码器（IGMPv2 主机）。
三路视频组播（G1/G2/G3）持续推流，交换机按端口当前的组成员关系向本地端口
转发“UDP 探测包”（每路流、每拍一个包），网页逐拍展示每个端口实际收到的
本地 UDP 探测包。

IGMPv2 退组模型（RFC 2236 简化模型）
-------------------------------------
* 解码器主动入组时，发送 IGMPv2 Membership Report（成员报告，V2 报文）。
* 解码器退组时，发送 IGMPv2 Leave Group（退组报文，目的地址 224.0.0.2）。
* 交换机收到退组报文后，对该端口该组发送 Group-Specific Query（组成员查询），
  每拍每端口最多只发一次查询；若同一拍同一端口有多个组退组，则合并为一次
  General Query（通用查询），手工发起的查询也计入同一配额。
* 等待应答期间交换机继续转发该组流量；若查询窗口结束时仍没有收到本端口、
  本组的成员报告，才停止转发。窗口固定 3 拍：退组发生在第 T 拍，第 T、T+1
  拍继续转发，最迟第 T+2 拍（退组后第三拍）停发。
* 查询应答遵守 IGMPv2 报告抑制：同一端口同一组，只有编号最小的解码器应答。
* 窗口内解码器重新入组，立即恢复转发，不产生中断。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from threading import Lock
from typing import Optional

# ---------------------------------------------------------------------------
# 预置拓扑：两个端口、三路视频组播、样例解码器
# ---------------------------------------------------------------------------

GROUPS = [
    {"id": "G1", "name": "新闻频道", "addr": "239.1.1.1"},
    {"id": "G2", "name": "体育频道", "addr": "239.1.1.2"},
    {"id": "G3", "name": "影视频道", "addr": "239.1.1.3"},
]

PORTS = [
    {"id": "P1", "name": "交换端口 1"},
    {"id": "P2", "name": "交换端口 2"},
]

# 解码器预置订阅关系。D1/D2 同端口同组，专门用来演示“退组后还有人在看”。
DECODERS = [
    {"id": "D1", "port": "P1", "subs": ["G1", "G2"]},
    {"id": "D2", "port": "P1", "subs": ["G1"]},
    {"id": "D3", "port": "P2", "subs": ["G2", "G3"]},
]

# 退组查询窗口长度（拍）。退组发生在第 T 拍，窗口覆盖第 T、T+1、T+2 拍，
# 第 T+2 拍结束时若无报告则停发，即“最迟退组后第三拍停发”。
LEAVE_WINDOW_BEATS = 3

ALL_GROUPS = "*"  # General Query 的目标组占位符


@dataclass
class Event:
    """一拍之内发生的协议事件，按时间顺序记录。"""

    beat: int
    kind: str          # join | leave | query | report | fwd-on | fwd-off | info
    port: str
    group: Optional[str]
    actor: str         # 产生事件的主体：交换机 / 解码器 / 系统
    text: str


@dataclass
class Packet:
    """交换机向某个本地端口实际转发的 UDP 探测包。"""

    beat: int
    port: str
    group: str
    dst: str


@dataclass
class QueryRec:
    """某一拍交换机发出的查询记录。"""

    beat: int
    port: str
    scope: str         # 组号 = 组成员查询；ALL_GROUPS = 通用查询
    reason: str        # leave | manual
    deadline: int      # 窗口截止拍（该拍结束仍无报告则停发）


@dataclass
class PendingState:
    """端口-组的退组等待窗口状态。"""

    deadline: int
    query_beat: int


@dataclass
class Engine:
    """线程安全的单例模拟引擎（Flask 多线程下用锁保护）。"""

    lock: Lock = field(default_factory=Lock)
    beat: int = 0
    # subs[decoder_id] = set(group_id)
    subs: dict[str, set[str]] = field(default_factory=dict)
    # fwd[(port, group)] = "on" | "pending" | "off"
    fwd: dict[tuple[str, str], str] = field(default_factory=dict)
    pending: dict[tuple[str, str], PendingState] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)
    packets: list[Packet] = field(default_factory=list)
    queries_by_beat: dict[int, list[QueryRec]] = field(default_factory=dict)
    op_queue: list[dict] = field(default_factory=list)
    last_reset: int = 0

    def __post_init__(self) -> None:
        self.reset()

    # ------------------------------------------------------------------
    # 初始化 / 复位
    # ------------------------------------------------------------------

    def reset(self) -> None:
        with self.lock:
            self._reset_locked()

    def _reset_locked(self) -> None:
        self.beat = 0
        self.subs = {d["id"]: set(d["subs"]) for d in DECODERS}
        self.fwd = {}
        self.pending = {}
        self.events = []
        self.packets = []
        self.queries_by_beat = {}
        self.op_queue = []
        self.last_reset += 1

        # 预置订阅：所有被订阅的 (端口, 组) 初始即转发，解码器上报告。
        for d in DECODERS:
            for g in d["subs"]:
                key = (d["port"], g)
                if key not in self.fwd:
                    self.fwd[key] = "on"
                    self._emit(
                        0, "fwd-on", d["port"], g, "交换机",
                        f"端口 {d['port']} 收到 {g} 的成员报告，开始转发 {g} 流量",
                    )
        # 第 0 拍：预置解码器各自发送主动成员报告（报告抑制只发生在应答查询时）。
        for d in DECODERS:
            for g in d["subs"]:
                self._emit(
                    0, "report", d["port"], g, d["id"],
                    f"解码器 {d['id']} 主动发送成员报告（加入 {g}）",
                )
        self._emit(0, "info", "-", None, "系统",
                   "初始化完成：第 1 拍起交换机按当前成员关系转发 UDP 探测包")

    # ------------------------------------------------------------------
    # 对外操作（网页按钮），全部进入操作队列，在下一拍开头统一处理
    # ------------------------------------------------------------------

    def join(self, decoder_id: str, group_id: str) -> None:
        with self.lock:
            self._validate(decoder_id, group_id)
            self.op_queue.append({"op": "join", "decoder": decoder_id, "group": group_id})

    def leave(self, decoder_id: str, group_id: str) -> None:
        with self.lock:
            self._validate(decoder_id, group_id)
            self.op_queue.append({"op": "leave", "decoder": decoder_id, "group": group_id})

    def manual_query(self, port_id: str, scope: str) -> None:
        """手工查询：scope 为组号（组成员查询）或 ALL_GROUPS（通用查询）。"""
        with self.lock:
            if port_id not in {p["id"] for p in PORTS}:
                raise ValueError(f"未知端口 {port_id}")
            if scope != ALL_GROUPS and scope not in {g["id"] for g in GROUPS}:
                raise ValueError(f"未知组播组 {scope}")
            self.op_queue.append({"op": "query", "port": port_id, "scope": scope})

    def _validate(self, decoder_id: str, group_id: str) -> None:
        if decoder_id not in {d["id"] for d in DECODERS}:
            raise ValueError(f"未知解码器 {decoder_id}")
        if group_id not in {g["id"] for g in GROUPS}:
            raise ValueError(f"未知组播组 {group_id}")

    # ------------------------------------------------------------------
    # 推进一步（一拍）
    # ------------------------------------------------------------------

    def tick(self) -> None:
        with self.lock:
            self._tick_locked()

    def _tick_locked(self) -> None:
        b = self.beat + 1
        self.beat = b
        ops, self.op_queue = self.op_queue, []

        # --- 步骤 1：处理入组 / 退组操作 ---------------------------------
        # leave_requests[port] = set(退组涉及的组)；manual[port] = scope 或 None
        leave_requests: dict[str, set[str]] = {}
        manual: dict[str, Optional[str]] = {}
        for op in ops:
            if op["op"] == "join":
                self._apply_join(b, op["decoder"], op["group"])
            elif op["op"] == "leave":
                self._apply_leave(b, op["decoder"], op["group"], leave_requests)
            else:  # 手工查询意图，先记下，稍后与退组触发的查询合并配额
                port = op["port"]
                if port not in manual:
                    manual[port] = op["scope"]
                else:
                    self._emit(b, "info", port, None, "系统",
                               f"端口 {port} 本拍查询配额已占用，"
                               f"手工查询（{self._scope_text(op['scope'])}）被抑制")

        # --- 步骤 2：合并本拍查询，严格每端口每拍最多一次 ----------------
        for port in {p["id"] for p in PORTS}:
            leaves = leave_requests.get(port, set())
            man = manual.get(port)  # None = 本拍没有成功排队的手工查询
            scope, reason = None, None
            if leaves:
                # 退组触发的查询优先；同拍多个组退组 -> 合并成一次通用查询
                scope = next(iter(leaves)) if len(leaves) == 1 else ALL_GROUPS
                reason = "leave"
                if man is not None:
                    self._emit(b, "info", port, None, "系统",
                               f"端口 {port} 本拍已有退组触发的查询，"
                               f"手工查询（{self._scope_text(man)}）被合并/抑制")
            elif man is not None:
                scope, reason = man, "manual"
            if scope is None:
                continue

            deadline = b + LEAVE_WINDOW_BEATS - 1
            q = QueryRec(b, port, scope, reason, deadline)
            self.queries_by_beat.setdefault(b, []).append(q)
            self._emit(b, "query", port, scope if scope != ALL_GROUPS else None, "交换机",
                       f"交换机向端口 {port} 发送{self._scope_text(scope)}"
                       f"（{'退组触发' if reason == 'leave' else '手工发起'}），"
                       f"应答窗口截止第 {deadline} 拍")

            # 打开/刷新相关组的等待窗口；等待期间继续转发
            targets = [scope] if scope != ALL_GROUPS else [g["id"] for g in GROUPS]
            for g in targets:
                key = (port, g)
                if self.fwd.get(key) == "on":
                    self.fwd[key] = "pending"
                    self.pending[key] = PendingState(deadline=deadline, query_beat=b)
                # off 的组不会被查询重新打开，必须靠成员报告（重新入组）恢复

        # --- 步骤 3：解码器应答上一拍的查询（IGMPv2 报告抑制） -----------
        for q in self.queries_by_beat.get(b - 1, []):
            wanted = [g["id"] for g in GROUPS] if q.scope == ALL_GROUPS else [q.scope]
            for g in wanted:
                members = sorted(
                    d["id"] for d in DECODERS
                    if d["port"] == q.port and g in self.subs[d["id"]]
                )
                if not members:
                    continue
                responder = members[0]  # 同一端口同一组只有编号最小的主机应答
                self._emit(b, "report", q.port, g, responder,
                           f"解码器 {responder} 应答{self._scope_text(q.scope)}，"
                           f"发送成员报告（{g} 仍有成员）"
                           + (f"，同组其余主机 {', '.join(members[1:])} 抑制报告"
                              if len(members) > 1 else ""))
                key = (q.port, g)
                if key in self.pending:
                    self.pending.pop(key)
                    self.fwd[key] = "on"
                    self._emit(b, "fwd-on", q.port, g, "交换机",
                               f"端口 {q.port} 在窗口内收到 {g} 的成员报告，"
                               f"保持/恢复转发")

        # --- 步骤 4：窗口到期检查（窗口结束仍无本端口本组报告则停发） ----
        for (port, g), st in list(self.pending.items()):
            if st.deadline == b:
                self.pending.pop((port, g))
                self.fwd[(port, g)] = "off"
                self._emit(b, "fwd-off", port, g, "交换机",
                           f"端口 {port} 的 {g} 查询窗口结束（第 {st.query_beat}～"
                           f"{b} 拍），未收到本端口本组的成员报告，停止转发")

        # --- 步骤 5：按当前成员关系转发本拍 UDP 探测包 -------------------
        for g in GROUPS:
            for p in PORTS:
                if self.fwd.get((p["id"], g["id"])) in ("on", "pending"):
                    self.packets.append(Packet(b, p["id"], g["id"], g["addr"]))

    def _apply_join(self, beat: int, decoder_id: str, group_id: str) -> None:
        d = next(d for d in DECODERS if d["id"] == decoder_id)
        port = d["port"]
        key = (port, group_id)
        if group_id in self.subs[decoder_id]:
            self._emit(beat, "info", port, group_id, decoder_id,
                       f"解码器 {decoder_id} 已在组 {group_id} 中，重复入组被忽略")
            return
        self.subs[decoder_id].add(group_id)
        self._emit(beat, "join", port, group_id, decoder_id,
                   f"解码器 {decoder_id} 加入组 {group_id}，发送成员报告")
        self._emit(beat, "report", port, group_id, decoder_id,
                   f"解码器 {decoder_id} 主动发送成员报告（加入 {group_id}）")
        state = self.fwd.get(key)
        if state == "pending":
            # 窗口内重新入组：流从未中断，直接撤销等待状态
            self.pending.pop(key, None)
            self.fwd[key] = "on"
            self._emit(beat, "fwd-on", port, group_id, "交换机",
                       f"端口 {port} 在退组窗口内重新收到 {group_id} 成员报告，"
                       f"继续转发（流量未中断）")
        elif state in (None, "off"):
            self.fwd[key] = "on"
            self.pending.pop(key, None)
            self._emit(beat, "fwd-on", port, group_id, "交换机",
                       f"端口 {port} 恢复 {group_id} 转发")

    def _apply_leave(self, beat: int, decoder_id: str, group_id: str,
                     leave_requests: dict[str, set[str]]) -> None:
        d = next(d for d in DECODERS if d["id"] == decoder_id)
        port = d["port"]
        if group_id not in self.subs[decoder_id]:
            self._emit(beat, "info", port, group_id, decoder_id,
                       f"解码器 {decoder_id} 不在组 {group_id} 中，退组被忽略")
            return
        self.subs[decoder_id].discard(group_id)
        self._emit(beat, "leave", port, group_id, decoder_id,
                   f"解码器 {decoder_id} 退出组 {group_id}，发送退组报文（224.0.0.2）")
        key = (port, group_id)
        if self.fwd.get(key) == "on":
            # 还有别的成员本拍稍后应答查询即可；先进入等待窗口，期间照常转发
            leave_requests.setdefault(port, set()).add(group_id)
        elif self.fwd.get(key) == "pending":
            # 已有退组查询在等待应答，不重复发查询，由现有窗口决定是否停发
            self._emit(beat, "info", port, group_id, "系统",
                       f"端口 {port} 的 {group_id} 正处于退组查询窗口，"
                       f"不重复发起查询，窗口结束仍无报告即停发")
        else:
            self._emit(beat, "info", port, group_id, "系统",
                       f"端口 {port} 的 {group_id} 当前未在转发，退组不触发查询")

    # ------------------------------------------------------------------
    # 快照（给网页渲染）
    # ------------------------------------------------------------------

    def snapshot(self) -> dict:
        with self.lock:
            group_ids = [g["id"] for g in GROUPS]
            # 转发矩阵
            matrix = {}
            for p in PORTS:
                matrix[p["id"]] = {}
                for g in group_ids:
                    state = self.fwd.get((p["id"], g), "off")
                    st = self.pending.get((p["id"], g))
                    matrix[p["id"]][g] = {
                        "state": state,
                        "deadline": st.deadline if st else None,
                    }
            # 每端口每组的成员解码器
            membership = {p["id"]: {g: [] for g in group_ids} for p in PORTS}
            for d in DECODERS:
                for g in group_ids:
                    if g in self.subs[d["id"]]:
                        membership[d["port"]][g].append(d["id"])
            # 最近的包（默认展示全部，前端可折叠）
            packets = [
                {"beat": pk.beat, "port": pk.port, "group": pk.group, "dst": pk.dst}
                for pk in self.packets
            ]
            events = [
                {"beat": e.beat, "kind": e.kind, "port": e.port,
                 "group": e.group, "actor": e.actor, "text": e.text}
                for e in self.events
            ]
            queries = [
                {"beat": q.beat, "port": q.port,
                 "scope": q.scope if q.scope != ALL_GROUPS else "ALL",
                 "reason": q.reason, "deadline": q.deadline}
                for bq in self.queries_by_beat.values() for q in bq
            ]
            return {
                "beat": self.beat,
                "groups": GROUPS,
                "ports": PORTS,
                "decoders": [
                    {"id": d["id"], "port": d["port"],
                     "subs": sorted(self.subs[d["id"]])}
                    for d in DECODERS
                ],
                "matrix": matrix,
                "membership": membership,
                "packets": packets,
                "events": events,
                "queries": queries,
                "queued_ops": list(self.op_queue),
                "window_beats": LEAVE_WINDOW_BEATS,
            }

    # ------------------------------------------------------------------
    # 小工具
    # ------------------------------------------------------------------

    def _emit(self, beat: int, kind: str, port: str, group: Optional[str],
              actor: str, text: str) -> None:
        self.events.append(Event(beat, kind, port, group, actor, text))

    @staticmethod
    def _scope_text(scope: str) -> str:
        if scope == ALL_GROUPS:
            return "通用查询（所有组）"
        return f"组成员查询（{scope}）"
