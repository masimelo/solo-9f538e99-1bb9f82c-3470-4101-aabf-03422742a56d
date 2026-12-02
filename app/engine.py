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

# 首页 / 日常操作默认只下发最近这么多拍的逐包探测记录；更早的历史用区间查询。
PACKET_SNAPSHOT_BEATS = 20

# 区间查询中“尚未推进”最多展示当前拍之后的这么多拍，防止超大止拍回传巨量拍号。
PENDING_FUTURE_BEATS = 1000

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
    """交换机向某个本地端口实际转发的 UDP 探测包（只读展开视图）。"""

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
class PacketRun:
    """某一路（端口-组）连续收到探测包的拍区间 [start, end]（闭区间）。

    `end` 为 None 表示当前仍在转发。引擎每拍实际生成探测包时只在“开始/停止”
    两个时刻各记一次，不逐拍展开，因此记录量只随各路收包状态的变化增长，
    与演练总拍数无关。停发与恢复都不会改写已记录的历史区间。
    """

    start: int
    end: Optional[int] = None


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
    # 每路（端口-组）的实收探测包按连续拍区间压缩存储，不逐拍逐包记录。
    runs: dict[tuple[str, str], list[PacketRun]] = field(default_factory=dict)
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
        self.runs = {}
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
        # 记录以引擎每拍的实际转发决定为准：只在状态变化时开/关压缩区间，
        # 区间本身代表其间每一拍都实际生成了一个探测包。
        self._record_forwarding(b)

    def _record_forwarding(self, beat: int) -> None:
        """按本拍各端口-组的实际转发决定维护压缩后的收包区间。

        每路只在“开始收包 / 停发”两个时刻各记一次，不逐拍展开；停发与恢复
        都不改写早先的收包结果，复位后只保留新一轮（runs 清空）。
        """
        for g in GROUPS:
            for p in PORTS:
                key = (p["id"], g["id"])
                forwarding = self.fwd.get(key) in ("on", "pending")
                runs = self.runs.setdefault(key, [])
                last = runs[-1] if runs else None
                if forwarding and (last is None or last.end is not None):
                    # 有包可发，且上一段已结束（或从未开始）：开新一段
                    runs.append(PacketRun(beat, None))
                elif not forwarding and last is not None and last.end is None:
                    # 本拍停发：封上当前段；不追加记录，旧包结果保持不变
                    last.end = beat - 1
                # 持续无包时无需记录：区间之间的空拍天然代表“未收到”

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
    # 兼容视图：把压缩区间按需展开成逐包列表（字段与原引擎一致）
    # ------------------------------------------------------------------

    @property
    def packets(self) -> list[Packet]:
        """当前一轮全部逐包记录的只读展开（等价于旧的 packets 列表）。"""
        with self.lock:
            return [
                Packet(pk["beat"], pk["port"], pk["group"], pk["dst"])
                for pk in self._packets_locked(1, self.beat)
            ]

    # ------------------------------------------------------------------
    # 快照（给网页渲染）
    # ------------------------------------------------------------------

    def snapshot(self) -> dict:
        """网页 / 日常操作用快照：探测记录只取最近 PACKET_SNAPSHOT_BEATS 拍。

        网页的实收矩阵只显示最近 20 拍，更早的断流排查走 `/api/packets` 区间查询，
        避免上千拍后每次推进都回传全部历史。
        """
        with self.lock:
            return self._snapshot_locked(
                packet_from=max(1, self.beat - PACKET_SNAPSHOT_BEATS + 1),
                packet_to=self.beat,
            )

    def _snapshot_locked(self, packet_from: Optional[int] = None,
                         packet_to: Optional[int] = None) -> dict:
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
        packets = self._packets_locked(packet_from, packet_to)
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
            "round": self.last_reset,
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
            "packet_beats": {
                "from": packet_from,
                "to": packet_to,
                "snapshot_limit": PACKET_SNAPSHOT_BEATS,
            },
            "events": events,
            "queries": queries,
            "queued_ops": list(self.op_queue),
            "window_beats": LEAVE_WINDOW_BEATS,
        }

    def packets_range(self, port: str, group: str,
                      beat_from: Optional[int], beat_to: Optional[int] = None,
                      round_no: Optional[int] = None) -> dict:
        """按拍区间返回实收探测记录，供网页排查断流。

        记录以引擎每拍实际生成的探测包为准（由压缩区间展开）。整段读取在一次
        加锁内完成，因此网页同时继续推进或复位时，返回的拍号、转发状态与探测
        记录都取自同一轮的同一拍。

        区间内每个拍分三类：`received` 收到探测包、`lost` 已推进但没收到、
        `undecided` 还没推进到（> 当前拍，尚无结果）；三者互不重叠，
        合起来正好覆盖 [from, to]。
        """
        with self.lock:
            if port not in {p["id"] for p in PORTS}:
                raise ValueError(f"未知端口 {port}")
            if group not in {g["id"] for g in GROUPS}:
                raise ValueError(f"未知组播组 {group}")
            if round_no is not None and round_no != self.last_reset:
                raise ValueError(
                    f"期望第 {round_no} 轮，当前已是第 {self.last_reset} 轮（已复位），"
                    f"请改用新一轮的拍号区间查询")
            lo = 1 if beat_from is None else max(1, beat_from)
            hi = self.beat if beat_to is None else beat_to
            # “尚未推进”的拍只到当前拍之后的一小段（页面默认止拍=当前拍），
            # 因此这里给未推进列表封顶，避免查询一个超大止拍时回传巨量拍号。
            if hi < lo:
                raise ValueError(f"结束拍 {beat_to} 不能小于起始拍 {lo}")
            hi = min(hi, max(lo, self.beat) + PENDING_FUTURE_BEATS)
            st = self.pending.get((port, group))
            received: list[int] = []
            for a, b in self._runs_closed(self.runs.get((port, group), [])):
                a2, b2 = max(a, lo), min(b, hi)
                if a2 <= b2:
                    received.extend(range(a2, b2 + 1))
            received.sort()
            advanced_end = min(hi, self.beat)
            got = set(received)
            lost = [b for b in range(lo, advanced_end + 1) if b not in got]
            undecided = list(range(max(lo, self.beat + 1), hi + 1))
            return {
                "beat": self.beat,
                "round": self.last_reset,
                "port": port,
                "group": group,
                "addr": next(g["addr"] for g in GROUPS if g["id"] == group),
                "from": lo,
                "to": hi,
                "received": received,
                "lost": lost,
                "undecided": undecided,
                # 与前面的拍号、探测记录同处一次加锁读取，保证同一轮同一拍。
                "matrix_state": {
                    "state": self.fwd.get((port, group), "off"),
                    "deadline": st.deadline if st else None,
                },
                "packet_beats": {
                    "from": max(1, self.beat - PACKET_SNAPSHOT_BEATS + 1),
                    "to": self.beat,
                    "snapshot_limit": PACKET_SNAPSHOT_BEATS,
                },
            }

    def _packets_locked(self, packet_from: Optional[int],
                        packet_to: Optional[int]) -> list[dict]:
        """把压缩区间展开成与原逐包接口完全一致的顺序。

        原接口按“拍优先，然后组、最后端口”的顺序追加探测包，这里保持一致，
        避免下游依赖数组顺序的代码受影响。
        """
        if packet_from is None:
            packet_from = 1
        if packet_to is None:
            packet_to = self.beat
        out: list[dict] = []
        groups = [(g["id"], g["addr"]) for g in GROUPS]
        closed = {k: self._runs_closed(v) for k, v in self.runs.items()}
        for b in range(packet_from, packet_to + 1):
            for gid, addr in groups:
                for p in PORTS:
                    if any(a <= b <= e for a, e in closed.get((p["id"], gid), [])):
                        out.append({"beat": b, "port": p["id"],
                                    "group": gid, "dst": addr})
        return out

    def _runs_closed(self, runs: list[PacketRun]) -> list[tuple[int, int]]:
        """把区间记录转成闭区间；未封口的段止于当前拍，且不超出当前拍。"""
        closed = []
        for r in runs:
            start = r.start
            end = self.beat if r.end is None else r.end
            end = min(end, self.beat)
            if end >= start:
                closed.append((start, end))
        return closed

    def _forwarding_at(self, key: tuple[str, str], beat: int) -> bool:
        if beat > self.beat:
            return False
        return any(a <= beat <= b for a, b in self._runs_closed(self.runs.get(key, [])))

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
