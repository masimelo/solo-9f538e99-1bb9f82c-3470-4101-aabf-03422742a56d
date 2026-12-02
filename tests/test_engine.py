"""引擎规则测试：不依赖 Flask，直接驱动 Engine 做断言。

运行：PYTHONPATH=<项目根> python3 tests/test_engine.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.engine import ALL_GROUPS, Engine, GROUPS, LEAVE_WINDOW_BEATS  # noqa: E402

FAILURES = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  -> {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def state(eng, port, group):
    return eng.fwd.get((port, group), "off")


def got_packet(eng, beat, port, group):
    return any(p.beat == beat and p.port == port and p.group == group
               for p in eng.packets)


def queries_on(eng, beat, port):
    return [q for q in eng.queries_by_beat.get(beat, []) if q.port == port]


def event_kinds(eng, beat):
    return [(e.kind, e.port, e.group, e.actor) for e in eng.events if e.beat == beat]


# ---------------------------------------------------------------------------
# 1. 基线：预置订阅决定初始转发，每拍每路流一个探测包
# ---------------------------------------------------------------------------
eng = Engine()
check("初始 P1 转发 G1/G2，不转发 G3",
      state(eng, "P1", "G1") == "on" and state(eng, "P1", "G2") == "on"
      and state(eng, "P1", "G3") == "off")
check("初始 P2 转发 G2/G3，不转发 G1",
      state(eng, "P2", "G2") == "on" and state(eng, "P2", "G3") == "on"
      and state(eng, "P2", "G1") == "off")

eng.tick()  # 第 1 拍
check("第1拍 P1 实收 G1、G2 两个探测包",
      got_packet(eng, 1, "P1", "G1") and got_packet(eng, 1, "P1", "G2")
      and not got_packet(eng, 1, "P1", "G3"))
check("第1拍 P2 实收 G2、G3 两个探测包",
      got_packet(eng, 1, "P2", "G2") and got_packet(eng, 1, "P2", "G3")
      and not got_packet(eng, 1, "P2", "G1"))
check("无操作时不产生查询", all(not v for v in eng.queries_by_beat.values()))

# ---------------------------------------------------------------------------
# 2. 退组后同端口还有成员：查询 -> 报告 -> 全程不停发
# ---------------------------------------------------------------------------
eng = Engine()
eng.leave("D1", "G1")   # D2 仍订阅 P1/G1
eng.tick()              # 第 1 拍：退组 + 组成员查询，等待期间继续转发
q = queries_on(eng, 1, "P1")
check("退组当拍 P1 恰好一次组成员查询 G1",
      len(q) == 1 and q[0].scope == "G1" and q[0].reason == "leave",
      detail=str(q))
check("等待应答期间 P1/G1 继续转发（pending 仍发包）",
      state(eng, "P1", "G1") == "pending" and got_packet(eng, 1, "P1", "G1"))
check("查询窗口长度为 3 拍", q and q[0].deadline == 1 + LEAVE_WINDOW_BEATS - 1)

eng.tick()  # 第 2 拍：D2 应答
reporters = [e for e in eng.events if e.beat == 2 and e.kind == "report"
             and e.port == "P1" and e.group == "G1"]
check("第2拍 D2 应答 G1 成员报告（D1 已退组）",
      len(reporters) == 1 and reporters[0].actor == "D2",
      detail=str([(e.actor, e.text) for e in reporters]))
check("收到报告后 P1/G1 恢复 on，全程未停发",
      state(eng, "P1", "G1") == "on" and got_packet(eng, 2, "P1", "G1"))

eng.tick()  # 第 3 拍
check("第3拍 P1/G1 仍在转发（空组才停，有人在看不停）",
      state(eng, "P1", "G1") == "on" and got_packet(eng, 3, "P1", "G1"))
check("整个过程没有 fwd-off 事件",
      not any(e.kind == "fwd-off" for e in eng.events))

# ---------------------------------------------------------------------------
# 3. 空组退组：最迟退组后第三拍停发，窗口内照常转发
# ---------------------------------------------------------------------------
eng = Engine()
eng.leave("D1", "G2")  # P1/G2 只有 D1
eng.leave("D3", "G3")  # P2/G3 只有 D3
eng.tick()             # 第 1 拍：两组退组（不同端口，各一次查询）
check("P1、P2 各发一次查询（每端口每拍一次）",
      len(queries_on(eng, 1, "P1")) == 1 and len(queries_on(eng, 1, "P2")) == 1)
check("第1拍两个待停组仍在转发",
      got_packet(eng, 1, "P1", "G2") and got_packet(eng, 1, "P2", "G3"))

eng.tick()  # 第 2 拍：无成员应答
check("第2拍无 G2/G3 成员报告且仍在转发（等待期照常转发）",
      not any(e.kind == "report" and e.group in ("G2", "G3") for e in eng.events if e.beat == 2)
      and got_packet(eng, 2, "P1", "G2") and got_packet(eng, 2, "P2", "G3"))
check("第2拍状态仍为 pending",
      state(eng, "P1", "G2") == "pending" and state(eng, "P2", "G3") == "pending")

eng.tick()  # 第 3 拍：窗口结束
check("第3拍两个空组停发（退组后第三拍）",
      state(eng, "P1", "G2") == "off" and state(eng, "P2", "G3") == "off")
check("第3拍停发后不再产生探测包",
      not got_packet(eng, 3, "P1", "G2") and not got_packet(eng, 3, "P2", "G3"))
off_events = [(e.port, e.group) for e in eng.events
              if e.beat == 3 and e.kind == "fwd-off"]
check("停发事件恰好对应 P1/G2 与 P2/G3",
      sorted(off_events) == [("P1", "G2"), ("P2", "G3")], detail=str(off_events))

eng.tick()  # 第 4 拍
check("第4拍持续停发，不会自动恢复",
      not got_packet(eng, 4, "P1", "G2") and not got_packet(eng, 4, "P2", "G3"))

# ---------------------------------------------------------------------------
# 4. 同拍同端口退两组：合并为一次通用查询，两组都在第三拍停发
# ---------------------------------------------------------------------------
eng = Engine()
eng.leave("D1", "G1")  # P1/G1 还有 D2，所以先让 D2 也退 -> 同拍退两组且都空
eng.leave("D2", "G1")
eng.leave("D1", "G2")  # P1/G2 只有 D1
eng.tick()             # 第 1 拍
q1 = queries_on(eng, 1, "P1")
check("同拍同端口多组退组只发一次查询", len(q1) == 1, detail=str(q1))
check("该查询为通用查询（合并 G1/G2）", q1 and q1[0].scope == ALL_GROUPS)
check("通用查询同时为 G1、G2 打开等待窗口",
      state(eng, "P1", "G1") == "pending" and state(eng, "P1", "G2") == "pending")
check("窗口内两组都继续转发",
      got_packet(eng, 1, "P1", "G1") and got_packet(eng, 1, "P1", "G2"))

eng.tick()  # 第 2 拍：无报告
eng.tick()  # 第 3 拍：两组同时停发
check("两组均在退组后第三拍停发",
      state(eng, "P1", "G1") == "off" and state(eng, "P1", "G2") == "off"
      and not got_packet(eng, 3, "P1", "G1") and not got_packet(eng, 3, "P1", "G2"))
check("同拍退两组全程 P1 只发过 1 次查询",
      sum(len(queries_on(eng, b, "P1")) for b in range(1, 4)) == 1)

# ---------------------------------------------------------------------------
# 5. 窗口内重新入组：流不中断，撤销等待
# ---------------------------------------------------------------------------
eng = Engine()
eng.leave("D1", "G2")   # P1/G2 变空组
eng.tick()              # 第 1 拍：查询，pending
check("退组当拍 P1/G2 仍有包", got_packet(eng, 1, "P1", "G2"))
eng.join("D1", "G2")    # 窗口内重新入组
eng.tick()              # 第 2 拍
check("重新入组当拍立即恢复 on（不等待窗口结束）",
      state(eng, "P1", "G2") == "on")
check("重新入组后流量连续：第2拍有包，且从未停发",
      got_packet(eng, 2, "P1", "G2")
      and not any(e.kind == "fwd-off" and e.port == "P1" and e.group == "G2"
                  for e in eng.events))
eng.tick()  # 第 3 拍
check("第3拍不再有窗口到期停发",
      state(eng, "P1", "G2") == "on" and got_packet(eng, 3, "P1", "G2"))

# 停发后重新入组也能恢复
eng2 = Engine()
eng2.leave("D1", "G2")
for _ in range(3):
    eng2.tick()  # 走到第 3 拍停发
check("对照：停发状态为 off", state(eng2, "P1", "G2") == "off")
eng2.join("D1", "G2")
eng2.tick()  # 第 4 拍
check("停发后重新入组可恢复转发并收到探测包",
      state(eng2, "P1", "G2") == "on" and got_packet(eng2, 4, "P1", "G2"))

# ---------------------------------------------------------------------------
# 6. 手工查询配额：同拍重复查询被抑制；通用查询按当前订阅应答
# ---------------------------------------------------------------------------
eng = Engine()
eng.manual_query("P1", "G1")
eng.manual_query("P1", "G2")   # 同拍第二个手工查询
eng.tick()                     # 第 1 拍
q1 = queries_on(eng, 1, "P1")
check("同拍两次手工查询只发出一次", len(q1) == 1, detail=str(q1))
check("先排队的查询范围生效（G1）", q1 and q1[0].scope == "G1")
check("被抑制的查询有 info 提示事件",
      any(e.kind == "info" and "抑制" in e.text for e in eng.events if e.beat == 1))

eng.tick()  # 第 2 拍：D1、D2 都订阅 G1，只有 D1 应答
rep = [e for e in eng.events if e.beat == 2 and e.kind == "report"
       and e.port == "P1" and e.group == "G1"]
check("报告抑制：G1 仅 D1 应答，D2 抑制",
      len(rep) == 1 and rep[0].actor == "D1" and "抑制" in rep[0].text,
      detail=str([e.text for e in rep]))
check("手工查询不影响健康组转发（P1/G1 全程 on）",
      state(eng, "P1", "G1") == "on")

# 通用查询：只应答当前有订阅的组
eng = Engine()
eng.manual_query("P1", ALL_GROUPS)
eng.tick()  # 第 1 拍
check("手工通用查询每端口仍只发一次",
      len(queries_on(eng, 1, "P1")) == 1
      and queries_on(eng, 1, "P1")[0].scope == ALL_GROUPS)
eng.tick()  # 第 2 拍
answered = {e.group for e in eng.events
            if e.beat == 2 and e.kind == "report" and e.port == "P1"}
check("通用查询仅应答当前订阅组 G1、G2（G3 无订阅不应答）",
      answered == {"G1", "G2"}, detail=str(answered))

# ---------------------------------------------------------------------------
# 7. 操作严格在下一拍生效；重复/无效操作有提示且不崩
# ---------------------------------------------------------------------------
eng = Engine()
eng.join("D3", "G1")   # P2 原本无 G1
check("操作排队期间快照拍数不变、转发未变",
      eng.beat == 0 and state(eng, "P2", "G1") == "off"
      and len(eng.op_queue) == 1)
eng.tick()
check("下一拍入组生效，P2/G1 开始转发并收包",
      "G1" in eng.subs["D3"] and state(eng, "P2", "G1") == "on"
      and got_packet(eng, 1, "P2", "G1"))
eng.join("D3", "G1")  # 重复入组
eng.leave("D3", "G2")
eng.leave("D3", "G2")  # 重复退组
eng.tick()
check("重复入组/退组被忽略并有 info 事件，引擎不崩",
      sum(1 for e in eng.events if e.beat == 2 and e.kind == "info") >= 2)

# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------
print()
if FAILURES:
    print(f"共 {len(FAILURES)} 项失败：")
    for f in FAILURES:
        print(" -", f)
    sys.exit(1)
print("全部测试通过 ✔")
