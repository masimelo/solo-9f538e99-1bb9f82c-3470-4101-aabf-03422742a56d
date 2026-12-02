"""端到端 HTTP 测试：通过运行中的 Flask 接口演练关键场景。

用法：python3 tests/test_http.py [base_url]
"""

import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILURES = []


def call(path, body=None):
    req = urllib.request.Request(
        BASE + "/api/" + path,
        data=json.dumps(body or {}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        data = json.loads(resp.read())
    assert data["ok"], data
    return data["snap"]


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -> {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def pkts(snap, beat, port, group):
    return any(p["beat"] == beat and p["port"] == port and p["group"] == group
               for p in snap["packets"])


def no_pkt(snap, beat, port, group):
    return not any(p["beat"] == beat and p["port"] == port and p["group"] == group
                   for p in snap["packets"])


# 首页可访问
with urllib.request.urlopen(BASE + "/") as resp:
    check("首页返回 200", resp.status == 200)

# ---------------------------------------------------------------------------
# 场景 A：同拍同端口退两组（D1/D2 退 G1、D1 退 G2），第三拍两组都停发
# ---------------------------------------------------------------------------
snap = call("reset")
call("leave", {"decoder": "D1", "group": "G1"})
call("leave", {"decoder": "D2", "group": "G1"})
call("leave", {"decoder": "D1", "group": "G2"})
snap = call("tick")  # 第 1 拍
q_p1 = [q for q in snap["queries"] if q["beat"] == 1 and q["port"] == "P1"]
check("A 第1拍 P1 仅一次查询", len(q_p1) == 1, detail=str(q_p1))
check("A 查询为通用查询", q_p1 and q_p1[0]["scope"] == "ALL")
check("A 等待期两组照常转发",
      pkts(snap, 1, "P1", "G1") and pkts(snap, 1, "P1", "G2"))
snap = call("tick")  # 第 2 拍
check("A 第2拍仍转发", pkts(snap, 2, "P1", "G1") and pkts(snap, 2, "P1", "G2"))
snap = call("tick")  # 第 3 拍
check("A 退组后第三拍两组同时停发且无探测包",
      snap["matrix"]["P1"]["G1"]["state"] == "off"
      and snap["matrix"]["P1"]["G2"]["state"] == "off"
      and no_pkt(snap, 3, "P1", "G1") and no_pkt(snap, 3, "P1", "G2"))
check("A 同端口其它流不受影响（P1 初始无 G3，这里看 P2/G2 仍转发）",
      snap["matrix"]["P2"]["G2"]["state"] == "on")

# ---------------------------------------------------------------------------
# 场景 B：退组后窗口内重新入组，流量全程不中断
# ---------------------------------------------------------------------------
call("reset")
call("leave", {"decoder": "D1", "group": "G2"})  # P1/G2 空组
snap = call("tick")  # 第 1 拍
check("B 第1拍查询发出且 G2 仍有包",
      len([q for q in snap["queries"] if q["beat"] == 1]) == 1
      and pkts(snap, 1, "P1", "G2"))
call("join", {"decoder": "D1", "group": "G2"})
snap = call("tick")  # 第 2 拍
check("B 重新入组即恢复 on", snap["matrix"]["P1"]["G2"]["state"] == "on")
check("B 第2拍继续收包、从未停发", pkts(snap, 2, "P1", "G2"))
check("B 无 G2 停发事件",
      not any(e["kind"] == "fwd-off" and e["group"] == "G2" for e in snap["events"]))
snap = call("tick")  # 第 3 拍
check("B 第3拍窗口不再触发停发",
      snap["matrix"]["P1"]["G2"]["state"] == "on" and pkts(snap, 3, "P1", "G2"))

# ---------------------------------------------------------------------------
# 场景 C：退组后同端口还有成员（D1 退 G1，D2 仍在），不停发
# ---------------------------------------------------------------------------
call("reset")
call("leave", {"decoder": "D1", "group": "G1"})
snap = call("tick")  # 第 1 拍
check("C 第1拍组成员查询 G1",
      [q for q in snap["queries"] if q["beat"] == 1][0]["scope"] == "G1")
snap = call("tick")  # 第 2 拍 D2 应答
check("C D2 应答后保持转发", snap["matrix"]["P1"]["G1"]["state"] == "on"
      and pkts(snap, 2, "P1", "G1"))
snap = call("tick")  # 第 3 拍
check("C 第三拍仍在转发", pkts(snap, 3, "P1", "G1"))

print()
if FAILURES:
    print(f"{len(FAILURES)} 项失败：{FAILURES}")
    sys.exit(1)
print("HTTP 端到端测试全部通过 ✔")
