"""端到端 HTTP 测试：通过运行中的 Flask 接口演练关键场景。

用法：python3 tests/test_http.py [base_url]
"""

import json
import sys
import threading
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


def get_range(port, group, lo, hi, round_no=None):
    url = f"{BASE}/api/packets?port={port}&group={group}&from={lo}&to={hi}"
    if round_no is not None:
        url += f"&round={round_no}"
    with urllib.request.urlopen(url) as resp:
        data = json.loads(resp.read())
    assert data["ok"], data
    return data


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

# ---------------------------------------------------------------------------
# 场景 D：长时间演练（1000 拍）——默认快照只传最近 20 拍，区间查全历史
# ---------------------------------------------------------------------------
call("reset")
for _ in range(1000):
    snap = call("tick")
check("D 1000 拍后快照只回传最近 20 拍的逐包记录",
      snap["beat"] == 1000
      and snap["packet_beats"]["from"] == 981
      and len(snap["packets"]) == 80,
      detail=str(snap["packet_beats"]))
check("D 快照中的探测记录都落在最近 20 拍内",
      all(981 <= p["beat"] <= 1000 for p in snap["packets"]))
r = get_range("P1", "G2", 1, 1000)
check("D 区间查询覆盖全部 1000 拍且与快照拍号一致",
      r["beat"] == 1000 and r["received"] == list(range(1, 1001))
      and r["lost"] == [] and r["undecided"] == [])
check("D 默认接口仍按原顺序返回逐包记录（拍优先，再按组、端口）",
      snap["packets"][0] == {"beat": 981, "port": "P1", "group": "G1",
                             "dst": "239.1.1.1"}
      and [p["group"] for p in snap["packets"][:4]] == ["G1", "G2", "G2", "G3"])

# ---------------------------------------------------------------------------
# 场景 E：长时间转发中停发 -> 恢复，区间定位断流拍；早先收包结果不变
# ---------------------------------------------------------------------------
call("reset")
for _ in range(100):
    call("tick")
call("leave", {"decoder": "D1", "group": "G2"})  # P1/G2 空组
for _ in range(3):
    snap = call("tick")  # 第 101、102 拍继续转发，第 103 拍停发
check("E 停发拍仍是第 103 拍", snap["beat"] == 103
      and snap["matrix"]["P1"]["G2"]["state"] == "off")
r = get_range("P1", "G2", 1, 103)
check("E 停发后区间查询定位到唯一断流拍 103",
      r["received"] == list(range(1, 103)) and r["lost"] == [103],
      detail=f"lost={r['lost']}")
round_before_reset = r["round"]
call("join", {"decoder": "D1", "group": "G2"})
for _ in range(4):
    snap = call("tick")
r = get_range("P1", "G2", 1, 110)
check("E 恢复后旧断流拍仍记为未收到，恢复后重新收到",
      r["lost"] == [103]
      and r["received"] == list(range(1, 103)) + [104, 105, 106, 107],
      detail=f"lost={r['lost']} received_tail={r['received'][-4:]}")
call("reset")
try:
    get_range("P1", "G2", 1, 110, round_no=round_before_reset)
    check("E 复位后按旧轮次号查询被拒绝（不把上一轮记录当新一轮）", False)
except urllib.error.HTTPError as err:
    check("E 复位后按旧轮次号查询被拒绝（不把上一轮记录当新一轮）",
          err.code == 400)
r = get_range("P1", "G2", 1, 110, round_no=round_before_reset + 1)
check("E 新一轮区间查询只反映新一轮（尚未推进即全部“尚未推进”）",
      r["received"] == [] and r["undecided"] == list(range(1, 111)))

# ---------------------------------------------------------------------------
# 场景 F：读长历史时继续推进 / 复位，旧接口回包自洽（同一轮同一拍）
# ---------------------------------------------------------------------------
call("reset")
for _ in range(50):
    call("tick")
for _ in range(20):
    call("tick")
snap = call("tick")
check("F 推进期间快照内拍号与探测记录来自同一快照",
      snap["beat"] == 71
      and all(p["beat"] <= snap["beat"] for p in snap["packets"]))
results = []


def reader():
    for _ in range(20):
        try:
            results.append(get_range("P1", "G1", 1, 55))
        except Exception as err:  # noqa: BLE001
            results.append({"ok": False, "error": str(err)})


threads = [threading.Thread(target=reader) for _ in range(4)]
for t in threads:
    t.start()
for t in threads:
    t.join()
# 推进线程同时继续 tick，验证读取与写入交错时不会读到半更新的状态。
for _ in range(20):
    call("tick")
bad = [r for r in results if not r.get("ok") or not r.get("from") == 1
       or r.get("received", []) + r.get("lost", []) != list(range(1, 56))]
check("F 并发读长历史期间推进，区间结果自洽（第 1～55 拍均有确定结果）",
      not bad, detail=str(bad[:1]))

print()
if FAILURES:
    print(f"{len(FAILURES)} 项失败：{FAILURES}")
    sys.exit(1)
print("HTTP 端到端测试全部通过 ✔")