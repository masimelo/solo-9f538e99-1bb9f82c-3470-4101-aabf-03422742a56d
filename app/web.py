"""Flask 路由：网页渲染 + 操作 JSON 接口。"""

from __future__ import annotations

from flask import Flask, jsonify, render_template, request

from .engine import ALL_GROUPS, Engine, GROUPS, PORTS

app = Flask(__name__)
engine = Engine()


@app.get("/")
def index():
    return render_template("index.html", snap=engine.snapshot(),
                           groups=GROUPS, ports=PORTS, all_groups=ALL_GROUPS)


@app.get("/api/packets")
def api_packets():
    """按拍区间查看某端口-组的探测包收/未收记录，供网页排查断流。"""
    def as_int(name, default=None):
        raw = request.args.get(name)
        if raw is None or raw == "":
            return default
        return int(raw)

    result = engine.packets_range(
        request.args.get("port"),
        request.args.get("group"),
        as_int("from"),
        as_int("to"),
        as_int("round"),
    )
    return jsonify(ok=True, **result)


@app.errorhandler(ValueError)
def handle_value_error(err):
    return jsonify(ok=False, error=str(err)), 400


@app.errorhandler(KeyError)
def handle_key_error(err):
    return jsonify(ok=False, error=f"缺少参数 {err}"), 400


@app.post("/api/join")
def api_join():
    data = request.get_json(force=True)
    engine.join(data["decoder"], data["group"])
    return jsonify(ok=True, snap=engine.snapshot())


@app.post("/api/leave")
def api_leave():
    data = request.get_json(force=True)
    engine.leave(data["decoder"], data["group"])
    return jsonify(ok=True, snap=engine.snapshot())


@app.post("/api/query")
def api_query():
    data = request.get_json(force=True)
    engine.manual_query(data["port"], data["scope"])
    return jsonify(ok=True, snap=engine.snapshot())


@app.post("/api/tick")
def api_tick():
    engine.tick()
    return jsonify(ok=True, snap=engine.snapshot())


@app.post("/api/reset")
def api_reset():
    engine.reset()
    return jsonify(ok=True, snap=engine.snapshot())


if __name__ == "__main__":
    # 容器内监听所有网卡，端口由 compose / 环境变量决定
    app.run(host="0.0.0.0", port=8000)
