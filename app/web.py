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


@app.errorhandler(ValueError)
def handle_value_error(err):
    return jsonify(ok=False, error=str(err)), 400


if __name__ == "__main__":
    # 容器内监听所有网卡，端口由 compose / 环境变量决定
    app.run(host="0.0.0.0", port=8000)
