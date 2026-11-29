"""UDP 旁路抓包台 Web 服务（console 容器）。

路由
====
GET  /                    值班页
GET  /api/state           轮次、队列、收发与压缩统计快照
POST /api/round/start     开新一轮（封存旧轮），body: {"source_port": N}
POST /api/pause           暂停/恢复抓包端读包，body: {"paused": bool}
POST /api/seal            封存当前轮但不自动开新轮
POST /api/compression     逐包压缩开关，body: {"enabled": bool}
GET  /api/rounds/<id>     某轮明细（逐编号：业务收到/抓到/漏抓原因）
GET  /api/lookup?ids=1,2  按报文编号对照业务收包与各轮抓包结果
POST /api/samples         让内置 agent 发一批样例，body:
                          {"count", "payload_bytes", "payload_pattern",
                           "gap_ms", "skip_every", "skip_ids"}
GET  /api/agent           内置 agent 状态（同源代理）
GET  /api/agent/samples/<id>  某批样例的发送清单
"""
from __future__ import annotations

import os
from typing import Any

from flask import Flask, jsonify, render_template, request

from .agent import http_get_json, http_post_json
from .business import BusinessEndpoint, EndpointConfig, MirrorEndpoint
from .collector import CaptureHub

BUSINESS_PORT = int(os.environ.get("BUSINESS_PORT", "9100"))
MIRROR_PORT = int(os.environ.get("MIRROR_PORT", "9101"))
FORWARD_HOST = os.environ.get("FORWARD_HOST", "agent")
FORWARD_PORT = int(os.environ.get("FORWARD_PORT", "9300"))
QUEUE_CAPACITY = int(os.environ.get("MIRROR_QUEUE_CAPACITY", "8"))
CAPTURE_DELAY_MS = float(os.environ.get("CAPTURE_DELAY_MS", "0"))
COMPRESS_TIMEOUT_MS = float(os.environ.get("COMPRESS_TIMEOUT_MS", "20"))
COMPRESS_WORKERS = int(os.environ.get("COMPRESS_WORKERS", "4"))
# >0 时每个压缩任务额外睡眠该毫秒数，用于演练压缩结果迟到（默认关闭）。
COMPRESS_DELAY_MS = float(os.environ.get("COMPRESS_DELAY_MS", "0"))
AGENT_HTTP = os.environ.get("AGENT_HTTP", "http://agent:8081")


def _agent_sink_snapshot() -> dict[str, Any]:
    state = http_get_json(f"{AGENT_HTTP}/state", timeout=2.0)
    return state.get("sink", {}) if isinstance(state, dict) else {}


def create_console() -> Flask:
    app = Flask(__name__)
    hub = CaptureHub(capacity=QUEUE_CAPACITY,
                     capture_delay_ms=CAPTURE_DELAY_MS)
    business = BusinessEndpoint(hub, EndpointConfig(
        business_host="0.0.0.0",
        business_port=BUSINESS_PORT,
        mirror_host="0.0.0.0",
        mirror_port=MIRROR_PORT,
        forward_host=FORWARD_HOST,
        forward_port=FORWARD_PORT,
        compression_timeout_ms=COMPRESS_TIMEOUT_MS,
        compression_workers=COMPRESS_WORKERS,
        compression_delay_ms=COMPRESS_DELAY_MS,
    ))
    mirror = MirrorEndpoint(hub, EndpointConfig(
        business_host="0.0.0.0",
        business_port=BUSINESS_PORT,
        mirror_host="0.0.0.0",
        mirror_port=MIRROR_PORT,
        forward_host=FORWARD_HOST,
        forward_port=FORWARD_PORT,
    ))
    hub.start_worker()
    business.start()
    mirror.start()
    app.extensions["hub"] = hub
    app.extensions["business"] = business
    app.extensions["mirror"] = mirror

    @app.get("/")
    def index():
        return render_template("index.html",
                               business_port=business.port,
                               mirror_port=mirror.port,
                               queue_capacity=QUEUE_CAPACITY,
                               capture_delay_ms=CAPTURE_DELAY_MS,
                               compress_timeout_ms=COMPRESS_TIMEOUT_MS)

    @app.get("/api/state")
    def api_state():
        state = hub.snapshot()
        state["agent"] = http_get_json(f"{AGENT_HTTP}/state", timeout=2.0)
        state["console"] = {
            "business": business.stats.snapshot(),
            "mirror": mirror.snapshot(),
            "compression": business.pipeline.snapshot(),
        }
        return jsonify(state)

    @app.post("/api/compression")
    def api_compression():
        body = request.get_json(silent=True) or {}
        enabled = body.get("enabled")
        if not isinstance(enabled, bool):
            return jsonify({"error": "enabled 必须是布尔值"}), 400
        actual = business.pipeline.set_enabled(enabled)
        return jsonify({"ok": True, "enabled": actual,
                        "compression": business.pipeline.snapshot()})

    @app.post("/api/round/start")
    def api_start_round():
        body = request.get_json(silent=True) or {}
        try:
            source_port = int(body.get("source_port"))
        except (TypeError, ValueError):
            return jsonify({"error": "source_port 必须是整数"}), 400
        if not 0 <= source_port <= 65535:
            return jsonify({"error": "source_port 必须在 0..65535"}), 400
        rnd = hub.start_round(source_port)
        return jsonify({"ok": True, "round_id": rnd.id,
                        "round_token": rnd.token,
                        "source_port": rnd.source_port})

    @app.post("/api/pause")
    def api_pause():
        body = request.get_json(silent=True) or {}
        paused = body.get("paused")
        if not isinstance(paused, bool):
            return jsonify({"error": "paused 必须是布尔值"}), 400
        hub.set_paused(paused)
        return jsonify({"ok": True, "paused": hub.paused})

    @app.post("/api/seal")
    def api_seal():
        rnd = hub.seal_current()
        if rnd is None:
            return jsonify({"error": "当前没有进行中的轮次"}), 409
        return jsonify({"ok": True, "round_id": rnd.id})

    @app.get("/api/rounds/<int:round_id>")
    def api_round(round_id: int):
        detail = hub.round_detail(round_id)
        if detail is None:
            return jsonify({"error": "轮次不存在"}), 404
        return jsonify(detail)

    @app.get("/api/lookup")
    def api_lookup():
        raw = request.args.get("ids", "")
        ids = []
        for part in raw.split(","):
            part = part.strip()
            if not part:
                continue
            try:
                value = int(part)
            except ValueError:
                return jsonify({"error": f"非法编号 {part!r}"}), 400
            if value < 0:
                return jsonify({"error": "编号必须 >= 0"}), 400
            ids.append(value)
        if len(ids) > 2000:
            return jsonify({"error": "一次最多对照 2000 个编号"}), 400
        return jsonify({"items": list(hub.lookup_many(ids).values()),
                        "sink": _agent_sink_snapshot()})

    @app.post("/api/samples")
    def api_samples():
        body = request.get_json(silent=True) or {}
        current = hub.current_round()
        if current is None:
            return jsonify({"error": "请先在网页开一轮并选择源端口"}), 409
        try:
            source_port = int(body.get("source_port", current.source_port))
            count = int(body.get("count", 20))
            payload_bytes = int(body.get("payload_bytes", 64))
            payload_pattern = str(body.get("payload_pattern", "seq"))
            gap_ms = float(body.get("gap_ms", 1.0))
            skip_every = int(body.get("skip_every", 0))
            skip_ids = [int(v) for v in (body.get("skip_ids") or [])]
        except (TypeError, ValueError):
            return jsonify({"error": "参数必须是数字"}), 400
        if not 1 <= count <= 500:
            return jsonify({"error": "count 必须在 1..500"}), 400
        if not 0 <= payload_bytes <= 1000:
            return jsonify({"error": "payload_bytes 必须在 0..1000"}), 400
        if payload_pattern not in ("seq", "zero", "text"):
            return jsonify({"error":
                            "payload_pattern 只能是 seq/zero/text"}), 400
        if not 0 <= gap_ms <= 1000:
            return jsonify({"error": "gap_ms 必须在 0..1000"}), 400
        if not 0 <= skip_every <= 500:
            return jsonify({"error": "skip_every 必须在 0..500"}), 400
        if source_port != current.source_port:
            return jsonify({
                "error": f"样例源端口必须等于当前轮源端口 "
                         f"{current.source_port}"}), 409
        try:
            record = http_post_json(f"{AGENT_HTTP}/send", {
                "round_token": current.token,
                "source_port": source_port,
                "count": count,
                "payload_bytes": payload_bytes,
                "payload_pattern": payload_pattern,
                "gap_ms": gap_ms,
                "skip_every": skip_every,
                "skip_ids": skip_ids,
            }, timeout=120.0)
        except Exception as exc:  # noqa: BLE001 - 代理失败要回显给值班员
            return jsonify({"error": f"内置收发端调用失败: {exc}"}), 502
        if "error" in record:
            return jsonify(record), 400
        record["round_id"] = current.id
        return jsonify(record)

    @app.get("/api/agent")
    def api_agent():
        return jsonify(http_get_json(f"{AGENT_HTTP}/state", timeout=2.0))

    @app.get("/api/agent/samples")
    def api_agent_samples():
        return jsonify(http_get_json(f"{AGENT_HTTP}/samples", timeout=2.0))

    @app.get("/api/agent/samples/<int:sample_id>")
    def api_agent_sample(sample_id: int):
        return jsonify(http_get_json(
            f"{AGENT_HTTP}/samples/{sample_id}", timeout=2.0))

    return app


app = create_console()


def main() -> None:
    port = int(os.environ.get("WEB_PORT", "8080"))
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
