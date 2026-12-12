import json
import os
import random
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Producer


def utc_now_ms() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class SimulatorEngine:
    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self.contracts_dir = repo_root / "contracts"
        self.cities_data = json.loads((self.contracts_dir / "cities.json").read_text(encoding="utf-8"))
        self.sample_events = self._load_sample_events()
        self.cdn_nodes: list[dict[str, Any]] = self.cities_data["cdn_nodes"]
        self.pinned_viewer: dict[str, Any] = dict(self.cities_data["demo_pinned_viewer"])

        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
        self.heartbeat_topic = os.getenv("KAFKA_HEARTBEAT_TOPIC", "player_heartbeat")
        self.engagement_topic = os.getenv("KAFKA_ENGAGEMENT_TOPIC", "engagement_event")
        self.tick_interval_sec = float(os.getenv("SIM_TICK_INTERVAL_SEC", "1.0"))
        self.active_sessions_count = int(os.getenv("SIM_ACTIVE_SESSIONS", "25"))

        self.producer = Producer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
                "batch.size": 65536,
            }
        )

        self.lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self.state: dict[str, Any] = {
            "running": False,
            "scenario": "normal",
            "match_ended": False,
            "fault_node": None,
            "traffic_shifts": [],
            "session_overrides": {},
            "events_produced": 0,
            "bad_events_injected": 0,
            "last_event_ts": None,
        }
        self.sessions = self._init_sessions()

    def _load_sample_events(self) -> list[dict[str, Any]]:
        path = self.contracts_dir / "sample_events.jsonl"
        if not path.exists():
            return []
        rows: list[dict[str, Any]] = []
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def _init_sessions(self) -> list[dict[str, Any]]:
        devices = ["android", "ios", "web", "smart_tv"]
        bitrates = [400, 800, 1500, 3000, 6000]
        contents = ["MATCH-FINAL-001", "T-01234", "T-01235", "T-01236"]
        sessions: list[dict[str, Any]] = [
            {
                "session_id": self.pinned_viewer["session_id"],
                "user_id": self.pinned_viewer["user_id"],
                "content_id": self.pinned_viewer["content_id"],
                "cdn_node": self.pinned_viewer["cdn_node"],
                "city": self.pinned_viewer["city"],
                "device": self.pinned_viewer["device"],
                "bitrate_kbps": 3000,
                "pinned": True,
            }
        ]
        for idx in range(1, max(1, self.active_sessions_count)):
            node = self.cdn_nodes[idx % len(self.cdn_nodes)]
            sessions.append(
                {
                    "session_id": f"S-{idx:06d}",
                    "user_id": f"U-{idx + 1:05d}",
                    "content_id": contents[idx % len(contents)],
                    "cdn_node": node["cdn_node"],
                    "city": node["city"],
                    "device": devices[idx % len(devices)],
                    "bitrate_kbps": bitrates[idx % len(bitrates)],
                    "pinned": False,
                }
            )
        return sessions

    def start(self) -> None:
        with self.lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_loop, name="sim-producer-loop", daemon=True)
            self._thread.start()
            self.state["running"] = True

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)
        self.producer.poll(0)
        remaining = self.producer.flush(timeout=10)
        if remaining > 0:
            raise RuntimeError(f"Kafka producer flush timed out with {remaining} messages still queued")
        with self.lock:
            self.state["running"] = False

    def set_scenario(self, scenario: str, fault_node: str | None = None) -> dict[str, Any]:
        with self.lock:
            self.state["scenario"] = scenario
            if scenario == "match-end":
                self.state["match_ended"] = True
            elif scenario == "reset":
                self.state["scenario"] = "normal"
                self.state["match_ended"] = False
                self.state["fault_node"] = None
                self.state["traffic_shifts"] = []
                self.state["session_overrides"] = {}
                self.sessions = self._init_sessions()
            elif fault_node:
                self.state["fault_node"] = fault_node
            return self.get_state_unlocked()

    def apply_player_action(self, payload: dict[str, Any]) -> None:
        session_id = payload.get("session_id")
        if not session_id:
            return
        with self.lock:
            override = self.state["session_overrides"].setdefault(session_id, {})
            if "to_kbps" in payload and payload["to_kbps"] is not None:
                override["bitrate_kbps"] = int(payload["to_kbps"])
            override["last_action"] = payload.get("action")
            for sess in self.sessions:
                if sess["session_id"] == session_id and "to_kbps" in payload and payload["to_kbps"] is not None:
                    sess["bitrate_kbps"] = int(payload["to_kbps"])

    def apply_cdn_command(self, payload: dict[str, Any]) -> None:
        from_node = payload.get("from_node")
        to_node = payload.get("to_node")
        percent = int(payload.get("percent", 50))
        if not from_node or not to_node:
            return
        target_city = next((n["city"] for n in self.cdn_nodes if n["cdn_node"] == to_node), None)
        with self.lock:
            self.state["traffic_shifts"].append(
                {
                    "from_node": from_node,
                    "to_node": to_node,
                    "percent": percent,
                    "issued_at": payload.get("issued_at") or utc_now_ms(),
                }
            )
            candidates = [s for s in self.sessions if s["cdn_node"] == from_node and not s.get("pinned")]
            move_count = max(1, int(len(candidates) * (percent / 100.0))) if candidates else 0
            for sess in candidates[:move_count]:
                sess["cdn_node"] = to_node
                if target_city:
                    sess["city"] = target_city

    def inject_bad_event(self, raw_payload: str | None = None) -> dict[str, Any]:
        payload_str = raw_payload or '{"session_id":"S-DEMO-001","bitrate_kbps":'
        self.producer.produce(
            self.heartbeat_topic,
            key=b"S-DEMO-001",
            value=payload_str.encode("utf-8"),
        )
        rem = self.producer.flush(timeout=10)
        assert rem == 0, f'{rem} unsent'
        with self.lock:
            self.state["bad_events_injected"] += 1
            self.state["last_event_ts"] = utc_now_ms()
            return {"injected": True, "topic": self.heartbeat_topic, "bad_events_injected": self.state["bad_events_injected"]}

    def get_state(self) -> dict[str, Any]:
        with self.lock:
            return self.get_state_unlocked()

    def get_state_unlocked(self) -> dict[str, Any]:
        return {
            **self.state,
            "pinned_viewer": self.pinned_viewer,
            "session_count": len(self.sessions),
        }

    def _build_heartbeat(self, sess: dict[str, Any], scenario: str, match_ended: bool, fault_node: str | None) -> dict[str, Any]:
        is_pinned = sess["session_id"] == self.pinned_viewer["session_id"]
        cdn_node = self.pinned_viewer["cdn_node"] if is_pinned else sess["cdn_node"]
        city = self.pinned_viewer["city"] if is_pinned else sess["city"]

        event_name = "stop" if (match_ended and not is_pinned) else "heartbeat"
        buffering_ms = 0
        dropped_frames = random.randint(0, 3)

        if scenario == "surge":
            buffering_ms = random.randint(400, 2500)
            dropped_frames = random.randint(5, 20)
        elif scenario == "cdn-fault" and (cdn_node == (fault_node or "PUN-01") or is_pinned):
            event_name = "buffer_start"
            buffering_ms = random.randint(1500, 4000)
            dropped_frames = random.randint(10, 30)

        return {
            "session_id": sess["session_id"],
            "user_id": self.pinned_viewer["user_id"] if is_pinned else sess["user_id"],
            "content_id": sess["content_id"],
            "cdn_node": cdn_node,
            "city": city,
            "device": sess["device"],
            "bitrate_kbps": int(sess["bitrate_kbps"]),
            "buffering_ms": buffering_ms,
            "dropped_frames": dropped_frames,
            "event": event_name,
            "timestamp": utc_now_ms(),
        }

    def _build_engagement(self, sess: dict[str, Any]) -> dict[str, Any]:
        actions = ["like", "share", "watchlist", "search", "click_recommendation"]
        action = random.choice(actions)
        return {
            "user_id": sess["user_id"],
            "content_id": sess["content_id"],
            "action": action,
            "query_text": "final highlights" if action == "search" else None,
            "timestamp": utc_now_ms(),
        }

    def _run_loop(self) -> None:
        tick = 0
        while not self._stop_event.is_set():
            tick += 1
            with self.lock:
                scenario = self.state["scenario"]
                match_ended = self.state["match_ended"]
                fault_node = self.state["fault_node"]
                batch_sessions = list(self.sessions)

            ts_now = utc_now_ms()
            produced_this_tick = 0

            for sess in batch_sessions:
                hb = self._build_heartbeat(sess, scenario, match_ended, fault_node)
                self.producer.produce(
                    self.heartbeat_topic,
                    key=hb["session_id"].encode("utf-8"),
                    value=json.dumps(hb).encode("utf-8"),
                )
                produced_this_tick += 1

                if tick % 3 == 0 and random.random() < 0.35:
                    eng = self._build_engagement(sess)
                    self.producer.produce(
                        self.engagement_topic,
                        key=eng["user_id"].encode("utf-8"),
                        value=json.dumps(eng).encode("utf-8"),
                    )
                    produced_this_tick += 1

            self.producer.poll(0)
            if tick % 5 == 0:
                self.producer.flush(timeout=2)

            with self.lock:
                self.state["events_produced"] += produced_this_tick
                self.state["last_event_ts"] = ts_now

            self._stop_event.wait(self.tick_interval_sec)
