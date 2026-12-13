"""Rolling 60 s per-session churn features, shared by training (train/train_churn.py) and
serving (scorer/app.py) so both compute exactly the same numbers.

Feature order is frozen in ml/features.json -> features.churn.
"""

from __future__ import annotations

from collections import deque

WINDOW_MS = 60_000
HEARTBEAT_MS = 10_000
LADDER = (400, 800, 1500, 3000, 6000)
DEVICES = {"android": 0, "ios": 1, "web": 2, "smart_tv": 3}

FEATURES = [
    "rebuffer_ratio_60s",
    "buffer_events_60s",
    "avg_bitrate_60s",
    "bitrate_drop_pct",
    "dropped_frames_60s",
    "session_age_min",
    "device",
    "node_rebuffer_ratio",
]
CATEGORICAL = ["device"]


def lower_step(bitrate_kbps: int) -> int | None:
    """Next lower rung of the bitrate ladder, or None when already at the bottom."""
    lower = [b for b in LADDER if b < bitrate_kbps]
    return lower[-1] if lower else None


class SessionState:
    """In-memory rolling window for one session (last 60 s of heartbeats)."""

    __slots__ = ("first_ts", "peak_bitrate", "window", "buf_sum", "drop_sum", "bit_sum", "buf_events")

    def __init__(self) -> None:
        self.first_ts: int | None = None
        self.peak_bitrate = 0
        self.window: deque = deque()  # (ts_ms, bitrate, buffering_ms, dropped_frames)
        self.buf_sum = 0
        self.drop_sum = 0
        self.bit_sum = 0
        self.buf_events = 0

    def update(self, ts_ms: int, bitrate: int, buffering_ms: int, dropped: int) -> None:
        if self.first_ts is None or ts_ms < self.first_ts:
            self.first_ts = ts_ms
        if bitrate > self.peak_bitrate:
            self.peak_bitrate = bitrate
        self.window.append((ts_ms, bitrate, buffering_ms, dropped))
        self.buf_sum += buffering_ms
        self.drop_sum += dropped
        self.bit_sum += bitrate
        self.buf_events += 1 if buffering_ms > 0 else 0
        cutoff = ts_ms - WINDOW_MS
        while self.window and self.window[0][0] <= cutoff:
            _, b, buf, d = self.window.popleft()
            self.buf_sum -= buf
            self.drop_sum -= d
            self.bit_sum -= b
            self.buf_events -= 1 if buf > 0 else 0

    def features(self, ts_ms: int, bitrate: int, device: str, node_rebuffer_ratio: float) -> list[float]:
        n = max(len(self.window), 1)
        # Drop vs the peak of the last 60 s (not the whole session): a step-down hurts while it is
        # fresh and fades once the stream is stable, so switched sessions can be scored as recovered.
        peak = max((w[1] for w in self.window), default=0) or bitrate or 1
        return [
            self.buf_sum / (n * HEARTBEAT_MS),
            float(self.buf_events),
            self.bit_sum / n,
            max(0.0, (peak - bitrate) / peak),
            float(self.drop_sum),
            (ts_ms - (self.first_ts or ts_ms)) / 60_000.0,
            float(DEVICES.get(device, -1)),
            float(node_rebuffer_ratio),
        ]
