"""Idempotent Kafka producer. The backend produces ONLY to cdn_commands and engagement_event
(v1.1 override #6); it never consumes Kafka."""

import asyncio
import logging
import threading
import time

import orjson
from confluent_kafka import KafkaException, Producer

from config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_CDN_COMMANDS, TOPIC_ENGAGEMENT

log = logging.getLogger("backend.kafka")
ALLOWED_TOPICS = {TOPIC_CDN_COMMANDS, TOPIC_ENGAGEMENT}
HEALTH_CACHE_S = 5.0


class KafkaDeliveryError(RuntimeError):
    pass


class KafkaOut:
    def __init__(self) -> None:
        # Producer settings from contracts/topics.json producer_defaults.
        self.producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "backend",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
            "compression.type": "lz4",
            "batch.size": 65536,
        })
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()
        self._health: tuple[float, bool] = (0.0, False)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self.producer.poll(0.1)

    async def produce(self, topic: str, key: str | None, value: dict, timeout_s: float = 10.0) -> dict:
        """Produce one record and wait for the broker ack (acks=all)."""
        if topic not in ALLOWED_TOPICS:
            raise ValueError(f"backend may not produce to {topic!r}")
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()

        def on_delivery(err, msg) -> None:
            def settle() -> None:
                if fut.done():
                    return
                if err is not None:
                    fut.set_exception(KafkaDeliveryError(str(err)))
                else:
                    fut.set_result({"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()})
            loop.call_soon_threadsafe(settle)

        payload = orjson.dumps(value)
        try:
            self.producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
        except BufferError:
            await asyncio.to_thread(self.producer.poll, 0.5)
            self.producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
        return await asyncio.wait_for(fut, timeout_s)

    def _check(self) -> bool:
        try:
            md = self.producer.list_topics(timeout=1.5)
        except KafkaException:
            return False
        return bool(md.brokers) and all(t in md.topics for t in ALLOWED_TOPICS)

    async def healthy(self) -> bool:
        ts, ok = self._health
        if time.monotonic() - ts < HEALTH_CACHE_S:
            return ok
        ok = await asyncio.to_thread(self._check)
        self._health = (time.monotonic(), ok)
        return ok

    def close(self) -> None:
        self._stop.set()
        self._poller.join(timeout=2)
        remaining = self.producer.flush(5)
        if remaining:
            log.warning("%d kafka messages not delivered at shutdown", remaining)
