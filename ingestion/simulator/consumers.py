import json
import os
import threading
from typing import Callable

from confluent_kafka import Consumer, KafkaError


class SimulatorCommandConsumer:
    def __init__(
        self,
        on_player_action: Callable[[dict], None],
        on_cdn_command: Callable[[dict], None],
    ) -> None:
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092,kafka3:9092")
        self.group_id = os.getenv("SIM_CONSUMER_GROUP", "streampulse-simulator-control")
        self.player_actions_topic = os.getenv("KAFKA_PLAYER_ACTIONS_TOPIC", "player_actions")
        self.cdn_commands_topic = os.getenv("KAFKA_CDN_COMMANDS_TOPIC", "cdn_commands")

        self.on_player_action = on_player_action
        self.on_cdn_command = on_cdn_command
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._consume_loop, name="sim-control-consumer", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)

    def _consume_loop(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        consumer.subscribe([self.player_actions_topic, self.cdn_commands_topic])
        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    continue
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                except Exception:
                    continue

                topic = msg.topic()
                if topic == self.player_actions_topic:
                    self.on_player_action(payload)
                elif topic == self.cdn_commands_topic:
                    self.on_cdn_command(payload)
        finally:
            consumer.close()
