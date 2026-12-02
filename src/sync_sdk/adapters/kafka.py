"""Kafka publisher for the event relay (bring your own broker and client).

The SDK does not depend on a Kafka library. Pass any producer with an
aiokafka-compatible ``send_and_wait``, for example ``aiokafka.AIOKafkaProducer``.
You create, configure (bootstrap servers, TLS, SASL, acks), start, and stop it.
"""

from collections.abc import Sequence
from typing import Any, Protocol

from ..events.envelope import EventEnvelope


class KafkaProducer(Protocol):
    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int | None = None,
        timestamp_ms: int | None = None,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> Any: ...


class KafkaPublisher:
    """Publish envelopes as JSON, keyed by ``partition_key``.

    Events are sent one at a time, each waiting for the broker's
    acknowledgement, so order is preserved per key even when a send is
    retried. Configure the producer with ``acks="all"`` for durability.
    """

    def __init__(self, producer: KafkaProducer):
        self.producer = producer

    async def publish(self, events: Sequence[tuple[str, EventEnvelope]]) -> None:
        for topic, envelope in events:
            await self.producer.send_and_wait(
                topic,
                value=envelope.model_dump_json().encode(),
                key=envelope.partition_key.encode(),
                headers=[
                    ("event_id", str(envelope.event_id).encode()),
                    ("schema_version", envelope.schema_version.encode()),
                ],
            )
