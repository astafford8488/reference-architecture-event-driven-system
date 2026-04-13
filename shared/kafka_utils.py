"""
Kafka producer and consumer utilities for the document processing pipeline.

Wraps ``confluent-kafka`` with opinionated defaults:
- JSON serialization via Pydantic models
- Correlation-ID-based partitioning for ordering guarantees
- Automatic dead-letter queue (DLQ) routing on handler failures
- Graceful shutdown via OS signal handlers

Usage::

    from shared.config import Settings
    from shared.kafka_utils import EventProducer, EventConsumer

    settings = Settings()
    producer = EventProducer(settings)
    producer.publish("document.uploaded", event)

    consumer = EventConsumer(settings, "classification-worker", ["document.uploaded"])
    consumer.consume(my_handler)
"""

from __future__ import annotations

import json
import logging
import signal
import sys
from typing import Any, Callable, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from shared.config import Settings
from shared.events import BaseEvent, deserialize_event

logger = logging.getLogger(__name__)

# ── Topic Catalog ────────────────────────────────────────────────────────────

#: All topics used by the pipeline, with their intended partition counts.
PIPELINE_TOPICS: dict[str, int] = {
    "document.uploaded": 3,
    "document.classified": 3,
    "document.extracted": 3,
    "document.validated": 3,
    "document.failed": 3,
    "document.processed": 3,
    "document.dlq": 1,
}


# ── Topic Management ────────────────────────────────────────────────────────


def create_topics(settings: Settings, *, replication_factor: int = 1) -> None:
    """Ensure all pipeline topics exist with the correct partition counts.

    This is idempotent — existing topics are left untouched. Intended to be
    called once at service startup or via a bootstrap script.

    Args:
        settings: Application settings containing the broker address.
        replication_factor: Number of replicas per partition (use 1 for local dev,
            3 for production).
    """
    admin = AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})

    new_topics = [
        NewTopic(
            topic=name,
            num_partitions=partitions,
            replication_factor=replication_factor,
        )
        for name, partitions in PIPELINE_TOPICS.items()
    ]

    futures = admin.create_topics(new_topics)

    for topic, future in futures.items():
        try:
            future.result()  # Block until topic is created
            logger.info("Created topic: %s", topic)
        except KafkaException as exc:
            # TOPIC_ALREADY_EXISTS is not an error in idempotent creation
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                logger.debug("Topic already exists: %s", topic)
            else:
                logger.error("Failed to create topic %s: %s", topic, exc)
                raise


# ── Producer ─────────────────────────────────────────────────────────────────


class EventProducer:
    """Publishes pipeline events to Kafka topics.

    Uses the event's ``correlation_id`` as the message key so that all events
    for a single document land on the same partition, preserving ordering.

    Args:
        settings: Application settings with Kafka broker addresses.
    """

    def __init__(self, settings: Settings) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "acks": "all",
                "enable.idempotence": True,
                "max.in.flight.requests.per.connection": 5,
                "retries": 5,
                "retry.backoff.ms": 200,
                "linger.ms": 10,
                "compression.type": "snappy",
            }
        )

    @staticmethod
    def _delivery_callback(err: Optional[Any], msg: Any) -> None:
        """Log delivery status for each produced message."""
        if err is not None:
            logger.error(
                "Message delivery failed: topic=%s error=%s",
                msg.topic() if msg else "unknown",
                err,
            )
        else:
            logger.debug(
                "Message delivered: topic=%s partition=%d offset=%d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def publish(self, topic: str, event: BaseEvent) -> None:
        """Serialize and publish an event to a Kafka topic.

        Args:
            topic: Target Kafka topic name.
            event: Pydantic event model to serialize.

        Raises:
            BufferError: If the internal producer queue is full.
        """
        key = str(event.correlation_id).encode("utf-8")
        value = event.model_dump_json().encode("utf-8")

        self._producer.produce(
            topic=topic,
            key=key,
            value=value,
            callback=self._delivery_callback,
        )
        self._producer.poll(0)  # Trigger delivery callbacks

        logger.info(
            "Published event: type=%s correlation_id=%s topic=%s",
            event.event_type,
            event.correlation_id,
            topic,
        )

    def flush(self, timeout: float = 10.0) -> int:
        """Block until all buffered messages are delivered.

        Args:
            timeout: Maximum seconds to wait.

        Returns:
            Number of messages still in the queue (0 means all delivered).
        """
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.warning("%d messages still in producer queue after flush", remaining)
        return remaining

    def close(self) -> None:
        """Flush and release producer resources."""
        self.flush()


# ── Consumer ─────────────────────────────────────────────────────────────────


class EventConsumer:
    """Consumes pipeline events from one or more Kafka topics.

    Provides at-least-once delivery semantics with manual offset commits
    after successful handler execution. Failed messages are routed to the
    ``document.dlq`` topic for later inspection.

    Args:
        settings: Application settings with Kafka broker addresses.
        group_id: Consumer group identifier for this worker type.
        topics: List of topic names to subscribe to.
    """

    DLQ_TOPIC = "document.dlq"

    def __init__(
        self,
        settings: Settings,
        group_id: str,
        topics: list[str],
    ) -> None:
        self._settings = settings
        self._topics = topics
        self._running = False

        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "max.poll.interval.ms": 300_000,
                "session.timeout.ms": 45_000,
            }
        )

        # DLQ producer for routing failures
        self._dlq_producer = EventProducer(settings)

    def close(self) -> None:
        """Close the underlying Kafka consumer and DLQ producer."""
        if self._consumer is not None:
            self._consumer.close()
        self._dlq_producer.close()

    def _setup_signal_handlers(self) -> None:
        """Install signal handlers for graceful shutdown."""

        def _shutdown(signum: int, _frame: Any) -> None:
            sig_name = signal.Signals(signum).name
            logger.info("Received %s — initiating graceful shutdown", sig_name)
            self._running = False

        signal.signal(signal.SIGINT, _shutdown)
        signal.signal(signal.SIGTERM, _shutdown)

    def consume(
        self,
        handler_fn: Callable[[BaseEvent], None],
        *,
        poll_timeout: float = 1.0,
    ) -> None:
        """Start the consume loop, dispatching each event to *handler_fn*.

        Blocks the calling thread until a shutdown signal is received.
        On handler failure, the raw message is forwarded to the DLQ topic
        and the offset is committed so the consumer moves on.

        Args:
            handler_fn: Callable that processes a single deserialized event.
                Must raise on failure to trigger DLQ routing.
            poll_timeout: Seconds to wait for a message per poll cycle.
        """
        self._running = True
        self._setup_signal_handlers()
        self._consumer.subscribe(self._topics)

        logger.info(
            "Consumer started: group=%s topics=%s",
            self._consumer.memberid() or "pending",
            self._topics,
        )

        try:
            while self._running:
                msg = self._consumer.poll(poll_timeout)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(
                            "Reached end of partition: topic=%s partition=%d",
                            msg.topic(),
                            msg.partition(),
                        )
                        continue
                    logger.error("Consumer error: %s", msg.error())
                    continue

                self._process_message(msg, handler_fn)

        except KeyboardInterrupt:
            logger.info("Keyboard interrupt — shutting down consumer")
        finally:
            self._consumer.close()
            self._dlq_producer.close()
            logger.info("Consumer shut down cleanly")

    def _process_message(
        self,
        msg: Any,
        handler_fn: Callable[[BaseEvent], None],
    ) -> None:
        """Deserialize, handle, and commit a single message.

        On failure, routes the raw payload to the DLQ topic.
        """
        raw_value = msg.value()

        try:
            payload = json.loads(raw_value)
            event = deserialize_event(payload)

            logger.info(
                "Processing event: type=%s correlation_id=%s",
                event.event_type,
                event.correlation_id,
            )

            handler_fn(event)
            self._consumer.commit(message=msg)

            logger.debug(
                "Committed offset: topic=%s partition=%d offset=%d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

        except Exception:
            logger.exception(
                "Handler failed for message on topic=%s partition=%d offset=%d — routing to DLQ",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )
            self._send_to_dlq(msg)
            self._consumer.commit(message=msg)

    def _send_to_dlq(self, msg: Any) -> None:
        """Forward a failed message to the dead-letter queue.

        Preserves the original message key and wraps the value with
        error metadata.
        """
        try:
            dlq_payload = {
                "original_topic": msg.topic(),
                "original_partition": msg.partition(),
                "original_offset": msg.offset(),
                "original_key": msg.key().decode("utf-8") if msg.key() else None,
                "original_value": msg.value().decode("utf-8") if msg.value() else None,
            }

            self._dlq_producer._producer.produce(
                topic=self.DLQ_TOPIC,
                key=msg.key(),
                value=json.dumps(dlq_payload).encode("utf-8"),
                callback=EventProducer._delivery_callback,
            )
            self._dlq_producer._producer.poll(0)

            logger.info("Routed failed message to DLQ: topic=%s", self.DLQ_TOPIC)
        except Exception:
            logger.exception("Failed to route message to DLQ — message is lost")
