"""Kafka consumer adapter for omni-box Inbox runner (pure aiokafka)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakValueDictionary

import meteorjson as orjson
from aiokafka import AIOKafkaConsumer, TopicPartition
from pydantic import JsonValue

from ....core.protocols import (
    AckHandle,
    ConsumedMessage,
    EnvelopeData,
    EnvelopeParser,
    EventConsumer,
)

if TYPE_CHECKING:
    from aiokafka.structs import ConsumerRecord


class DefaultEnvelopeParser(EnvelopeParser):
    """Default envelope unwrapper for omni-box."""

    def parse(self, raw_payload: dict[str, JsonValue], headers: dict[str, str] | None) -> EnvelopeData:
        payload = raw_payload
        schema_version = (headers or {}).get("schema_version")
        trace_id = (headers or {}).get("trace_id")
        correlation_id = (headers or {}).get("correlation_id")
        causation_id = (headers or {}).get("causation_id")

        if isinstance(raw_payload, dict) and "payload" in raw_payload:
            if not schema_version:
                schema_version = cast(str | None, raw_payload.get("schema_version"))
            if not trace_id:
                trace_id = cast(str | None, raw_payload.get("trace_id"))
            if not correlation_id:
                correlation_id = cast(str | None, raw_payload.get("correlation_id"))
            if not causation_id:
                causation_id = cast(str | None, raw_payload.get("causation_id"))
            payload = cast(dict[str, JsonValue], raw_payload["payload"])

        return EnvelopeData(
            payload=payload,
            schema_version=schema_version,
            trace_id=trace_id,
            correlation_id=correlation_id,
            causation_id=causation_id,
        )


class _PartitionProgress:
    """Which records of one partition were read, and which of them are finished.

    A Kafka commit is a position: it acknowledges every record before it. With
    several records of a partition in flight, a later one can finish first, so
    what gets committed is the oldest record that is not finished yet, or the end
    of what was read when there is none.

    A partition that comes back after a rebalance is read again from the committed
    offset. A record at or below ``_read_to`` that nobody rewound to means that, or
    a ``seek`` by the application, and the partition starts over with a new object.
    Handles of the old one then do nothing: their records are delivered again.
    """

    def __init__(self, consumer: AIOKafkaConsumer, partition: TopicPartition, offset: int) -> None:
        self._consumer = consumer
        self._partition = partition
        self._committed = offset
        self._read_to = offset - 1
        self._end = offset
        # Weak: a message the application dropped without a commit or a rewind must not hold the offset back.
        self._in_flight: WeakValueDictionary[int, _KafkaCommitAckHandle] = WeakValueDictionary()
        self._rewound: set[int] = set()
        self._commit_lock = asyncio.Lock()
        self.abandoned = False

    def follows(self, offset: int) -> bool:
        """Whether a record with this offset continues what was read, rather than starting over."""
        return offset > self._read_to

    def deliver(self, offset: int) -> _KafkaCommitAckHandle:
        handle = _KafkaCommitAckHandle(self, offset)
        # Rewound records behind this one will not come again: the application
        # sought past them, or the broker deleted them.
        self._rewound = {rewound for rewound in self._rewound if rewound > offset}
        self._in_flight[offset] = handle
        self._read_to = offset
        self._end = max(self._end, offset + 1)
        return handle

    async def finish(self, offset: int) -> None:
        self._in_flight.pop(offset, None)
        self._rewound.discard(offset)
        async with self._commit_lock:
            position = min([*self._in_flight.keys(), *self._rewound], default=self._end)
            if self.abandoned or position == self._committed:
                return
            await self._consumer.commit({self._partition: position})
            self._committed = position

    def rewind(self, offset: int) -> None:
        if self.abandoned:
            return
        if self._partition not in self._consumer.assignment():
            self.abandoned = True
            return
        self._in_flight.pop(offset, None)
        self._rewound.add(offset)
        # Above ``_read_to`` the partition is already on its way back to an earlier record.
        if offset <= self._read_to:
            self._consumer.seek(self._partition, offset)
            self._read_to = offset - 1


class _KafkaCommitAckHandle(AckHandle):
    """Per-record handle over the progress of the record's partition."""

    def __init__(self, progress: _PartitionProgress, offset: int) -> None:
        self._progress = progress
        self._offset = offset

    async def commit(self) -> None:
        """Mark the record finished and commit up to the oldest record that is not.

        While an earlier record of the partition is in flight nothing past it is
        committed; the commit of that record then covers this one.
        """
        await self._progress.finish(self._offset)

    async def rewind(self) -> None:
        """Seek the partition back to this record, so the next fetch returns it again.

        A partition that is no longer assigned is left alone: whoever owns it now
        starts from the committed offset, which is this record or an earlier one.
        """
        self._progress.rewind(self._offset)


class KafkaEventConsumer(EventConsumer):
    """Adapter around a pre-configured ``aiokafka.AIOKafkaConsumer``.

    The caller is responsible for instantiating the consumer with the correct
    bootstrap servers, ``group_id``, topic subscriptions and (typically)
    ``enable_auto_commit=False``. This adapter only normalizes records into
    :class:`ConsumedMessage` and exposes a per-record commit ack handle.

    Several messages may be in flight at once. Commit or rewind each of them: the
    committed offset does not pass a message that is still held.
    """

    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        *,
        payload_loader: Callable[[ConsumerRecord], dict[str, JsonValue]] | None = None,
        message_id_getter: Callable[[ConsumerRecord, dict[str, str] | None], str] | None = None,
        event_type_getter: Callable[[ConsumerRecord, dict[str, JsonValue], dict[str, str] | None], str] | None = None,
        source_getter: Callable[[ConsumerRecord, dict[str, str] | None], str] | None = None,
        envelope_parser: EnvelopeParser | None = None,
    ) -> None:
        self._consumer = consumer
        self._payload_loader = payload_loader or self._default_payload_loader
        self._message_id_getter = message_id_getter or self._default_message_id_getter
        self._event_type_getter = event_type_getter or self._default_event_type_getter
        self._source_getter = source_getter or self._default_source_getter
        self._envelope_parser = envelope_parser or DefaultEnvelopeParser()
        self._progress: dict[TopicPartition, _PartitionProgress] = {}

    async def start(self) -> None:
        await self._consumer.start()

    async def stop(self) -> None:
        await self._consumer.stop()

    async def getone(self) -> ConsumedMessage:
        record = await self._consumer.getone()
        headers = self._decode_headers(record)
        raw_payload = self._payload_loader(record)
        message_id = self._message_id_getter(record, headers)
        event_type = self._event_type_getter(record, raw_payload, headers)
        source = self._source_getter(record, headers)
        envelope = self._envelope_parser.parse(raw_payload, headers)

        return ConsumedMessage(
            message_id=message_id,
            source=source,
            event_type=event_type,
            payload=envelope.payload,
            headers=headers,
            trace_id=envelope.trace_id,
            correlation_id=envelope.correlation_id,
            causation_id=envelope.causation_id,
            schema_version=envelope.schema_version,
            ack_handle=self._deliver(record),
            raw_message=record,
        )

    def _deliver(self, record: ConsumerRecord) -> AckHandle:
        partition = TopicPartition(record.topic, record.partition)
        progress = self._progress.get(partition)
        if progress is None or progress.abandoned or not progress.follows(record.offset):
            if progress is not None:
                progress.abandoned = True
            progress = self._progress[partition] = _PartitionProgress(self._consumer, partition, record.offset)
        return progress.deliver(record.offset)

    @staticmethod
    def _decode_headers(record: ConsumerRecord) -> dict[str, str] | None:
        if not record.headers:
            return None
        decoded: dict[str, str] = {}
        for k, v in record.headers:
            if v is not None:
                decoded[k] = v.decode("utf-8", errors="replace")
        return decoded or None

    @staticmethod
    def _default_payload_loader(record: ConsumerRecord) -> dict[str, JsonValue]:
        v = record.value
        if v is None:
            raise ValueError("Empty payload")
        payload: Any = orjson.loads(v) if isinstance(v, bytes) else v
        if not isinstance(payload, dict):
            raise TypeError("Payload must be dict")
        return cast(dict[str, JsonValue], payload)

    @staticmethod
    def _default_message_id_getter(record: ConsumerRecord, headers: dict[str, str] | None) -> str:
        if headers:
            mid = headers.get("message_id") or headers.get("event_id")
            if mid:
                return mid
        return f"{record.topic}:{record.partition}:{record.offset}"

    @staticmethod
    def _default_event_type_getter(
        record: ConsumerRecord, payload: dict[str, JsonValue], headers: dict[str, str] | None
    ) -> str:
        if headers and headers.get("event_type"):
            return headers["event_type"]
        pet = payload.get("event_type")
        if isinstance(pet, str) and pet.strip():
            return pet
        return str(record.topic)

    @staticmethod
    def _default_source_getter(record: ConsumerRecord, headers: dict[str, str] | None) -> str:
        if headers:
            src = headers.get("source") or headers.get("source_service")
            if src:
                return src
        return str(record.topic)


__all__ = ["DefaultEnvelopeParser", "KafkaEventConsumer"]
