"""Messages the inbox can never store, against a real Postgres and a log that is acknowledged by position."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import (
    AckHandle,
    AckStrategy,
    ConsumedMessage,
    EventConsumer,
    InboxConsumerRunner,
    InboxEventRepository,
    InboxPersistError,
    StorageDataError,
)
from omni_box.core.protocols.transaction import InboxTransactionProviderProtocol
from omni_box.infra.storage.postgres import PostgresInboxRepository
from tests.models import ConcreteInboxEvent, ConcreteInboxEventPartitioned

pytestmark = pytest.mark.integration

type Model = type[ConcreteInboxEvent] | type[ConcreteInboxEventPartitioned]

NEVER_VALID: list[Any] = [
    pytest.param({"payload": {}}, ValueError, id="empty-payload"),
    pytest.param({"headers": {"tracestate": ""}}, ValueError, id="empty-header"),
    pytest.param({"payload": {"name": "a\x00b"}}, StorageDataError, id="nul-in-payload"),
    pytest.param({"message_id": "a\x00b"}, StorageDataError, id="nul-in-message-id"),
]


class _Log(EventConsumer):
    """One partition: ``commit`` and ``rewind`` move positions, as on Kafka."""

    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self._messages = messages
        self.position = 0
        self.committed = 0

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def getone(self) -> ConsumedMessage:
        offset = self.position
        self.position += 1
        fields: dict[str, Any] = {"message_id": f"m-{offset}", "payload": {"n": offset}} | self._messages[offset]
        return ConsumedMessage(source="orders", event_type="order.created", ack_handle=_Ack(self, offset), **fields)


class _Ack(AckHandle):
    def __init__(self, log: _Log, offset: int) -> None:
        self._log = log
        self._offset = offset

    async def commit(self) -> None:
        self._log.committed = self._offset + 1

    async def rewind(self) -> None:
        self._log.position = self._offset


class _Transactions(InboxTransactionProviderProtocol):
    def __init__(self, engine: AsyncEngine, model: Model) -> None:
        self._sessions = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        self._model = model

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[InboxEventRepository]:
        async with self._sessions.begin() as session:
            yield PostgresInboxRepository(session, model_class=self._model)


@pytest.mark.parametrize("strategy", list(AckStrategy))
@pytest.mark.parametrize("model", [ConcreteInboxEvent, ConcreteInboxEventPartitioned], ids=["plain", "partitioned"])
@pytest.mark.parametrize(("bad", "expected"), NEVER_VALID)
async def test__inbox_runner__invalid_message_with_callback__is_put_aside_and_the_next_one_stored(
    db_engine: AsyncEngine,
    async_session: AsyncSession,
    bad: dict[str, Any],
    expected: type[Exception],
    model: Model,
    strategy: AckStrategy,
) -> None:
    # Arrange
    log = _Log([bad, {}])
    put_aside: list[tuple[ConsumedMessage, Exception]] = []

    async def on_invalid_message(message: ConsumedMessage, error: Exception) -> None:
        put_aside.append((message, error))

    runner = InboxConsumerRunner(
        log,
        _Transactions(db_engine, model),
        worker_id="billing-1",
        consumer_group="billing",
        ack_strategy=strategy,
        on_invalid_message=on_invalid_message,
    )

    # Act
    first = await runner.process_one()
    second = await runner.process_one()

    # Assert
    assert (first.committed, first.event_id, first.processed, first.duplicate) == (True, None, False, False)
    [(message, error)] = put_aside
    assert message.message_id == bad.get("message_id", "m-0")
    assert isinstance(error, expected)
    assert second.committed is True
    assert log.committed == 2
    assert (await async_session.execute(select(model.message_id))).scalars().all() == ["m-1"]


@pytest.mark.parametrize(("bad", "expected"), NEVER_VALID)
async def test__inbox_runner__invalid_message_without_callback__raises_and_is_read_again(
    db_engine: AsyncEngine, bad: dict[str, Any], expected: type[Exception]
) -> None:
    # Arrange
    log = _Log([bad, {}])
    runner = InboxConsumerRunner(
        log, _Transactions(db_engine, ConcreteInboxEvent), worker_id="billing-1", consumer_group="billing"
    )

    # Act
    with pytest.raises(InboxPersistError if expected is StorageDataError else expected):
        await runner.process_one()

    # Assert
    assert (log.position, log.committed) == (0, 0)
