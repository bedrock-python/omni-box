"""``PostgresInboxRepository.bulk_create`` deduplicates by message like ``create`` does."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import InboxEvent, OmniBoxDomainService
from omni_box.infra.storage.postgres import PostgresInboxRepository
from tests.models import ConcreteInboxEvent, ConcreteInboxEventPartitioned

pytestmark = pytest.mark.integration

type Model = type[ConcreteInboxEvent] | type[ConcreteInboxEventPartitioned]

both_tables = pytest.mark.parametrize(
    "model", [ConcreteInboxEvent, ConcreteInboxEventPartitioned], ids=["plain", "partitioned"]
)


def _event(message_id: str, consumer_group: str = "billing") -> InboxEvent:
    return OmniBoxDomainService().create_inbox_event(message_id, consumer_group, "orders", "order.created", {"n": 1})


async def _message_ids(session: AsyncSession, model: Model) -> list[str]:
    return sorted((await session.execute(select(model.message_id))).scalars())


@both_tables
async def test__inbox_bulk_create__message_already_stored__its_row_is_returned(
    async_session: AsyncSession, model: Model
) -> None:
    # Arrange
    repo = PostgresInboxRepository(async_session, model_class=model)
    stored = await repo.create(_event("b"))
    await async_session.commit()

    # Act: b is stored already, c comes twice, and another group reads b for itself
    events = [_event("c"), _event("b"), _event("c"), _event("a"), _event("b", "shipping")]
    created = await repo.bulk_create(events)
    await async_session.commit()

    # Assert
    assert [event.id for event in created] == [events[0].id, stored.id, events[0].id, events[3].id, events[4].id]
    assert await _message_ids(async_session, model) == ["a", "b", "b", "c"]


@both_tables
async def test__inbox_bulk_create__same_messages_from_many_writers__each_stored_once(
    db_engine: AsyncEngine, async_session: AsyncSession, model: Model
) -> None:
    # Arrange: every writer has the same messages, half of them in reverse, one writes them singly
    sessions = async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    message_ids = [f"m-{n:03}" for n in range(50)]

    async def write(order: list[str], bulk: bool) -> list[InboxEvent]:
        async with sessions() as session, session.begin():
            repo = PostgresInboxRepository(session, model_class=model, batch_size=20)
            if bulk:
                return await repo.bulk_create([_event(message_id) for message_id in order])
            return [await repo.create(_event(message_id)) for message_id in order]

    # Act
    results = await asyncio.gather(
        *(write(message_ids[:: 1 if n % 2 else -1], bulk=True) for n in range(6)), write(message_ids, bulk=False)
    )

    # Assert
    assert await _message_ids(async_session, model) == message_ids
    ids_by_message = {(event.message_id, event.id) for result in results for event in result}
    assert Counter(message_id for message_id, _ in ids_by_message) == Counter(message_ids)
