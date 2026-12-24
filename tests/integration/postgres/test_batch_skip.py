"""A skipped inbox event is finished by the batch, not fetched again every lease."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import (
    EventHandlerResult,
    InboxEvent,
    InboxEventRepository,
    OmniBoxDomainService,
    create_inbox_processor,
    handler_skipped,
)
from omni_box.core.models.enums import EventStatus
from omni_box.infra.storage.postgres import PostgresInboxRepository
from omni_box.utils import utc_now
from tests.models import ConcreteInboxEvent, ConcreteInboxEventPartitioned

pytestmark = pytest.mark.integration


@pytest.fixture
def sessions(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)


def _event() -> InboxEvent:
    return OmniBoxDomainService().create_inbox_event("m-1", "billing", "orders", "order.created", {"n": 1})


async def test__inbox_processor__handler_skips__row_is_completed_and_not_fetched_again(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange
    async with sessions() as session, session.begin():
        await PostgresInboxRepository(session, model_class=ConcreteInboxEvent).create(_event())
    calls = 0

    async def handler(event: InboxEvent, repo: InboxEventRepository) -> EventHandlerResult:
        nonlocal calls
        calls += 1
        return handler_skipped()

    # Act: between the cycles the lease of any lock runs out
    results = []
    for _ in range(3):
        async with sessions() as session, session.begin():
            repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
            results.append(await create_inbox_processor(repo, handler).process_batch("inbox-1", 10))
        async with sessions() as session, session.begin():
            await session.execute(
                update(ConcreteInboxEvent)
                .where(ConcreteInboxEvent.locked_at.is_not(None))
                .values(locked_at=utc_now() - timedelta(hours=1))
            )

    # Assert
    assert calls == 1
    assert len(results[0].processed_event_ids) == 1
    assert results[0].remaining_event_ids == set()
    async with sessions() as session:
        row = (await session.execute(select(ConcreteInboxEvent))).scalar_one()
    assert (row.status, row.locked_by, row.attempts_made) == (EventStatus.COMPLETED, None, 0)


async def test__inbox_processor__sibling_already_completed__duplicate_row_is_completed(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange: two rows for one message, as an insert that went around the repository leaves them
    handled: list[str] = []

    async def handler(event: InboxEvent, repo: InboxEventRepository) -> None:
        handled.append(event.message_id)

    async with sessions() as session, session.begin():
        repo = PostgresInboxRepository(session, model_class=ConcreteInboxEventPartitioned)
        for event in (_event(), _event()):
            await session.execute(insert(ConcreteInboxEventPartitioned).values(**repo._prepare_insert_values(event)))

    # Act: one row per cycle, so the second finds the first completed
    for _ in range(2):
        async with sessions() as session, session.begin():
            repo = PostgresInboxRepository(session, model_class=ConcreteInboxEventPartitioned)
            await create_inbox_processor(repo, handler).process_batch("inbox-1", 1)

    # Assert
    assert handled == ["m-1"]
    async with sessions() as session:
        statuses = (await session.execute(select(ConcreteInboxEventPartitioned.status))).scalars().all()
    assert statuses == [EventStatus.COMPLETED, EventStatus.COMPLETED]
