"""One inbox handler's failure stays with its own event when a batch shares a transaction."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable

import pytest
import pytest_asyncio
from sqlalchemy import Column, MetaData, String, Table, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import (
    BatchProcessingResult,
    EventHandlerResult,
    InboxEvent,
    InboxEventRepository,
    OmniBoxDomainService,
    create_inbox_processor,
    handler_retry,
)
from omni_box.core.models.enums import EventStatus
from omni_box.infra.storage.postgres import PostgresInboxRepository
from tests.models import ConcreteInboxEvent

pytestmark = pytest.mark.integration

type Handler = Callable[[InboxEvent, InboxEventRepository], Awaitable[EventHandlerResult | None]]

_metadata = MetaData()
_invoices = Table("batch_failure_invoices", _metadata, Column("order_id", String(50), primary_key=True))


@pytest_asyncio.fixture
async def sessions(db_engine: AsyncEngine) -> AsyncGenerator[async_sessionmaker[AsyncSession], None]:
    async with db_engine.begin() as conn:
        await conn.run_sync(_metadata.create_all)
    yield async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    async with db_engine.begin() as conn:
        await conn.run_sync(_metadata.drop_all)


async def _write_invoice(event: InboxEvent, repo: InboxEventRepository) -> None:
    assert isinstance(repo, PostgresInboxRepository)
    await repo.session.execute(insert(_invoices).values(order_id=event.message_id))


async def _store(sessions: async_sessionmaker[AsyncSession], message_ids: list[str], max_attempts: int = 6) -> None:
    domain = OmniBoxDomainService(max_attempts=max_attempts)
    async with sessions() as session, session.begin():
        repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
        for message_id in message_ids:
            await repo.create(domain.create_inbox_event(message_id, "billing", "orders", "order.created", {"n": 1}))


async def _run_batch(sessions: async_sessionmaker[AsyncSession], handler: Handler) -> BatchProcessingResult[InboxEvent]:
    async with sessions() as session, session.begin():
        repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
        processor = create_inbox_processor(repo, handler, retry_backoff_base_seconds=0)
        return await processor.process_batch(worker_id="inbox-1", batch_size=10)


async def _rows(sessions: async_sessionmaker[AsyncSession]) -> dict[str, tuple[EventStatus, int]]:
    async with sessions() as session:
        rows = (await session.execute(select(ConcreteInboxEvent))).scalars().all()
        return {row.message_id: (row.status, row.attempts_made) for row in rows}


async def _invoiced(sessions: async_sessionmaker[AsyncSession]) -> set[str]:
    async with sessions() as session:
        return set((await session.execute(select(_invoices.c.order_id))).scalars().all())


async def test__inbox_processor__handler_hits_database_error__fails_that_event_alone(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange: B's invoice exists already, so its handler violates the primary key
    await _store(sessions, ["A", "B", "C"], max_attempts=2)
    async with sessions() as session, session.begin():
        await session.execute(insert(_invoices).values(order_id="B"))

    # Act
    first = await _run_batch(sessions, _write_invoice)
    after_first = await _rows(sessions)
    await _run_batch(sessions, _write_invoice)

    # Assert: A and C are done, and B spends its budget instead of undoing the batch forever
    assert first.commit_failed is False
    assert after_first == {
        "A": (EventStatus.COMPLETED, 0),
        "B": (EventStatus.PENDING, 1),
        "C": (EventStatus.COMPLETED, 0),
    }
    assert (await _rows(sessions))["B"] == (EventStatus.FAILED, 2)
    assert await _invoiced(sessions) == {"A", "B", "C"}


@pytest.mark.parametrize("returns_failure", [False, True], ids=["raises", "returns-handler-retry"])
async def test__inbox_processor__handler_fails_after_writing__its_writes_are_undone(
    sessions: async_sessionmaker[AsyncSession], returns_failure: bool
) -> None:
    # Arrange
    await _store(sessions, ["A", "B", "C"])

    async def fails_for_b(event: InboxEvent, repo: InboxEventRepository) -> EventHandlerResult | None:
        await _write_invoice(event, repo)
        if event.message_id != "B":
            return None
        if returns_failure:
            return handler_retry("downstream not ready")
        raise RuntimeError("downstream not ready")

    # Act
    await _run_batch(sessions, fails_for_b)

    # Assert: the retry starts clean, and the neighbours keep their work
    assert await _invoiced(sessions) == {"A", "C"}
    assert (await _rows(sessions))["B"] == (EventStatus.PENDING, 1)

    # Act: the retry goes through
    await _run_batch(sessions, _write_invoice)

    # Assert
    assert await _invoiced(sessions) == {"A", "B", "C"}
    assert (await _rows(sessions))["B"] == (EventStatus.COMPLETED, 1)
