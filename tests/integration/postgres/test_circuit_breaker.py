"""An open circuit breaker against the real inbox table: nothing is handled, nothing stays locked."""

from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import (
    BatchProcessingResult,
    InboxEvent,
    InboxEventRepository,
    OmniBoxDomainService,
    create_inbox_processor,
)
from omni_box.core.pipeline.steps import CircuitBreakerStep
from omni_box.core.services.metrics import NoOpInboxMetrics
from omni_box.infra.storage.postgres import PostgresInboxRepository
from tests.models import ConcreteInboxEvent

pytestmark = pytest.mark.integration


class _Metrics(NoOpInboxMetrics):
    def __init__(self) -> None:
        self.duplicates = 0

    def inc_duplicate(self, count: int = 1, event_type: str | None = None, status: str | None = None) -> None:
        self.duplicates += count


async def test__circuit_breaker__downstream_down__handler_rests_until_recovery_and_rows_are_unlocked(
    db_engine: AsyncEngine,
) -> None:
    # Arrange: ten rows, a downstream that is down, one breaker shared by every cycle
    sessions = async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    domain = OmniBoxDomainService()
    async with sessions() as session, session.begin():
        repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
        for n in range(10):
            await repo.create(domain.create_inbox_event(f"m-{n}", "billing", "orders", "order.created", {"n": n}))

    breaker = CircuitBreakerStep[InboxEvent](failure_threshold=3, recovery_timeout_seconds=60)
    metrics = _Metrics()
    calls = 0

    async def handler(event: InboxEvent, repo: InboxEventRepository) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("downstream is down")

    async def cycle() -> BatchProcessingResult[InboxEvent]:
        async with sessions() as session, session.begin():
            repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
            processor = create_inbox_processor(
                repo, handler, metrics=metrics, additional_steps_before=[breaker], retry_backoff_base_seconds=3600
            )
            return await processor.process_batch(worker_id="inbox-1", batch_size=10)

    # Act
    first = await cycle()
    later = [await cycle() for _ in range(3)]

    # Assert: three failures open it, and no later cycle calls the handler
    assert calls == 3
    assert len(first.failed_counted) == 3
    assert len(first.remaining_event_ids) == 7
    assert [len(result.remaining_event_ids) for result in later] == [7, 7, 7]
    assert metrics.duplicates == 0
    async with sessions() as session:
        locked = await session.execute(select(ConcreteInboxEvent.id).where(ConcreteInboxEvent.locked_by.is_not(None)))
        assert locked.scalars().all() == []
