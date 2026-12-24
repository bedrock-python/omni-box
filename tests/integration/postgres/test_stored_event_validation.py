"""A row the library wrote stays readable: write-time limits are not applied to it again."""

from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import OmniBoxDomainService, OutboxEvent, OutboxPublisher
from omni_box.core.models.entities import InboxEvent
from omni_box.core.models.enums import EventStatus
from omni_box.core.protocols import EventPublisher, EventRepository
from omni_box.infra.storage.postgres import PostgresInboxRepository, PostgresOutboxRepository
from omni_box.utils import utc_now
from tests.models import ConcreteInboxEvent, ConcreteOutboxEvent

pytestmark = pytest.mark.integration


@pytest.fixture
def sessions(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)


class _RecordingPublisher(EventPublisher):
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def publish(self, event: OutboxEvent, repo: EventRepository[OutboxEvent]) -> None:
        self.sent.append(event.partition_key)


def _outbox_event(partition_key: str, **fields: object) -> OutboxEvent:
    return OutboxEvent.model_validate(
        {
            "aggregate_type": "order",
            "aggregate_id": uuid4(),
            "event_type": "order.created",
            "topic": "orders",
            "partition_key": partition_key,
            "payload": {"n": 1},
            **fields,
        }
    )


async def test__inbox_repository__application_clock_ahead_of_database__redelivery_returns_the_completed_row(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange: the consumer's clock is 5 s ahead, so the row completes "before" it was created
    def delivery() -> InboxEvent:
        ahead = utc_now() + timedelta(seconds=5)
        return InboxEvent(
            message_id="m-1",
            consumer_group="billing",
            source="orders",
            event_type="order.created",
            payload={"n": 1},
            created_at=ahead,
            scheduled_at=ahead,
        )

    async with sessions() as session, session.begin():
        repo = PostgresInboxRepository(session, model_class=ConcreteInboxEvent)
        first = await repo.create(delivery())
        assert await repo.mark_processing(first.id, "inbox-1")
        await repo.mark_completed(first.id, "inbox-1")

    # Act
    async with sessions() as session, session.begin():
        redelivered = await PostgresInboxRepository(session, model_class=ConcreteInboxEvent).create(delivery())

    # Assert
    assert redelivered.id == first.id
    assert redelivered.status == EventStatus.COMPLETED


async def test__outbox_publisher__failed_row_requeued_after_a_year__is_published_with_the_rest(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange
    long_ago = utc_now() - timedelta(days=400)
    old = _outbox_event(
        "old",
        created_at=long_ago,
        scheduled_at=long_ago,
        status=EventStatus.FAILED,
        attempts_made=1,
        max_attempts=1,
        last_error="topic missing",
    )
    async with sessions() as session, session.begin():
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        await repo.create(old)
        await repo.create(_outbox_event("new"))
    async with sessions() as session, session.begin():
        assert await PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent).requeue_failed(old.id)

    # Act
    broker = _RecordingPublisher()
    async with sessions() as session, session.begin():
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        await OutboxPublisher(repo, broker).publish_batch(worker_id="relay-1", batch_size=10)

    # Assert
    assert sorted(broker.sent) == ["new", "old"]


async def test__outbox_repository__header_limits_raised_on_the_domain_service__event_is_stored_and_read(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    # Arrange
    domain = OmniBoxDomainService(header_value_max_length=4096, header_key_max_length=128, headers_max_count=200)
    headers = {"k" * 100: "v" * 4000} | {f"h{i}": "v" for i in range(150)}
    event = domain.create_outbox_event("order", uuid4(), "order.created", "orders", "key", {"n": 1}, headers=headers)

    # Act
    async with sessions() as session, session.begin():
        await PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent).create(event)
    async with sessions() as session, session.begin():
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        fetched = await repo.fetch_and_lock_pending(limit=10, worker_id="relay-1")

    # Assert
    assert [e.headers for e in fetched] == [headers]
