"""An error message PostgreSQL cannot store as it is does not undo the batch it came from."""

from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import OmniBoxDomainService, OutboxEvent, OutboxPublisher
from omni_box.core.models.enums import EventStatus
from omni_box.core.protocols import EventRepository
from omni_box.infra.storage.postgres import PostgresOutboxRepository
from tests.models import ConcreteOutboxEvent

pytestmark = pytest.mark.integration


class _Broker:
    """Rejects one event with the given message and takes the rest."""

    def __init__(self, error: str) -> None:
        self.published: list[str] = []
        self._error = error

    async def publish(self, event: OutboxEvent, repo: EventRepository[OutboxEvent]) -> None:
        if event.event_type == "order.bad":
            raise ValueError(self._error)
        self.published.append(event.event_type)


@pytest.mark.parametrize(
    ("error", "stored"),
    [
        ("invalid value 'a\x00b'", "ValueError: invalid value 'a\ufffdb'"),
        ("no such file: \udcff.csv", "ValueError: no such file: ?.csv"),
    ],
    ids=["nul", "lone-surrogate"],
)
async def test__outbox_publisher__error_text_postgres_cannot_store__batch_is_committed(
    db_engine: AsyncEngine, error: str, stored: str
) -> None:
    # Arrange
    sessions = async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    domain = OmniBoxDomainService()
    async with sessions() as session, session.begin():
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        for event_type in ("order.good", "order.bad"):
            await repo.create(
                domain.create_outbox_event("order", uuid4(), event_type, "orders.events", event_type, {"n": 1})
            )
    broker = _Broker(error)

    # Act: a second cycle republishes whatever the first one failed to commit
    for _ in range(2):
        async with sessions() as session, session.begin():
            publisher = OutboxPublisher(PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent), broker)
            result = await publisher.publish_batch(worker_id="relay-1", batch_size=10)
            assert result.commit_failed is False

    # Assert
    assert broker.published == ["order.good"]
    async with sessions() as session:
        rows = {row.event_type: row for row in (await session.execute(select(ConcreteOutboxEvent))).scalars()}
    assert rows["order.good"].status == EventStatus.COMPLETED
    assert (rows["order.bad"].status, rows["order.bad"].attempts_made) == (EventStatus.PENDING, 1)
    assert rows["order.bad"].last_error == stored
