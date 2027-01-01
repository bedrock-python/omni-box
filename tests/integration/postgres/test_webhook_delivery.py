"""Webhooks over the real outbox table: one dead receiver must not hold up the others."""

from __future__ import annotations

import base64
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from omni_box import OmniBoxDomainService, OutboxEvent, OutboxPublisher
from omni_box.core.converters import EnvelopeEventConverter
from omni_box.core.models.enums import EventStatus
from omni_box.infra.brokers.webhook import WebhookEndpoint, WebhookEventPublisher
from omni_box.infra.storage.postgres import PostgresOutboxRepository
from tests.models import ConcreteOutboxEvent

pytestmark = pytest.mark.integration

SECRET = "whsec_" + base64.b64encode(b"k" * 24).decode()
RECEIVERS = ("dead", "alive", "alive", "dead", "alive")


async def test__relay__one_receiver_is_down__the_others_get_their_events(db_engine: AsyncEngine) -> None:
    # Arrange
    sessions = async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    domain = OmniBoxDomainService(max_attempts=6)
    receiver_of: dict[UUID, str] = {}
    async with sessions() as session, session.begin():
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        for n, receiver in enumerate(RECEIVERS):
            event = domain.create_outbox_event(
                aggregate_type="order",
                aggregate_id=uuid4(),
                event_type="order.created",
                topic="webhooks",
                partition_key=f"{receiver}-{n}",
                payload={"n": n},
            )
            await repo.create(event)
            receiver_of[event.id] = receiver

    async def endpoint_for(event: OutboxEvent) -> WebhookEndpoint:
        return WebhookEndpoint(f"https://{receiver_of[event.id]}.example/", SECRET)

    delivered: list[str] = []

    def receive(request: httpx.Request) -> httpx.Response:
        if request.url.host == "dead.example":
            raise httpx.ConnectTimeout("")
        delivered.append(request.headers["webhook-id"])
        return httpx.Response(200)

    # Act
    async with httpx.AsyncClient(transport=httpx.MockTransport(receive)) as client, sessions() as session:
        publisher = WebhookEventPublisher(client, endpoint_for, EnvelopeEventConverter())
        async with session.begin():
            repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
            await OutboxPublisher(repo, publisher).publish_batch(worker_id="relay-1", batch_size=100)

    # Assert
    async with sessions() as session:
        repo = PostgresOutboxRepository(session, model_class=ConcreteOutboxEvent)
        rows = [row for event_id in receiver_of if (row := await repo.get_by_id(event_id))]
    assert sorted(delivered) == sorted(str(i) for i, receiver in receiver_of.items() if receiver == "alive")
    assert {(receiver_of[row.id], row.status, row.attempts_made) for row in rows} == {
        ("alive", EventStatus.COMPLETED, 0),
        ("dead", EventStatus.PENDING, 1),
    }
