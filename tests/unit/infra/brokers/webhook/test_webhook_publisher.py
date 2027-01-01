"""WebhookEventPublisher: what is sent, how it is signed, and what counts as a failure."""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable
from unittest.mock import AsyncMock

import httpx
import meteorjson as orjson
import pytest
from standardwebhooks import Webhook

from omni_box.core.converters import RawEventConverter
from omni_box.core.exceptions import TransientError
from omni_box.core.models.entities import OutboxEvent
from omni_box.infra.brokers.webhook import WebhookDeliveryError, WebhookEndpoint, WebhookEventPublisher
from tests.helpers import create_fake_event

pytestmark = pytest.mark.unit

SECRET = "whsec_" + base64.b64encode(b"k" * 24).decode()
URL = "https://receiver.example/hooks"


def _publisher(
    handler: Callable[[httpx.Request], httpx.Response], *, url: str = URL, secret: str = SECRET
) -> WebhookEventPublisher:
    async def endpoint_for(event: OutboxEvent) -> WebhookEndpoint:
        return WebhookEndpoint(url, secret)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return WebhookEventPublisher(client, endpoint_for, RawEventConverter())


async def test__publish__accepted__receiver_verifies_it_with_standard_webhooks() -> None:
    # Arrange
    requests: list[httpx.Request] = []

    def receive(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(204)

    event = create_fake_event(payload={"name": "Zoë", "n": 1}, headers={"internal": "yes"})

    # Act
    await _publisher(receive).publish(event, AsyncMock())

    # Assert
    (request,) = requests
    assert (request.method, str(request.url)) == ("POST", URL)
    assert Webhook(SECRET).verify(request.content, dict(request.headers)) == event.payload
    assert orjson.loads(request.content) == event.payload
    assert request.headers["webhook-id"] == str(event.id)
    assert request.headers["content-type"] == "application/json"
    assert "internal" not in request.headers


@pytest.mark.parametrize("status", [301, 400, 410, 429, 500, 503])
async def test__publish__status_outside_2xx__raises_and_follows_nothing(status: int) -> None:
    # Arrange
    requests: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, headers={"location": "https://elsewhere.example/"})

    # Act / Assert
    with pytest.raises(WebhookDeliveryError, match=str(status)):
        await _publisher(answer).publish(create_fake_event(), AsyncMock())
    assert len(requests) == 1


@pytest.mark.parametrize("error", [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")])
async def test__publish__no_connection_or_answer__raises_an_error_that_counts(error: httpx.HTTPError) -> None:
    # Arrange
    def fail(request: httpx.Request) -> httpx.Response:
        raise error

    # Act
    with pytest.raises(WebhookDeliveryError, match=type(error).__name__) as caught:
        await _publisher(fail).publish(create_fake_event(), AsyncMock())

    # Assert
    assert not isinstance(caught.value, (TransientError, TimeoutError))


@pytest.mark.parametrize("url", ["", "ftp://receiver.example/", "https://receiver.example:port/"])
async def test__publish__unusable_url__raises_delivery_error(url: str) -> None:
    async def endpoint_for(event: OutboxEvent) -> WebhookEndpoint:
        return WebhookEndpoint(url, SECRET)

    # Act / Assert
    async with httpx.AsyncClient() as client:
        with pytest.raises(WebhookDeliveryError):
            await WebhookEventPublisher(client, endpoint_for, RawEventConverter()).publish(
                create_fake_event(), AsyncMock()
            )


async def test__publish__endpoint_answers_a_byte_at_a_time__stops_at_the_timeout() -> None:
    # Arrange
    async def drip(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            for byte in b"HTTP/1.1 200 OK\r\nx: " + b"y" * 1000:
                writer.write(bytes([byte]))
                await writer.drain()
                await asyncio.sleep(0.05)
        except ConnectionError:
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(drip, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def endpoint_for(event: OutboxEvent) -> WebhookEndpoint:
        return WebhookEndpoint(f"http://127.0.0.1:{port}/", SECRET)

    # Act
    started = asyncio.get_running_loop().time()
    async with httpx.AsyncClient(trust_env=False) as client:
        with pytest.raises(WebhookDeliveryError, match=r"within 0\.3s"):
            await WebhookEventPublisher(client, endpoint_for, RawEventConverter(), timeout=0.3).publish(
                create_fake_event(), AsyncMock()
            )
    took = asyncio.get_running_loop().time() - started
    server.close()

    # Assert
    assert took < 2


@pytest.mark.parametrize("secret", ["", "whsec_", "whsec_not base64!"])
async def test__publish__unusable_secret__sends_nothing(secret: str) -> None:
    # Arrange
    requests: list[httpx.Request] = []

    def receive(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(204)

    # Act / Assert
    with pytest.raises(ValueError, match="secret"):
        await _publisher(receive, secret=secret).publish(create_fake_event(), AsyncMock())
    assert requests == []


def test__webhook_endpoint__repr__hides_the_secret() -> None:
    assert SECRET not in repr(WebhookEndpoint(URL, SECRET))


def test__webhook_publisher__timeout_not_positive__raises() -> None:
    with pytest.raises(ValueError, match="timeout"):
        WebhookEventPublisher(httpx.AsyncClient(), AsyncMock(), RawEventConverter(), timeout=0)
