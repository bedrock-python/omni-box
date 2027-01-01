"""Event publisher that POSTs each event to an HTTP endpoint, signed as Standard Webhooks."""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import hmac
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import httpx
import meteorjson as orjson

from ....core.converters.event import EventConverter
from ....core.exceptions import OmniBoxError
from ....core.models.entities import OutboxEvent
from ....core.protocols import EventPublisher
from ....utils import utc_now

if TYPE_CHECKING:
    from ....core.protocols import EventRepository

DEFAULT_WEBHOOK_TIMEOUT_SECONDS = 10.0

_SECRET_PREFIX = "whsec_"


class WebhookDeliveryError(OmniBoxError):
    """The endpoint did not accept the event: no answer in time, no connection, or a status outside 2xx."""


@dataclass(frozen=True, slots=True)
class WebhookEndpoint:
    """Where an event goes, and the secret its signature is made with.

    Attributes:
        url: The address the event is POSTed to.
        secret: ``whsec_`` followed by base64, as Standard Webhooks writes it; the prefix is optional.
    """

    url: str
    secret: str = field(repr=False)


class WebhookEventPublisher(EventPublisher):
    """Publisher that delivers an event with one signed HTTP POST.

    The headers are those of Standard Webhooks (``webhook-id``, ``webhook-timestamp``,
    ``webhook-signature``), so a receiver can verify with any of its libraries. ``webhook-id`` is the
    event's id and stays the same on every retry: delivery is at least once, and that is what the
    receiver deduplicates on. ``event.headers`` are not sent, they are the application's own.

    Every failure is raised as ``WebhookDeliveryError`` and spends one of the row's attempts, a
    timeout and a refused connection included. With a broker those mean that nothing can be
    published, and the pipeline defers the batch; here they are about one receiver of many.

    Args:
        client: The client to send with. The caller owns its lifecycle.
        endpoint_for: Returns the endpoint of an event, from a database for instance.
        converter: Builds the body.
        timeout: Seconds one delivery may take in total. Keep it below the outbox's
            ``publish_timeout``, which defers the rest of the batch when it is the one to fire.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        endpoint_for: Callable[[OutboxEvent], Awaitable[WebhookEndpoint]],
        converter: EventConverter,
        *,
        timeout: float = DEFAULT_WEBHOOK_TIMEOUT_SECONDS,
    ) -> None:
        if timeout <= 0:
            raise ValueError(f"timeout must be > 0, got {timeout}")
        self._client = client
        self._endpoint_for = endpoint_for
        self._converter = converter
        self._timeout = timeout

    async def publish(self, event: OutboxEvent, repo: EventRepository[OutboxEvent]) -> None:
        endpoint = await self._endpoint_for(event)
        body = orjson.dumps(self._converter.convert(event))
        headers = {"content-type": "application/json", **_signed_headers(str(event.id), body, endpoint.secret)}
        try:
            # httpx's own timeout is per read, so an endpoint that answers a byte at a time would outlast it.
            async with asyncio.timeout(self._timeout):
                status = await self._post(endpoint.url, body, headers)
        except TimeoutError as e:
            raise WebhookDeliveryError(f"No answer within {self._timeout}s") from e
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise WebhookDeliveryError(f"{type(e).__name__}: {e}") from e
        if not httpx.codes.is_success(status):
            raise WebhookDeliveryError(f"The endpoint answered {status}")

    async def _post(self, url: str, body: bytes, headers: dict[str, str]) -> int:
        # Streamed, and the body left unread: the status is all that matters, and its size is up to the receiver.
        # A redirect is not followed, because its target is not the address that was configured.
        async with self._client.stream(
            "POST", url, content=body, headers=headers, timeout=self._timeout, follow_redirects=False
        ) as response:
            return response.status_code


def _signed_headers(message_id: str, body: bytes, secret: str) -> dict[str, str]:
    """Headers of the Standard Webhooks specification, with an HMAC-SHA256 (``v1``) signature."""
    try:
        key = base64.b64decode(secret.removeprefix(_SECRET_PREFIX), validate=True)
    except binascii.Error as e:
        raise ValueError("The webhook secret is not base64") from e
    if not key:
        raise ValueError("The webhook secret is empty")
    timestamp = str(int(utc_now().timestamp()))
    signed = f"{message_id}.{timestamp}.".encode() + body
    signature = base64.b64encode(hmac.digest(key, signed, hashlib.sha256)).decode()
    return {"webhook-id": message_id, "webhook-timestamp": timestamp, "webhook-signature": f"v1,{signature}"}


__all__ = ["WebhookDeliveryError", "WebhookEndpoint", "WebhookEventPublisher"]
