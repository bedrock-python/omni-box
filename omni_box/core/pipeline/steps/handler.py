from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, nullcontext
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from ....utils.backoff import calculate_backoff_with_jitter
from ....utils.datetime import utc_now
from ...constants import (
    DEFAULT_BACKOFF_BASE_SECONDS,
    DEFAULT_BACKOFF_CAP_SECONDS,
    DEFAULT_TRANSIENT_RETRY_DELAY_SECONDS,
)
from ...exceptions import TransientError
from ...protocols.features import SupportsSavepoints
from ...services.results import EventHandlerResult, EventHandlerStatus, coerce_handler_outcome
from ..step import BaseProcessingStep, StepResult

if TYPE_CHECKING:
    from ...models.entities import BaseEvent
    from ...protocols.repository import EventRepository
    from ..context import ProcessingContext


class _FailureReturnedError(Exception):
    """Rolls the event's savepoint back when its handler returns a failure instead of raising one."""

    def __init__(self, outcome: EventHandlerResult) -> None:
        super().__init__(outcome.error_message)
        self.outcome = outcome


class HandlerExecutionStep[T: BaseEvent](BaseProcessingStep[T]):
    """Step that executes a handler for each event.

    A ``TransientError`` out of the handler says the failure belongs to a
    downstream and not to the event: it is recorded without spending an
    attempt and rescheduled a moment ahead. Every other exception, the
    timeout included, counts.

    A counted failure that does not say when to retry (an exception, a
    timeout, a ``handler_retry()`` without ``next_retry_at``) is retried after
    an exponential backoff: ``retry_backoff_base_seconds * 2 ** attempts_made``,
    capped at ``retry_backoff_cap_seconds``, with equal jitter (a random delay
    between half of that and all of it). ``retry_backoff_base_seconds=0``
    retries on the next cycle.

    When the repository implements ``SupportsSavepoints`` each handler runs in
    a savepoint of the batch's transaction. A handler that raises, times out or
    returns a failure has its own writes undone, and a database error in it
    fails that event alone instead of aborting the transaction for the batch.
    """

    def __init__(
        self,
        handler: Callable[[T, EventRepository[T]], Awaitable[EventHandlerResult | None]],
        timeout: float = 30.0,
        *,
        retry_backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
        retry_backoff_cap_seconds: float = DEFAULT_BACKOFF_CAP_SECONDS,
    ) -> None:
        if retry_backoff_base_seconds < 0:
            raise ValueError(f"retry_backoff_base_seconds must be >= 0, got {retry_backoff_base_seconds}")
        if retry_backoff_cap_seconds <= 0:
            raise ValueError(f"retry_backoff_cap_seconds must be > 0, got {retry_backoff_cap_seconds}")
        self._handler = handler
        self._timeout = timeout
        self._backoff_base = retry_backoff_base_seconds
        self._backoff_cap = retry_backoff_cap_seconds

    async def execute(
        self,
        event: T,
        context: ProcessingContext[T],
    ) -> StepResult:
        """Process event with handler."""
        try:
            outcome = await self._run_handler(event, context)

            if not outcome.processed:
                context.mark_skipped(
                    event.id,
                    reason=outcome.error_message or "Explicitly skipped",
                    status=outcome.status,
                    complete_row=True,
                )
            elif outcome.success:
                context.mark_completed(event.id, status=outcome.status)
            else:
                next_retry_at = outcome.next_retry_at
                if next_retry_at is None and outcome.count_as_attempt:
                    next_retry_at = self._backoff(event)
                context.mark_failed(
                    event.id,
                    outcome.error_message or "Unknown error",
                    count_as_attempt=outcome.count_as_attempt,
                    next_retry_at=next_retry_at,
                    status=outcome.status,
                )
        except TransientError as e:
            self._retry_later(event, context, str(e))
        except TimeoutError:
            self._timed_out(event, context)
        except Exception as e:
            context.mark_failed(
                event.id, f"{type(e).__name__}: {e}", next_retry_at=self._backoff(event), status="failed"
            )

        return StepResult.next()

    async def _run_handler(self, event: T, context: ProcessingContext[T]) -> EventHandlerResult:
        """Await the handler inside the event's savepoint, which a failure of any kind rolls back."""
        try:
            async with self._savepoint(context.repo):
                raw = await asyncio.wait_for(self._handler(event, context.repo), timeout=self._timeout)
                outcome = coerce_handler_outcome(raw)
                if outcome.processed and not outcome.success:
                    raise _FailureReturnedError(outcome)  # noqa: TRY301
        except _FailureReturnedError as failure:
            return failure.outcome
        return outcome

    def _savepoint(self, repo: EventRepository[T]) -> AbstractAsyncContextManager[Any]:
        return repo.savepoint() if isinstance(repo, SupportsSavepoints) else nullcontext()

    def _backoff(self, event: T) -> datetime | None:
        """When a counted failure is retried; ``None`` keeps the row's schedule, so the next cycle."""
        if self._backoff_base == 0:
            return None
        delay = calculate_backoff_with_jitter(
            event.attempts_made, self._backoff_base, self._backoff_cap, jitter_mode="equal"
        )
        return utc_now() + timedelta(seconds=delay)

    def _timed_out(self, event: T, context: ProcessingContext[T]) -> None:
        """Record the handler timeout. Counts as an attempt: the handler is the event's own work."""
        context.mark_failed(
            event.id,
            f"Handler execution timed out after {self._timeout}s",
            count_as_attempt=True,
            next_retry_at=self._backoff(event),
            status="failed",
        )

    def _retry_later(self, event: T, context: ProcessingContext[T], error: str) -> None:
        """Record a failure that is not the event's fault: no attempt spent, retried on the next cycle."""
        context.mark_failed(
            event.id,
            error,
            count_as_attempt=False,
            next_retry_at=utc_now() + timedelta(seconds=DEFAULT_TRANSIENT_RETRY_DELAY_SECONDS),
            status=EventHandlerStatus.RETRY,
        )
