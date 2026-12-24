"""Unit tests for ``omni_box.core.services.processor``."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest

from omni_box.core.exceptions import EventConcurrentUpdateError, StorageError
from omni_box.core.models.entities import OutboxEvent
from omni_box.core.pipeline.context import ProcessingContext
from omni_box.core.pipeline.pipeline import ProcessingPipeline
from omni_box.core.pipeline.step import BaseProcessingStep, StepResult
from omni_box.core.services.processor import EventBatchProcessor
from omni_box.core.services.results import BatchProcessingResult
from tests.helpers import create_fake_event

pytestmark = pytest.mark.unit


class _Repo:
    pass


class _FetchFake:
    def __init__(self, events: list[OutboxEvent] | BaseException | None = None) -> None:
        self._events = events
        self.calls: list[tuple[int, str, dict[str, Any]]] = []

    async def fetch(
        self,
        repo: Any,
        batch_size: int,
        worker_id: str,
        **filters: Any,
    ) -> list[OutboxEvent]:
        self.calls.append((batch_size, worker_id, filters))
        if isinstance(self._events, BaseException):
            raise self._events
        return list(self._events or [])


class _CommitFake:
    def __init__(self, *, ok: bool = True) -> None:
        self.ok = ok
        self.contexts: list[ProcessingContext[OutboxEvent]] = []

    async def commit(self, context: ProcessingContext[OutboxEvent]) -> bool:
        self.contexts.append(context)
        return self.ok


class _PipelineSpy(ProcessingPipeline[OutboxEvent]):
    def __init__(self) -> None:
        super().__init__([])
        self.batches: list[list[OutboxEvent]] = []

    async def process_batch(
        self,
        events: list[OutboxEvent],
        context: ProcessingContext[OutboxEvent],
    ) -> None:
        self.batches.append(events)
        # simulate a successful completion of the first event
        if events:
            context.mark_completed(events[0].id, status="completed")


async def test__processor__no_events__returns_empty_result_and_skips_pipeline() -> None:
    # Arrange
    repo = _Repo()
    fetch = _FetchFake(events=[])
    commit = _CommitFake()
    pipeline = _PipelineSpy()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        pipeline,
        fetch,
        commit,  # type: ignore[arg-type]
    )

    # Act
    result = await processor.process_batch(worker_id="w-1", batch_size=10)

    # Assert
    assert isinstance(result, BatchProcessingResult)
    assert result.processed_event_ids == []
    assert pipeline.batches == []
    assert commit.contexts == []


async def test__processor__events_committed_successfully__returns_populated_result() -> None:
    # Arrange
    repo = _Repo()
    events = [create_fake_event()]
    fetch = _FetchFake(events=events)
    commit = _CommitFake(ok=True)
    pipeline = _PipelineSpy()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        pipeline,
        fetch,
        commit,
        job_name="job-x",  # type: ignore[arg-type]
    )

    # Act
    result = await processor.process_batch(worker_id="w-1", batch_size=5, topic="t")

    # Assert
    assert result.processed_event_ids == [events[0].id]
    assert result.commit_failed is False
    assert fetch.calls == [(5, "w-1", {"topic": "t"})]
    assert pipeline.batches == [events]


async def test__processor__commit_returns_false__result_has_commit_failed_true() -> None:
    # Arrange
    repo = _Repo()
    events = [create_fake_event()]
    fetch = _FetchFake(events=events)
    commit = _CommitFake(ok=False)
    pipeline = _PipelineSpy()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        pipeline,
        fetch,
        commit,  # type: ignore[arg-type]
    )

    # Act
    result = await processor.process_batch(worker_id="w-1", batch_size=5)

    # Assert
    assert result.commit_failed is True


async def test__processor__fetch_raises__propagates_exception() -> None:
    # Arrange
    repo = _Repo()
    fetch = _FetchFake(events=RuntimeError("db down"))
    commit = _CommitFake()
    pipeline = _PipelineSpy()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        pipeline,
        fetch,
        commit,  # type: ignore[arg-type]
    )

    # Act / Assert
    with pytest.raises(RuntimeError, match="db down"):
        await processor.process_batch(worker_id="w-1", batch_size=5)


async def test__processor__fetch_cancelled__propagates_without_logging() -> None:
    # Arrange
    repo = _Repo()
    fetch = _FetchFake(events=asyncio.CancelledError())
    commit = _CommitFake()
    pipeline = _PipelineSpy()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        pipeline,
        fetch,
        commit,  # type: ignore[arg-type]
    )

    # Act / Assert
    with pytest.raises(asyncio.CancelledError):
        await processor.process_batch(worker_id="w-1", batch_size=5)


class _CompletingStep(BaseProcessingStep[OutboxEvent]):
    def __init__(self, on_event: Callable[[], None] | None = None) -> None:
        self.seen: list[OutboxEvent] = []
        self._on_event = on_event

    async def execute(
        self,
        event: OutboxEvent,
        context: ProcessingContext[OutboxEvent],
    ) -> StepResult:
        self.seen.append(event)
        context.mark_completed(event.id, status="completed")
        if self._on_event is not None:
            self._on_event()
        return StepResult.next()


async def test__processor__shutdown_requested_mid_batch__stops_and_reports_remaining() -> None:
    # Arrange
    stopping = {"now": False}

    def request_shutdown() -> None:
        stopping["now"] = True

    events = [create_fake_event() for _ in range(3)]
    step = _CompletingStep(on_event=request_shutdown)
    pipeline = ProcessingPipeline[OutboxEvent]([step])
    commit = _CommitFake()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        _Repo(),
        pipeline,
        _FetchFake(events=events),
        commit,  # type: ignore[arg-type]
    )

    def shutdown_requested() -> bool:
        return stopping["now"]

    # Act
    result = await processor.process_batch(
        worker_id="w-1",
        batch_size=10,
        shutdown_requested_func=shutdown_requested,
    )

    # Assert
    assert [e.id for e in step.seen] == [events[0].id]
    assert result.processed_event_ids == [events[0].id]
    assert result.remaining_event_ids == {events[1].id, events[2].id}
    assert commit.contexts


async def test__processor__shutdown_requested_before_fetch__returns_empty_without_fetching() -> None:
    # Arrange
    fetch = _FetchFake(events=[create_fake_event()])
    commit = _CommitFake()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        _Repo(),
        _PipelineSpy(),
        fetch,
        commit,  # type: ignore[arg-type]
    )

    # Act
    result = await processor.process_batch(
        worker_id="w-1",
        batch_size=10,
        shutdown_requested_func=lambda: True,
    )

    # Assert
    assert result.processed_event_ids == []
    assert fetch.calls == []
    assert commit.contexts == []


async def test__processor__shutdown_never_requested__processes_whole_batch() -> None:
    # Arrange
    events = [create_fake_event() for _ in range(3)]
    step = _CompletingStep()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        _Repo(),
        ProcessingPipeline[OutboxEvent]([step]),
        _FetchFake(events=events),
        _CommitFake(),  # type: ignore[arg-type]
    )

    # Act
    result = await processor.process_batch(
        worker_id="w-1",
        batch_size=10,
        shutdown_requested_func=lambda: False,
    )

    # Assert
    assert [e.id for e in step.seen] == [e.id for e in events]
    assert result.remaining_event_ids == set()


class _StopAfterFirstStep(BaseProcessingStep[OutboxEvent]):
    """Completes the first event and stops the batch on the second."""

    def __init__(self) -> None:
        self._seen = 0

    async def execute(self, event: OutboxEvent, context: ProcessingContext[OutboxEvent]) -> StepResult:
        self._seen += 1
        if self._seen > 1:
            return StepResult.stop()
        context.mark_completed(event.id)
        return StepResult.next()


class _BulkRepo:
    def __init__(self, error: Exception | None = None) -> None:
        self.released: list[tuple[set[UUID], str]] = []
        self._error = error

    async def bulk_mark_completed(self, event_ids: list[UUID], worker_id: str) -> int:
        return len(event_ids)

    async def bulk_create(self, events: list[OutboxEvent]) -> list[OutboxEvent]:
        return events

    async def bulk_mark_failed(self, failures: list[Any], worker_id: str, count_as_attempt: bool = True) -> int:
        return len(failures)

    async def bulk_release_locks(self, event_ids: list[UUID], worker_id: str) -> int:
        self.released.append((set(event_ids), worker_id))
        if self._error is not None:
            raise self._error
        return len(event_ids)


class _LockingRepo:
    def __init__(self) -> None:
        self.released: list[tuple[UUID, str]] = []

    async def fetch_and_lock_pending(
        self, limit: int, worker_id: str, ttl: int | None = None, **filters: Any
    ) -> list[OutboxEvent]:
        return []

    async def refresh_lock(self, event_id: UUID, worker_id: str) -> bool:
        return True

    async def release_lock(self, event_id: UUID, worker_id: str) -> bool:
        self.released.append((event_id, worker_id))
        return True

    async def force_unlock(self, event_id: UUID, reason: str) -> bool:
        return True


async def _run_stopped_batch(
    repo: Any, events: list[OutboxEvent], *, commit_succeeds: bool = True
) -> BatchProcessingResult[OutboxEvent]:
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        repo,
        ProcessingPipeline[OutboxEvent]([_StopAfterFirstStep()]),
        _FetchFake(events=events),
        _CommitFake(ok=commit_succeeds),  # type: ignore[arg-type]
    )
    return await processor.process_batch(worker_id="w-1", batch_size=10)


@pytest.mark.parametrize(
    "error", [None, EventConcurrentUpdateError(expected=2, actual=1)], ids=["all-held", "one-taken-over"]
)
async def test__processor__step_stops_batch__reports_untouched_and_releases_their_locks(
    error: Exception | None,
) -> None:
    # Arrange
    repo = _BulkRepo(error)
    events = [create_fake_event(id=uuid4()) for _ in range(3)]

    # Act
    result = await _run_stopped_batch(repo, events)

    # Assert
    assert result.processed_event_ids == [events[0].id]
    assert result.remaining_event_ids == {events[1].id, events[2].id}
    assert repo.released == [({events[1].id, events[2].id}, "w-1")]


async def test__processor__step_stops_batch_without_bulk_support__releases_locks_one_by_one() -> None:
    # Arrange
    repo = _LockingRepo()
    events = [create_fake_event(id=uuid4()) for _ in range(3)]

    # Act
    await _run_stopped_batch(repo, events)

    # Assert
    assert sorted(repo.released) == sorted([(events[1].id, "w-1"), (events[2].id, "w-1")])


async def test__processor__step_stops_batch_and_commit_fails__reports_it_and_sends_no_more_statements() -> None:
    # Arrange: what PostgreSQL answers in a transaction that a failed commit has aborted
    repo = _BulkRepo(StorageError("current transaction is aborted"))
    events = [create_fake_event(id=uuid4()) for _ in range(3)]

    # Act
    result = await _run_stopped_batch(repo, events, commit_succeeds=False)

    # Assert
    assert result.commit_failed is True
    assert result.remaining_event_ids == {events[1].id, events[2].id}
    assert repo.released == []


class _OutboxMetricsFake:
    def __init__(self) -> None:
        self.locked_batch_sizes: list[int] = []

    def set_locked_batch_size(self, value: int) -> None:
        self.locked_batch_sizes.append(value)

    def inc_published(self, count: int = 1, event_type: str | None = None, status: str | None = None) -> None:
        pass

    def inc_processed(self, count: int = 1, event_type: str | None = None, status: str | None = None) -> None:
        pass

    def inc_failed(self, count: int = 1, event_type: str | None = None, status: str | None = None) -> None:
        pass

    def inc_duplicate(self, count: int = 1, event_type: str | None = None, status: str | None = None) -> None:
        pass

    def observe_handler_duration(self, seconds: float, event_type: str | None = None) -> None:
        pass


async def test__processor__outbox_metrics__records_locked_batch_size() -> None:
    # Arrange
    events = [create_fake_event() for _ in range(2)]
    metrics = _OutboxMetricsFake()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        _Repo(),
        _PipelineSpy(),
        _FetchFake(events=events),
        _CommitFake(),  # type: ignore[arg-type]
        metrics=metrics,
    )

    # Act
    await processor.process_batch(worker_id="w-1", batch_size=10)

    # Assert
    assert metrics.locked_batch_sizes == [2]


async def test__processor__outbox_metrics_empty_batch__resets_locked_batch_size() -> None:
    # Arrange
    metrics = _OutboxMetricsFake()
    processor: EventBatchProcessor[OutboxEvent] = EventBatchProcessor(
        _Repo(),
        _PipelineSpy(),
        _FetchFake(events=[]),
        _CommitFake(),  # type: ignore[arg-type]
        metrics=metrics,
    )

    # Act
    await processor.process_batch(worker_id="w-1", batch_size=10)

    # Assert
    assert metrics.locked_batch_sizes == [0]
