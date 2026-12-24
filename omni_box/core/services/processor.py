from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING, Unpack

import structlog

from ..exceptions import EventConcurrentUpdateError
from ..pipeline.context import ProcessingContext
from ..protocols.features import SupportsBulkOperations, SupportsDistributedLocking
from ..protocols.metrics import OutboxMetrics
from .results import BatchProcessingResult

if TYPE_CHECKING:
    from uuid import UUID

    from ..models.entities import BaseEvent
    from ..pipeline.pipeline import ProcessingPipeline
    from ..pipeline.strategies.commit import CommitStrategy
    from ..pipeline.strategies.fetch import FetchStrategy
    from ..protocols.metrics import ProcessingMetrics
    from ..protocols.repository import EventRepository, FetchFilters


logger = structlog.get_logger(__name__)


class EventBatchProcessor[T: BaseEvent]:
    """Unified batch processor powered by pipeline architecture."""

    def __init__(
        self,
        repo: EventRepository[T],
        pipeline: ProcessingPipeline[T],
        fetch_strategy: FetchStrategy[T],
        commit_strategy: CommitStrategy[T],
        *,
        job_name: str = "event_processor",
        metrics: ProcessingMetrics | None = None,
    ) -> None:
        self._repo = repo
        self._pipeline = pipeline
        self._fetch_strategy = fetch_strategy
        self._commit_strategy = commit_strategy
        self._job_name = job_name
        self._metrics = metrics

    async def process_batch(
        self,
        worker_id: str,
        batch_size: int,
        shutdown_requested_func: Callable[[], bool] | None = None,
        **fetch_filters: Unpack[FetchFilters],
    ) -> BatchProcessingResult:
        """Fetch and process a batch of events using the configured pipeline.

        ``shutdown_requested_func`` is consulted before the fetch and again
        before every event: once it returns ``True`` no further event is
        processed, the events already handled are committed, and the untouched
        ones come back in ``BatchProcessingResult.remaining_event_ids``, still
        locked. A step that stops the batch leaves events there as well, but
        their locks are released, so any worker can take them at once.
        """
        try:
            if shutdown_requested_func is not None and shutdown_requested_func():
                return BatchProcessingResult()

            # 1. Fetch
            events = await self._fetch_strategy.fetch(
                self._repo,
                batch_size=batch_size,
                worker_id=worker_id,
                **fetch_filters,
            )

            if isinstance(self._metrics, OutboxMetrics):
                self._metrics.set_locked_batch_size(len(events))

            if not events:
                return BatchProcessingResult()

            # 2. Process
            context = ProcessingContext[T](
                repo=self._repo,
                worker_id=worker_id,
                metrics=self._metrics,
                shutdown_requested=shutdown_requested_func,
            )

            await self._pipeline.process_batch(events, context)

            # 3. Commit
            success = await self._commit_strategy.commit(context)
            if not success:
                logger.error(
                    "Failed to commit batch processing results",
                    worker_id=worker_id,
                    job_name=self._job_name,
                )

            # 4. Hand back what a stopped pipeline never got to. After a failed commit the
            # transaction may accept no more statements, and the caller has to roll it back.
            if success and context.untouched_ids:
                await self._release_locks(list(context.untouched_ids), worker_id)

            # 5. Result
            return BatchProcessingResult(
                processed_event_ids=context.ids_to_complete,
                failed_counted=context.failed_counted,
                failed_noncounted=context.failed_noncounted,
                remaining_event_ids=(context.skipped_ids - context.completed_skips) | context.untouched_ids,
                commit_failed=not success,
            )
        except (Exception, asyncio.CancelledError) as e:
            if not isinstance(e, asyncio.CancelledError):
                logger.exception(
                    f"{self._job_name} batch failed due to unexpected error",
                    error=str(e),
                    worker_id=worker_id,
                    error_type=type(e).__name__,
                )
            raise

    async def _release_locks(self, event_ids: list[UUID], worker_id: str) -> None:
        """Release the locks this worker still holds; a row another worker took over is left alone."""
        if isinstance(self._repo, SupportsBulkOperations):
            try:
                await self._repo.bulk_release_locks(event_ids, worker_id)
            except EventConcurrentUpdateError as e:
                logger.warning("Some locks were already gone", worker_id=worker_id, error=str(e))
        elif isinstance(self._repo, SupportsDistributedLocking):
            for event_id in event_ids:
                await self._repo.release_lock(event_id, worker_id)
