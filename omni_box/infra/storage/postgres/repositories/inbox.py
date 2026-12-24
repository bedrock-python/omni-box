"""PostgreSQL inbox event repository implementation."""

from __future__ import annotations

from operator import attrgetter
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import structlog
from sqlalchemy import String, bindparam, select, text, tuple_
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from omni_box.core.exceptions import EventConcurrentUpdateError, StorageError, StorageIntegrityError
from omni_box.core.models.entities import InboxEvent
from omni_box.core.models.enums import EventStatus
from omni_box.core.protocols import InboxEventRepository

from ..orm import InboxEventDBBase, InboxEventPartitionedDBBase
from .base import PostgresEventRepository

if TYPE_CHECKING:
    from collections.abc import Sequence

_InboxDBType = InboxEventDBBase | InboxEventPartitionedDBBase

logger = structlog.get_logger(__name__)


class PostgresInboxRepository(
    PostgresEventRepository[InboxEvent, InboxEventDBBase | InboxEventPartitionedDBBase],
    InboxEventRepository,
):
    """PostgreSQL implementation of InboxEventRepository."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        model_class: type[InboxEventDBBase] | type[InboxEventPartitionedDBBase],
        **kwargs: Any,
    ) -> None:
        super().__init__(session, model_class=model_class, **kwargs)

    def _inbox_dedup_column_tuple(self) -> tuple[str, ...]:
        return tuple(getattr(self._model_class, "__inbox_dedup_index_columns__", ("message_id", "consumer_group")))

    async def _acquire_inbox_business_key_lock(self, message_id: str, consumer_group: str) -> None:
        await self._session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(CAST(:msg AS text)), hashtext(CAST(:cg AS text)))"),
            {"msg": message_id, "cg": consumer_group},
        )

    async def create(self, event: InboxEvent) -> InboxEvent:
        if "created_at" not in self._inbox_dedup_column_tuple():
            return await super().create(event)
        try:
            await self._acquire_inbox_business_key_lock(event.message_id, event.consumer_group)
            stmt = (
                select(self._model_class)
                .where(
                    self._model_class.message_id == event.message_id,
                    self._model_class.consumer_group == event.consumer_group,
                )
                .order_by(self._model_class.created_at.asc())
                .limit(1)
            )
            existing = cast("_InboxDBType | None", (await self._session.execute(stmt)).scalar_one_or_none())
            if existing is not None:
                self._log_event_skipped(existing, event.idempotency_key)
                return self._to_entity(existing)
            db_event = await self._execute_insert(
                self._build_insert_stmt(event, self._prepare_insert_values(event)), event.id
            )
            if db_event is not None:
                self._log_event_created(event)
                return self._to_entity(db_event)
            existing = await self._fetch_existing_event(event)
            if existing:
                self._log_event_skipped(existing, event.idempotency_key)
                return self._to_entity(existing)
            raise EventConcurrentUpdateError(
                expected=1, actual=0, message=f"Failed to create/retrieve {event.id}", missing_ids=[event.id]
            )
        except IntegrityError as e:
            raise StorageIntegrityError(f"Postgres: constraint violation: {e}") from e
        except SQLAlchemyError as e:
            raise StorageError(f"Postgres: database error: {e}") from e

    async def bulk_create(self, events: list[InboxEvent]) -> list[InboxEvent]:
        """Create several events with one statement per batch, deduplicated like :meth:`create`.

        Returns one entity per input event, in input order: the new row, or the
        one that already holds the message for the consumer group.
        """
        # Sorted, so that writers of the same messages take their locks in the same order.
        first_by_key: dict[tuple[str, str], InboxEvent] = {}
        for event in sorted(events, key=attrgetter("message_id", "consumer_group")):
            first_by_key.setdefault((event.message_id, event.consumer_group), event)
        rows: dict[tuple[str, str], _InboxDBType] = {}
        keys = list(first_by_key)
        try:
            for i in range(0, len(keys), self._batch_size):
                batch = keys[i : i + self._batch_size]
                if "created_at" in self._inbox_dedup_column_tuple():
                    await self._acquire_inbox_business_key_locks(batch)
                    rows.update(await self._find_by_business_keys(batch))

                if to_insert := [first_by_key[key] for key in batch if key not in rows]:
                    rows.update(await self._insert_new(to_insert))

                # The unique index turned these down: another writer has them.
                if missing := [key for key in batch if key not in rows]:
                    rows.update(await self._find_by_business_keys(missing))
        except IntegrityError as e:
            raise StorageIntegrityError(f"Postgres: bulk creation constraint violation: {e}") from e
        except SQLAlchemyError as e:
            raise StorageError(f"Postgres: bulk creation database error: {e}") from e

        if lost := [event.id for key, event in first_by_key.items() if key not in rows]:
            raise EventConcurrentUpdateError(
                expected=len(first_by_key),
                actual=len(rows),
                message="Failed to create or retrieve some inbox events",
                missing_ids=lost,
            )
        return [self._to_entity(rows[event.message_id, event.consumer_group]) for event in events]

    async def _acquire_inbox_business_key_locks(self, keys: list[tuple[str, str]]) -> None:
        """Take the lock of :meth:`create` for every key, in the order given."""
        stmt = text(
            "SELECT pg_advisory_xact_lock(hashtext(msg), hashtext(cg)) "
            "FROM unnest(CAST(:msgs AS text[]), CAST(:cgs AS text[])) AS key(msg, cg)"
        ).bindparams(bindparam("msgs", type_=ARRAY(String())), bindparam("cgs", type_=ARRAY(String())))
        await self._session.execute(stmt, {"msgs": [msg for msg, _ in keys], "cgs": [cg for _, cg in keys]})

    async def _find_by_business_keys(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], _InboxDBType]:
        """The earliest row of every key that has one."""
        model = self._model_class
        stmt = select(model).where(tuple_(model.message_id, model.consumer_group).in_(keys)).order_by(model.created_at)
        found: dict[tuple[str, str], _InboxDBType] = {}
        for row in cast("Sequence[_InboxDBType]", (await self._session.execute(stmt)).scalars().all()):
            if (key := (row.message_id, row.consumer_group)) not in found:
                self._log_event_skipped(row, row.idempotency_key)
                found[key] = row
        return found

    async def _insert_new(self, events: list[InboxEvent]) -> dict[tuple[str, str], _InboxDBType]:
        """Insert ``events`` and return the rows the unique index let in."""
        stmt = (
            insert(self._model_class)
            .values([self._prepare_insert_values(event) for event in events])
            .on_conflict_do_nothing(index_elements=list(self._inbox_dedup_column_tuple()))
            .returning(self._model_class)
        )
        created = cast("Sequence[_InboxDBType]", (await self._session.execute(stmt)).scalars().all())
        return {(row.message_id, row.consumer_group): row for row in created}

    async def _fetch_existing_event(self, event: InboxEvent) -> _InboxDBType | None:
        dedup_cols = list(self._inbox_dedup_column_tuple())
        stmt = select(self._model_class).where(
            self._model_class.message_id == event.message_id, self._model_class.consumer_group == event.consumer_group
        )
        if "created_at" in dedup_cols:
            stmt = stmt.where(self._model_class.created_at == event.created_at)
        result = await self._session.execute(stmt)
        return cast("_InboxDBType | None", result.scalar_one_or_none())

    async def get_by_message_id(self, message_id: str, consumer_group: str) -> InboxEvent | None:
        try:
            stmt = (
                select(self._model_class)
                .where(self._model_class.message_id == message_id, self._model_class.consumer_group == consumer_group)
                .order_by(self._model_class.created_at.desc())
                .limit(1)
            )
            result = await self._session.execute(stmt)
            db_event = cast("_InboxDBType | None", result.scalar_one_or_none())
            return self._to_entity(db_event) if db_event else None
        except SQLAlchemyError as e:
            raise StorageError(f"Postgres: error fetching inbox event {message_id}: {e}") from e

    async def exists(self, message_id: str, consumer_group: str) -> bool:
        try:
            stmt = (
                select(self._model_class.id)
                .where(self._model_class.message_id == message_id, self._model_class.consumer_group == consumer_group)
                .limit(1)
            )
            return (await self._session.execute(stmt)).scalar() is not None
        except SQLAlchemyError as e:
            raise StorageError(f"Postgres: error checking inbox event {message_id}: {e}") from e

    async def has_completed_sibling_for_inbox_key(
        self, message_id: str, consumer_group: str, exclude_event_id: UUID
    ) -> bool:
        if "created_at" not in self._inbox_dedup_column_tuple():
            return False
        try:
            stmt = (
                select(self._model_class.id)
                .where(
                    self._model_class.message_id == message_id,
                    self._model_class.consumer_group == consumer_group,
                    self._model_class.status == EventStatus.COMPLETED,
                    self._model_class.id != exclude_event_id,
                )
                .limit(1)
            )
            return (await self._session.execute(stmt)).scalar() is not None
        except SQLAlchemyError as e:
            raise StorageError(f"Postgres: error checking sibling for inbox {message_id}: {e}") from e

    def _prepare_insert_values(self, event: InboxEvent) -> dict[str, Any]:
        vals = super()._prepare_insert_values(event)
        vals.update({"message_id": event.message_id, "consumer_group": event.consumer_group, "source": event.source})
        return vals

    def _build_insert_stmt(self, event: InboxEvent, values: dict[str, Any]) -> Any:
        return (
            insert(self._model_class)
            .values(**values)
            .on_conflict_do_nothing(index_elements=list(self._inbox_dedup_column_tuple()))
            .returning(self._model_class)
        )

    def _to_entity(self, db_event: InboxEventDBBase | InboxEventPartitionedDBBase) -> InboxEvent:
        data = self._base_to_entity_dict(db_event)
        data.update(
            {"message_id": db_event.message_id, "consumer_group": db_event.consumer_group, "source": db_event.source}
        )
        return InboxEvent.model_validate(data, context=self._stored_event_context)
