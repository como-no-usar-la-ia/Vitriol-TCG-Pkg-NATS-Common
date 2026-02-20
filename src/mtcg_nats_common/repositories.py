"""Common repository classes for outbox and processed_event patterns."""

import json
import logging
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from mtcg_events.envelope import EventEnvelope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

# Default max retry count for outbox events before moving to poison table
DEFAULT_MAX_RETRY_COUNT = 5


@dataclass
class OutboxEventRow:
    """Model for outbox_event_unified row (generic).

    Services can extend this or use it directly.
    """

    id: uuid.UUID
    service_name: str
    topic: str
    partition_key: str | None
    event_id: str
    event_type: str
    schema_version: int
    occurred_at: datetime
    producer: str
    tenant_id: str | None
    user_id: str | None
    correlation_id: str | None
    idempotency_key: str | None
    payload: dict
    published: bool
    published_at: datetime | None
    retry_count: int
    last_error: str | None
    created_at: datetime


class BaseOutboxRepository(ABC):
    """Base repository for outbox_event_unified table.

    Services should extend this and provide SERVICE_NAME.
    """

    def __init__(self, session: AsyncSession) -> None:
        """Initialize repository.

        Args:
            session: SQLAlchemy async session
        """
        self._session = session

    @property
    @abstractmethod
    def service_name(self) -> str:
        """Get service name for filtering.

        Returns:
            Service name (e.g., 'catalog', 'library')
        """
        ...

    async def insert(self, event: EventEnvelope) -> None:
        """Insert event into outbox.

        Args:
            event: Event envelope to insert
        """
        outbox_id = uuid.uuid4()

        await self._session.execute(
            text("""
                INSERT INTO outbox_event_unified (
                    id, service_name, event_id, event_type, schema_version,
                    occurred_at, producer, topic, partition_key,
                    tenant_id, user_id, correlation_id, idempotency_key,
                    payload, published, retry_count
                ) VALUES (
                    :id, :service_name, :event_id, :event_type, :schema_version,
                    :occurred_at, :producer, :topic, :partition_key,
                    :tenant_id, :user_id, :correlation_id, :idempotency_key,
                    :payload, :published, :retry_count
                )
            """),
            {
                "id": str(outbox_id),
                "service_name": self.service_name,
                "event_id": str(event.event_id),
                "event_type": event.event_type,
                "schema_version": event.schema_version,
                "occurred_at": event.occurred_at,
                "producer": event.producer,
                "topic": event.event_type,
                "partition_key": f"{event.tenant_id}:{event.user_id}",
                "tenant_id": event.tenant_id,
                "user_id": event.user_id,
                "correlation_id": event.correlation_id,
                "idempotency_key": event.idempotency_key,
                "payload": event.model_dump_json(),
                "published": False,
                "retry_count": 0,
            },
        )
        logger.debug(
            f"[{self.service_name}] Inserted outbox event "
            f"{event.event_id} ({event.event_type})"
        )

    async def get_unpublished(self, limit: int = 100, max_retry_count: int | None = None) -> list[OutboxEventRow]:
        """Get unpublished events.

        Args:
            limit: Maximum events to return
            max_retry_count: Maximum retry count (defaults to DEFAULT_MAX_RETRY_COUNT=5)

        Returns:
            List of unpublished events
        """
        if max_retry_count is None:
            max_retry_count = DEFAULT_MAX_RETRY_COUNT

        result = await self._session.execute(
            text("""
                SELECT id, service_name, event_id, event_type, schema_version,
                       occurred_at, producer, topic, partition_key,
                       tenant_id, user_id, correlation_id, idempotency_key,
                       payload, published, published_at, retry_count, last_error,
                       created_at
                FROM outbox_event_unified
                WHERE service_name = :service_name
                  AND published = FALSE
                  AND retry_count < :max_retry_count
                ORDER BY occurred_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            """),
            {"service_name": self.service_name, "limit": limit, "max_retry_count": max_retry_count},
        )

        events: list[OutboxEventRow] = []
        for row in result:
            payload = json.loads(row[13]) if isinstance(row[13], str) else row[13]
            # Convert asyncpg UUID to string first, then to UUID
            id_value = str(row[0]) if not isinstance(row[0], str) else row[0]
            events.append(
                OutboxEventRow(
                    id=uuid.UUID(id_value),
                    service_name=row[1],
                    topic=row[7],
                    partition_key=row[8],
                    event_id=row[2],
                    event_type=row[3],
                    schema_version=row[4],
                    occurred_at=row[5],
                    producer=row[6],
                    tenant_id=row[9],
                    user_id=row[10],
                    correlation_id=row[11] if len(row) > 11 else None,
                    idempotency_key=row[12] if len(row) > 12 else None,
                    payload=payload,
                    published=row[14],
                    published_at=row[15],
                    retry_count=row[16],
                    last_error=row[17] if len(row) > 17 else None,
                    created_at=row[18],
                )
            )
        return events

    async def mark_published(self, outbox_id: uuid.UUID) -> None:
        """Mark event as published.

        Args:
            outbox_id: Outbox event UUID
        """
        await self._session.execute(
            text("""
                UPDATE outbox_event_unified
                SET published = TRUE,
                    published_at = NOW()
                WHERE id = :id
            """),
            {"id": str(outbox_id)},
        )
        logger.debug(f"[{self.service_name}] Marked outbox event {outbox_id} as published")

    async def increment_retry(self, outbox_id: uuid.UUID, error: str) -> None:
        """Increment retry counter for failed event.

        Args:
            outbox_id: Outbox event UUID
            error: Error message
        """
        await self._session.execute(
            text("""
                UPDATE outbox_event_unified
                SET retry_count = retry_count + 1,
                    last_error = :error,
                    last_attempt_at = NOW()
                WHERE id = :id
            """),
            {"id": str(outbox_id), "error": error},
        )
        logger.warning(
            f"[{self.service_name}] Incremented retry for outbox event "
            f"{outbox_id}: {error}"
        )

    async def move_to_poison(self, limit: int = 100, max_retry_count: int | None = None) -> int:
        """Move events with retry_count >= max_retry_count to poison table.

        Args:
            limit: Maximum events to move
            max_retry_count: Minimum retry count to consider as poison (defaults to DEFAULT_MAX_RETRY_COUNT=5)

        Returns:
            Number of events moved
        """
        if max_retry_count is None:
            max_retry_count = DEFAULT_MAX_RETRY_COUNT

        result = await self._session.execute(
            text("""
                WITH moved AS (
                    DELETE FROM outbox_event_unified
                    WHERE id IN (
                        SELECT id FROM outbox_event_unified
                        WHERE service_name = :service_name
                          AND published = FALSE
                          AND retry_count >= :max_retry_count
                        ORDER BY created_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING id, service_name, event_id, event_type, schema_version,
                              occurred_at, producer, topic, partition_key, tenant_id,
                              user_id, correlation_id, idempotency_key, payload,
                              retry_count, last_error, last_attempt_at
                )
                INSERT INTO outbox_poison_unified (
                    service_name, original_id, event_id, event_type, schema_version,
                    occurred_at, producer, topic, partition_key, tenant_id,
                    user_id, correlation_id, idempotency_key, payload,
                    retry_count, last_error, last_attempt_at
                )
                SELECT
                    service_name,
                    id as original_id,
                    event_id,
                    event_type,
                    schema_version,
                    occurred_at,
                    producer,
                    topic,
                    partition_key,
                    tenant_id,
                    user_id,
                    correlation_id,
                    idempotency_key,
                    payload,
                    retry_count,
                    last_error,
                    last_attempt_at
                FROM moved
                RETURNING original_id
            """),
            {"service_name": self.service_name, "limit": limit, "max_retry_count": max_retry_count},
        )
        moved_ids = [row[0] for row in result]
        count = len(moved_ids)
        if count > 0:
            logger.warning(
                f"[{self.service_name}] Moved {count} events to outbox_poison_unified table"
            )
        return count


class ProcessedEventRepository:
    """Repository for processed_event_unified table (idempotence)."""

    def __init__(self, session: AsyncSession, service_name: str) -> None:
        """Initialize repository.

        Args:
            session: SQLAlchemy async session
            service_name: Service name for filtering
        """
        self._session = session
        self._service_name = service_name

    async def is_processed(self, event_id: uuid.UUID, consumer_name: str) -> bool:
        """Check if event was already processed.

        Args:
            event_id: Event UUID
            consumer_name: Consumer name

        Returns:
            True if already processed
        """
        result = await self._session.execute(
            text("""
                SELECT 1 FROM processed_event_unified
                WHERE service_name = :service_name
                  AND event_id = :event_id
                  AND consumer_name = :consumer_name
            """),
            {
                "service_name": self._service_name,
                "event_id": str(event_id),
                "consumer_name": consumer_name,
            },
        )
        row = result.first()
        return row is not None

    async def mark_processed(self, event_id: uuid.UUID, consumer_name: str) -> None:
        """Mark event as processed.

        Args:
            event_id: Event UUID
            consumer_name: Consumer name
        """
        await self._session.execute(
            text("""
                INSERT INTO processed_event_unified (service_name, event_id, consumer_name)
                VALUES (:service_name, :event_id, :consumer_name)
                ON CONFLICT (service_name, event_id, consumer_name) DO NOTHING
            """),
            {
                "service_name": self._service_name,
                "event_id": str(event_id),
                "consumer_name": consumer_name,
            },
        )
        logger.debug(
            f"[{self._service_name}] Marked event {event_id} as processed by {consumer_name}"
        )
