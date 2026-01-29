"""Base Outbox Relay for reliable event publishing.

This module provides a generic outbox relay implementation that:
1. Polls the outbox table for unpublished events
2. Publishes them to NATS JetStream
3. Marks them as published or increments retry count
4. Moves failed events to poison table
"""

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from typing import Awaitable, Callable

from nats import NATS
from nats.js import JetStreamContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_nats_common.manager import NatsServiceManager
from mtcg_nats_common.repositories import BaseOutboxRepository, OutboxEventRow

logger = logging.getLogger(__name__)


class BaseOutboxRelay(ABC):
    """Base outbox relay for reliable event publishing.

    This class implements the outbox pattern:
    1. Poll database for unpublished events
    2. Publish to NATS JetStream
    3. Mark as published or handle errors

    Services should extend this and implement:
    - service_name: Service name for outbox filtering
    - get_repository(): Factory for outbox repository
    - create_session(): Factory for DB sessions

    Example:
        ```python
        class MyOutboxRelay(BaseOutboxRelay):
            @property
            def service_name(self) -> str:
                return "my-service"

            def get_repository(self, session):
                return MyOutboxRepository(session)

            def create_session(self):
                return async_session_factory()
        ```
    """

    def __init__(
        self,
        js: JetStreamContext | None = None,
        manager: NatsServiceManager | None = None,
        poll_interval: float = 1.0,
    ) -> None:
        """Initialize outbox relay.

        Args:
            js: JetStream context (optional, uses manager if not provided)
            manager: NATS service manager (optional)
            poll_interval: Seconds between polling cycles
        """
        self._js = js
        self._manager = manager
        self._poll_interval = poll_interval
        self._running = False
        self._task: asyncio.Task | None = None

        # Metrics
        self._published_count = 0
        self._failed_count = 0
        self._last_publish_at = None

    @property
    @abstractmethod
    def service_name(self) -> str:
        """Get service name for outbox filtering.

        Returns:
            Service name (e.g., 'catalog', 'library')
        """
        ...

    @abstractmethod
    def create_session(self) -> AsyncSession:
        """Create a new database session.

        Returns:
            SQLAlchemy async session
        """
        ...

    @abstractmethod
    def get_repository(self, session: AsyncSession) -> BaseOutboxRepository:
        """Get outbox repository for session.

        Args:
            session: Database session

        Returns:
            Outbox repository instance
        """
        ...

    async def start(self) -> None:
        """Start the outbox relay.

        Begins polling and publishing in background.
        """
        self._running = True
        self._task = asyncio.create_task(self._run_loop())
        logger.info(f"Outbox relay started for {self.service_name}")

    async def stop(self) -> None:
        """Stop the outbox relay."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info(f"Outbox relay stopped for {self.service_name}")

    async def _run_loop(self) -> None:
        """Main polling loop."""
        while self._running:
            try:
                await self._publish_pending()
                # Move poisoned events periodically
                await self._move_poison()
            except Exception as e:
                logger.exception(f"Error in outbox relay loop: {e}")

            # Wait before next poll (check _running for quick shutdown)
            for _ in range(int(self._poll_interval * 10)):
                if not self._running:
                    break
                await asyncio.sleep(0.1)

    async def _get_js(self) -> JetStreamContext:
        """Get JetStream context.

        Returns:
            JetStream context

        Raises:
            RuntimeError: If neither js nor manager are available
        """
        if self._js is not None:
            return self._js

        if self._manager is not None:
            nc = await self._manager.get_service()
            return nc.jetstream()

        raise RuntimeError(
            "Either js or manager must be provided to BaseOutboxRelay"
        )

    async def _publish_pending(self) -> int:
        """Publish pending events from outbox.

        Returns:
            Number of events published
        """
        async with self.create_session() as session:
            repo = self.get_repository(session)
            events = await repo.get_unpublished(limit=self.batch_size)

            if not events:
                return 0

            js = await self._get_js()
            published = 0

            for event in events:
                try:
                    # Publish to NATS
                    await js.publish(
                        subject=event.topic,
                        payload=json.dumps({
                            "event_id": event.event_id,
                            "event_type": event.event_type,
                            "schema_version": event.schema_version,
                            "occurred_at": event.occurred_at.isoformat(),
                            "producer": event.producer,
                            "tenant_id": event.tenant_id,
                            "user_id": event.user_id,
                            "correlation_id": event.correlation_id,
                            "idempotency_key": event.idempotency_key,
                            "payload": event.payload,
                        }).encode(),
                    )
                    # Mark as published
                    await repo.mark_published(event.id)
                    published += 1
                    self._published_count += 1
                    self._last_publish_at = event.occurred_at
                    logger.debug(
                        f"[{self.service_name}] Published event "
                        f"{event.event_id} ({event.event_type})"
                    )
                except Exception as e:
                    self._failed_count += 1
                    logger.error(
                        f"[{self.service_name}] Failed to publish event "
                        f"{event.event_id}: {e}"
                    )
                    # Increment retry counter
                    await repo.increment_retry(event.id, str(e))

            await session.commit()
            return published

    async def _move_poison(self) -> None:
        """Move failed events to poison table."""
        async with self.create_session() as session:
            repo = self.get_repository(session)
            count = await repo.move_to_poison(limit=self.poison_batch_size)
            if count > 0:
                logger.warning(
                    f"[{self.service_name}] Moved {count} events to poison table"
                )
            await session.commit()

    # Configurable defaults (can be overridden)

    @property
    def batch_size(self) -> int:
        """Number of events to fetch per batch."""
        return 100

    @property
    def poison_batch_size(self) -> int:
        """Number of poisoned events to move per batch."""
        return 100

    def get_metrics(self) -> dict:
        """Get relay metrics.

        Returns:
            Dictionary with metrics
        """
        return {
            "service_name": self.service_name,
            "published_count": self._published_count,
            "failed_count": self._failed_count,
            "is_running": self._running,
            "last_publish_at": self._last_publish_at,
        }


class DLQConsumer:
    """Consumer for Dead Letter Queue monitoring.

    This consumer monitors the DLQ subjects and logs/alerts
    when messages arrive there.
    """

    def __init__(
        self,
        js: JetStreamContext | None = None,
        manager: NatsServiceManager | None = None,
        service_name: str = "dlq-monitor",
    ) -> None:
        """Initialize DLQ consumer.

        Args:
            js: JetStream context (optional)
            manager: NATS service manager (optional)
            service_name: Service name for logging
        """
        self._js = js
        self._manager = manager
        self._service_name = service_name
        self._subscription = None
        self._running = False
        self._task: asyncio.Task | None = None

    async def start(
        self,
        streams: list[str] | None = None,
    ) -> None:
        """Start DLQ monitoring.

        Args:
            streams: List of streams to monitor (defaults to [S_DLQ])
        """
        if streams is None:
            streams = ["S_DLQ"]

        self._running = True
        self._task = asyncio.create_task(self._run_loop(streams))
        logger.info(f"DLQ consumer started for {streams}")

    async def stop(self) -> None:
        """Stop DLQ monitoring."""
        self._running = False
        if self._subscription:
            try:
                await self._subscription.unsubscribe()
            except Exception as e:
                logger.warning(f"Error unsubscribing from DLQ: {e}")
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("DLQ consumer stopped")

    async def _run_loop(self, streams: list[str]) -> None:
        """Main DLQ monitoring loop."""
        js = await self._get_js()

        # Subscribe to all DLQ subjects
        # Note: This is a simplified implementation
        # In production, you might want to subscribe to specific patterns

        while self._running:
            try:
                # Check for messages in DLQ streams
                for stream in streams:
                    try:
                        # Get stream info
                        stream_info = await js.stream_info(stream)
                        if stream_info.state.messages > 0:
                            logger.warning(
                                f"[{self._service_name}] DLQ stream {stream} "
                                f"has {stream_info.state.messages} messages"
                            )
                    except Exception as e:
                        logger.debug(f"Stream {stream} not found or error: {e}")

                await asyncio.sleep(30)  # Check every 30 seconds
            except Exception as e:
                logger.exception(f"Error in DLQ monitoring loop: {e}")
                await asyncio.sleep(30)

    async def _get_js(self) -> JetStreamContext:
        """Get JetStream context."""
        if self._js is not None:
            return self._js

        if self._manager is not None:
            nc = await self._manager.get_service()
            return nc.jetstream()

        raise RuntimeError(
            "Either js or manager must be provided to DLQConsumer"
        )
