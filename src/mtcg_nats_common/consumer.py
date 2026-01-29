"""Base NATS JetStream consumer for event-driven microservices.

This module provides a generic consumer implementation that can be extended
by specific services for their event processing needs.
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Awaitable, Callable

from nats import NATS
from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig, AckPolicy, DeliverPolicy

from mtcg_nats_common.manager import NatsServiceManager

logger = logging.getLogger(__name__)


class BaseConsumer(ABC):
    """Base JetStream consumer for event processing.

    This class provides the standard consumer lifecycle:
    1. Connect to NATS
    2. Create/subscribe to pull consumer
    3. Fetch and process messages in a loop
    4. Handle graceful shutdown

    Services should extend this and implement:
    - consumer_name: Unique name for durable subscription
    - stream: NATS stream name
    - subject: Subject to consume from
    - process_message(): Handler for each message

    Example:
        ```python
        class MyConsumer(BaseConsumer):
            @property
            def consumer_name(self) -> str:
                return "my-service-consumer"

            @property
            def stream(self) -> str:
                return "S_EVT"

            @property
            def subject(self) -> str:
                return "evt.catalog.resolved.v1"

            async def process_message(self, msg):
                # Handle message
                await msg.ack()
        ```
    """

    def __init__(
        self,
        js: JetStreamContext | None = None,
        manager: NatsServiceManager | None = None,
    ) -> None:
        """Initialize consumer.

        Args:
            js: JetStream context (optional, uses manager if not provided)
            manager: NATS service manager (optional)
        """
        self._js = js
        self._manager = manager
        self._subscription = None
        self._running = False

        # Metrics tracking
        self._messages_processed = 0
        self._messages_failed = 0

    @property
    @abstractmethod
    def consumer_name(self) -> str:
        """Get consumer name for durable subscription.

        Returns:
            Consumer name (e.g., 'catalog-service-consumer')
        """
        ...

    @property
    @abstractmethod
    def stream(self) -> str:
        """Get NATS stream name.

        Returns:
            Stream name (e.g., 'S_EVT', 'S_CMD')
        """
        ...

    @property
    @abstractmethod
    def subject(self) -> str:
        """Get subject to consume from.

        Returns:
            Subject (e.g., 'evt.catalog.resolved.v1')
        """
        ...

    @abstractmethod
    async def process_message(self, msg) -> Awaitable[None]:
        """Process a single message.

        This method should be implemented by subclasses to handle
        the business logic for each message.

        Args:
            msg: NATS message with data, ack, nak methods

        Raises:
            Exception: If message processing fails (will trigger NAK)
        """
        ...

    async def start(self) -> None:
        """Start the consumer.

        Creates/updates durable consumer and begins fetching messages.
        """
        js = await self._get_js()

        # Configure durable consumer
        config = ConsumerConfig(
            durable_name=self.consumer_name,
            filter_subject=self.subject,
            ack_policy=AckPolicy.EXPLICIT,
            max_deliver=self.max_deliveries,
            ack_wait=self.ack_wait_seconds,
            deliver_policy=DeliverPolicy.ALL,
        )

        # Subscribe with pull-based consumer
        self._subscription = await js.pull_subscribe(
            subject=self.subject,
            durable=self.consumer_name,
            stream=self.stream,
            config=config,
        )

        self._running = True
        logger.info(
            f"Consumer started: {self.consumer_name} "
            f"(stream: {self.stream}, subject: {self.subject})"
        )

        # Message processing loop
        while self._running:
            try:
                messages = await self._subscription.fetch(
                    batch=self.batch_size,
                    timeout=self.fetch_timeout_seconds,
                )
                # Check if we should still be running before processing
                if not self._running:
                    break
                # Process messages
                for msg in messages:
                    if not self._running:
                        break
                    await self._process_message_safe(msg)
                # Small pause to prevent tight CPU loop
                if not messages:
                    await asyncio.sleep(0.1)
                else:
                    await asyncio.sleep(0.05)
            except asyncio.TimeoutError:
                # No messages - verify we should still be running
                if not self._running:
                    break
                # Small pause to avoid tight CPU loop when idle
                await asyncio.sleep(0.1)
                continue
            except Exception as e:
                logger.exception(f"Error fetching messages: {e}")
                if not self._running:
                    break
                await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop the consumer."""
        self._running = False
        if self._subscription:
            try:
                await self._subscription.unsubscribe()
            except Exception as e:
                logger.warning(f"Error unsubscribing: {e}")
        logger.info(f"Consumer stopped: {self.consumer_name}")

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
            "Either js or manager must be provided to BaseConsumer"
        )

    async def _process_message_safe(self, msg) -> None:
        """Process message with error handling.

        Args:
            msg: NATS message
        """
        try:
            await self.process_message(msg)
            await msg.ack()
            self._messages_processed += 1
        except Exception as e:
            self._messages_failed += 1
            logger.exception(
                f"Error processing message in {self.consumer_name}: {e}"
            )
            # Negative acknowledgment with delay for retry
            await msg.nak(delay=self.nak_delay_seconds)

    # Configurable defaults (can be overridden)

    @property
    def max_deliveries(self) -> int:
        """Maximum message delivery count before DLQ."""
        return 5

    @property
    def ack_wait_seconds(self) -> int:
        """Time in seconds to wait for ACK."""
        return 30

    @property
    def batch_size(self) -> int:
        """Number of messages to fetch per batch."""
        return 10

    @property
    def fetch_timeout_seconds(self) -> int:
        """Timeout in seconds for fetch operation."""
        return 5

    @property
    def nak_delay_seconds(self) -> int:
        """Delay in seconds before retry after NAK."""
        return 5


class ConsumerManager:
    """Manager for running multiple consumers.

    This class handles the lifecycle of multiple consumers,
    allowing them to be started and stopped together.

    Example:
        ```python
        manager = ConsumerManager()
        manager.add_consumer(MyConsumer1())
        manager.add_consumer(MyConsumer2())

        await manager.start_all()
        # ... run ...
        await manager.stop_all()
        ```
    """

    def __init__(self) -> None:
        """Initialize manager."""
        self._consumers: list[BaseConsumer] = []
        self._tasks: list[asyncio.Task] = []

    def add_consumer(self, consumer: BaseConsumer) -> None:
        """Add a consumer to the manager.

        Args:
            consumer: Consumer instance to manage
        """
        self._consumers.append(consumer)

    async def start_all(self) -> None:
        """Start all consumers concurrently."""
        logger.info(f"Starting {len(self._consumers)} consumers...")
        self._tasks = [
            asyncio.create_task(consumer.start())
            for consumer in self._consumers
        ]
        logger.info("All consumers started")

    async def stop_all(self) -> None:
        """Stop all consumers and wait for completion."""
        logger.info("Stopping all consumers...")
        # Stop all consumers first
        for consumer in self._consumers:
            await consumer.stop()
        # Then wait for tasks to complete
        for task in self._tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._tasks.clear()
        logger.info("All consumers stopped")
