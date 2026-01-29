"""Tests for BaseConsumer and ConsumerManager."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from nats.js import JetStreamContext

from mtcg_nats_common.consumer import BaseConsumer, ConsumerManager
from mtcg_nats_common.manager import NatsServiceManager


class TestConsumer(BaseConsumer):
    """Test implementation of BaseConsumer."""

    @property
    def consumer_name(self) -> str:
        return "test-consumer"

    @property
    def stream(self) -> str:
        return "S_EVT"

    @property
    def subject(self) -> str:
        return "evt.test.v1"

    async def process_message(self, msg):
        """Test message processor."""
        # Simulate processing
        await asyncio.sleep(0.01)


class TestBaseConsumer:
    """Tests for BaseConsumer."""

    @pytest.mark.asyncio
    async def test_consumer_properties(self):
        """Test consumer properties are accessible."""
        consumer = TestConsumer()

        assert consumer.consumer_name == "test-consumer"
        assert consumer.stream == "S_EVT"
        assert consumer.subject == "evt.test.v1"

    @pytest.mark.asyncio
    async def test_consumer_defaults(self):
        """Test consumer default configuration values."""
        consumer = TestConsumer()

        assert consumer.max_deliveries == 5
        assert consumer.ack_wait_seconds == 30
        assert consumer.batch_size == 10
        assert consumer.fetch_timeout_seconds == 5
        assert consumer.nak_delay_seconds == 5

    @pytest.mark.asyncio
    async def test_consumer_custom_config(self):
        """Test consumer with custom configuration."""

        class CustomConsumer(BaseConsumer):
            @property
            def consumer_name(self):
                return "custom"

            @property
            def stream(self):
                return "S_CMD"

            @property
            def subject(self):
                return "cmd.test.v1"

            async def process_message(self, msg):
                pass

            @property
            def max_deliveries(self):
                return 10

            @property
            def batch_size(self):
                return 20

        consumer = CustomConsumer()
        assert consumer.max_deliveries == 10
        assert consumer.batch_size == 20

    @pytest.mark.asyncio
    async def test_consumer_stops_respectfully(self):
        """Test that consumer respects stop signal."""
        mock_js = MagicMock(spec=JetStreamContext)

        # Mock subscription
        mock_subscription = MagicMock()
        mock_subscription.fetch = AsyncMock(side_effect=asyncio.TimeoutError())
        mock_subscription.unsubscribe = AsyncMock()

        mock_js.pull_subscribe = AsyncMock(return_value=mock_subscription)

        consumer = TestConsumer(js=mock_js)

        # Start consumer
        task = asyncio.create_task(consumer.start())
        await asyncio.sleep(0.1)

        # Stop consumer
        await consumer.stop()

        # Wait for task to complete
        try:
            await asyncio.wait_for(task, timeout=1.0)
        except asyncio.TimeoutError:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        assert not consumer._running

    @pytest.mark.asyncio
    async def test_get_js_with_direct_js(self):
        """Test getting JS context when provided directly."""
        mock_js = MagicMock(spec=JetStreamContext)
        consumer = TestConsumer(js=mock_js)

        js = await consumer._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_with_manager(self):
        """Test getting JS context via manager."""
        mock_js = MagicMock(spec=JetStreamContext)

        # Mock NATS connection with jetstream()
        mock_nc = MagicMock()
        mock_nc.jetstream = Mock(return_value=mock_js)

        mock_manager = MagicMock(spec=NatsServiceManager)
        mock_manager.get_service = AsyncMock(return_value=mock_nc)

        consumer = TestConsumer(manager=mock_manager)

        js = await consumer._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_raises_without_js_or_manager(self):
        """Test that _get_js raises when neither js nor manager provided."""
        consumer = TestConsumer()

        with pytest.raises(RuntimeError, match="Either js or manager"):
            await consumer._get_js()


class TestConsumerManager:
    """Tests for ConsumerManager."""

    def test_add_consumer(self):
        """Test adding consumers to manager."""
        manager = ConsumerManager()
        consumer1 = TestConsumer()
        consumer2 = TestConsumer()

        manager.add_consumer(consumer1)
        manager.add_consumer(consumer2)

        assert len(manager._consumers) == 2

    @pytest.mark.asyncio
    async def test_start_all_consumers(self):
        """Test starting all consumers."""
        manager = ConsumerManager()

        # Create mock consumers
        consumer1 = MagicMock(spec=BaseConsumer)
        consumer1.start = AsyncMock()
        consumer2 = MagicMock(spec=BaseConsumer)
        consumer2.start = AsyncMock()

        manager.add_consumer(consumer1)
        manager.add_consumer(consumer2)

        await manager.start_all()

        assert consumer1.start.called
        assert consumer2.start.called

    @pytest.mark.asyncio
    async def test_stop_all_consumers(self):
        """Test stopping all consumers."""
        manager = ConsumerManager()

        # Create mock consumers
        consumer1 = MagicMock(spec=BaseConsumer)
        consumer1.stop = AsyncMock()
        consumer2 = MagicMock(spec=BaseConsumer)
        consumer2.stop = AsyncMock()

        manager.add_consumer(consumer1)
        manager.add_consumer(consumer2)

        await manager.stop_all()

        assert consumer1.stop.called
        assert consumer2.stop.called
