"""Tests for BaseOutboxRelay and DLQConsumer."""

import asyncio
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_nats_common.publisher import BaseOutboxRelay, DLQConsumer
from mtcg_nats_common.repositories import BaseOutboxRepository, OutboxEventRow
from mtcg_nats_common.manager import NatsServiceManager


class TestOutboxRepository(BaseOutboxRepository):
    """Test outbox repository."""

    def __init__(self, session):
        super().__init__(session)
        self._published_ids = []

    @property
    def service_name(self) -> str:
        return "test-service"


class TestOutboxRelay(BaseOutboxRelay):
    """Test implementation of BaseOutboxRelay."""

    @property
    def service_name(self) -> str:
        return "test-service"

    def create_session(self):
        """Return mock session."""
        return MagicMock(spec=AsyncSession)

    def get_repository(self, session):
        return TestOutboxRepository(session)


class TestBaseOutboxRelay:
    """Tests for BaseOutboxRelay."""

    def test_relay_properties(self):
        """Test relay properties."""
        relay = TestOutboxRelay()

        assert relay.service_name == "test-service"
        assert relay.batch_size == 100
        assert relay.poison_batch_size == 100

    @pytest.mark.asyncio
    async def test_start_and_stop(self):
        """Test starting and stopping relay."""
        relay = TestOutboxRelay(poll_interval=0.1)

        await relay.start()
        assert relay._running is True
        assert relay._task is not None

        await relay.stop()
        assert relay._running is False

    @pytest.mark.asyncio
    async def test_get_js_with_direct_js(self):
        """Test getting JS context when provided directly."""
        mock_js = MagicMock()
        relay = TestOutboxRelay(js=mock_js)

        js = await relay._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_with_manager(self):
        """Test getting JS context via manager."""
        mock_js = MagicMock()

        mock_nc = MagicMock()
        mock_nc.jetstream = Mock(return_value=mock_js)

        mock_manager = MagicMock(spec=NatsServiceManager)
        mock_manager.get_service = AsyncMock(return_value=mock_nc)

        relay = TestOutboxRelay(manager=mock_manager)

        js = await relay._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_raises_without_js_or_manager(self):
        """Test that _get_js raises when neither provided."""
        relay = TestOutboxRelay()

        with pytest.raises(RuntimeError, match="Either js or manager"):
            await relay._get_js()

    @pytest.mark.asyncio
    async def test_get_metrics(self):
        """Test getting relay metrics."""
        relay = TestOutboxRelay()
        relay._published_count = 10
        relay._failed_count = 2
        relay._running = True

        metrics = relay.get_metrics()

        assert metrics["service_name"] == "test-service"
        assert metrics["published_count"] == 10
        assert metrics["failed_count"] == 2
        assert metrics["is_running"] is True


class TestDLQConsumer:
    """Tests for DLQConsumer."""

    def test_initialization(self):
        """Test DLQ consumer initialization."""
        consumer = DLQConsumer(service_name="test-dlq")

        assert consumer._service_name == "test-dlq"
        assert consumer._running is False

    @pytest.mark.asyncio
    async def test_start_and_stop(self):
        """Test starting and stopping DLQ consumer."""
        mock_js = MagicMock()

        # Mock stream_info to return empty stream
        mock_stream_info = MagicMock()
        mock_stream_info.state.messages = 0
        mock_js.stream_info = AsyncMock(return_value=mock_stream_info)

        consumer = DLQConsumer(js=mock_js, service_name="test-dlq")

        await consumer.start(streams=["S_DLQ"])
        assert consumer._running is True

        # Give it a moment to start the loop
        await asyncio.sleep(0.1)

        await consumer.stop()
        assert consumer._running is False

    @pytest.mark.asyncio
    async def test_get_js_with_direct_js(self):
        """Test getting JS context when provided directly."""
        mock_js = MagicMock()
        consumer = DLQConsumer(js=mock_js)

        js = await consumer._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_with_manager(self):
        """Test getting JS context via manager."""
        mock_js = MagicMock()

        mock_nc = MagicMock()
        mock_nc.jetstream = Mock(return_value=mock_js)

        mock_manager = MagicMock(spec=NatsServiceManager)
        mock_manager.get_service = AsyncMock(return_value=mock_nc)

        consumer = DLQConsumer(manager=mock_manager)

        js = await consumer._get_js()
        assert js is mock_js

    @pytest.mark.asyncio
    async def test_get_js_raises_without_js_or_manager(self):
        """Test that _get_js raises when neither provided."""
        consumer = DLQConsumer()

        with pytest.raises(RuntimeError, match="Either js or manager"):
            await consumer._get_js()
