"""Tests for NatsServiceManager."""

import pytest
from unittest.mock import AsyncMock, MagicMock

from mtcg_nats_common.manager import NatsServiceManager


class MockNatsService:
    """Mock NATS service for testing."""

    def __init__(self, max_reconnect_attempts: int | None = None) -> None:
        self.max_reconnect_attempts = max_reconnect_attempts
        self.is_connected = False
        self.closed = False

    async def connect(self) -> None:
        """Mock connect."""
        self.is_connected = True

    async def close(self) -> None:
        """Mock close."""
        self.is_connected = False
        self.closed = True


class TestNatsServiceManager:
    """Tests for NatsServiceManager."""

    @pytest.mark.asyncio
    async def test_get_service_creates_service(self):
        """Test that get_service creates a new service."""
        manager = NatsServiceManager(service_factory=MockNatsService)

        service = await manager.get_service()

        assert service is not None
        assert service.is_connected

    @pytest.mark.asyncio
    async def test_get_service_returns_cached_service(self):
        """Test that get_service returns cached service."""
        manager = NatsServiceManager(service_factory=MockNatsService)

        service1 = await manager.get_service()
        service2 = await manager.get_service()

        assert service1 is service2

    @pytest.mark.asyncio
    async def test_close_closes_service(self):
        """Test that close closes the service."""
        manager = NatsServiceManager(service_factory=MockNatsService)

        service = await manager.get_service()
        await manager.close()

        assert service.closed
        assert not manager.is_connected

    @pytest.mark.asyncio
    async def test_context_manager(self):
        """Test using manager as context manager."""
        manager = NatsServiceManager(service_factory=MockNatsService)

        async with manager as service:
            assert service.is_connected

        assert not manager.is_connected

    @pytest.mark.asyncio
    async def test_set_service_directly(self):
        """Test setting service directly."""
        manager = NatsServiceManager()
        mock_service = MockNatsService()

        manager.set_service(mock_service)

        service = await manager.get_service()
        assert service is mock_service

    @pytest.mark.asyncio
    async def test_get_service_without_factory_raises(self):
        """Test that get_service raises without factory."""
        manager = NatsServiceManager()

        with pytest.raises(RuntimeError, match="service_factory not set"):
            await manager.get_service()

    @pytest.mark.asyncio
    async def test_is_connected_property(self):
        """Test is_connected property."""
        manager = NatsServiceManager(service_factory=MockNatsService)

        assert not manager.is_connected

        await manager.get_service()
        assert manager.is_connected

        await manager.close()
        assert not manager.is_connected
