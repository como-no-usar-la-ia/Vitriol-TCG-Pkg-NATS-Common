"""NATS Service lifecycle manager (generic)."""

import asyncio
import logging
from typing import AsyncIterator, TypeVar

from nats import NATS

logger = logging.getLogger(__name__)

T = TypeVar("T", bound=NATS)


class NatsServiceManager:
    """Generic manager for NATS service lifecycle.

    This replaces the singleton pattern with explicit lifecycle management.

    Type Parameters:
        T: The NATS service type (must be a subclass of NATS or compatible)

    Example:
        ```python
        manager = NatsServiceManager()
        service = await manager.get_service()
        await manager.close()
        ```
    """

    def __init__(
        self,
        service_factory: type[T] | None = None,
        max_reconnect_attempts: int | None = None,
    ) -> None:
        """Initialize manager.

        Args:
            service_factory: Factory function to create NATS service instances
            max_reconnect_attempts: Maximum reconnection attempts (None = infinite, default from settings)
        """
        from mtcg_common.config import get_base_settings

        base_settings = get_base_settings()

        self._service: T | None = None
        self._service_factory = service_factory
        # Use provided value or fall back to settings
        if max_reconnect_attempts is not None:
            self._max_reconnect_attempts = max_reconnect_attempts
        else:
            self._max_reconnect_attempts = base_settings.nats_max_reconnect_attempts
        self._lock = asyncio.Lock()

    async def get_service(self) -> T:
        """Get or create NATS service (thread-safe).

        Returns:
            NATS service instance

        Raises:
            RuntimeError: If service_factory is not set and service is None
        """
        async with self._lock:
            if self._service is None:
                if self._service_factory is None:
                    raise RuntimeError(
                        "service_factory not set. Either provide it in __init__ "
                        "or set the service directly with set_service()"
                    )
                self._service = self._service_factory(
                    max_reconnect_attempts=self._max_reconnect_attempts
                )
                if hasattr(self._service, "connect"):
                    await self._service.connect()
            return self._service

    def set_service(self, service: T) -> None:
        """Set NATS service directly.

        Args:
            service: NATS service instance
        """
        self._service = service

    async def close(self) -> None:
        """Close NATS service if open."""
        async with self._lock:
            if self._service is not None:
                if hasattr(self._service, "close"):
                    await self._service.close()
                self._service = None

    async def __aenter__(self) -> T:
        """Context manager entry.

        Returns:
            NATS service instance
        """
        return await self.get_service()

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        await self.close()

    @property
    def is_connected(self) -> bool:
        """Check if service is connected.

        Returns:
            True if service exists and is connected
        """
        if self._service is None:
            return False
        if hasattr(self._service, "is_connected"):
            return self._service.is_connected  # type: ignore
        return self._service is not None
