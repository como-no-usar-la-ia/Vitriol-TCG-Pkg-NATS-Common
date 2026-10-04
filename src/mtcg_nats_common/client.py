"""Base NATS client with connection management and JetStream."""

import logging
from urllib.parse import urlsplit, urlunsplit

import nats
from nats.aio.client import Client as NatsClient
from nats.js import JetStreamContext

logger = logging.getLogger(__name__)


def _redact_url(url: str) -> str:
    """Quita el userinfo (user:pass) de una URL de conexión, sin lanzar.

    El userinfo se corta en el último '@' del netloc (soporta '@' en el
    password). Entradas sin credenciales o malformadas vuelven sin cambios.
    Duplicado a propósito de mtcg_common.security.url_redaction.redact_url:
    este paquete no declara dependencia de mtcg-common y un fix de seguridad
    no puede tener una vía de fallo por ImportError.
    """
    parts = urlsplit(url)
    if "@" not in parts.netloc:
        return url
    _, _, hostport = parts.netloc.rpartition("@")
    return urlunsplit(parts._replace(netloc=hostport))


class BaseNatsService:
    """Base NATS service with JetStream for all MTCG microservices.

    Connection behavior:
    - Automatic reconnection with exponential backoff
    - Infinite retries by default (max_reconnect_attempts=-1)
    - Reconnect delay: from NATS_RECONNECT_WAIT_SECONDS env var (default: 2 seconds)
    - Connection name: Uses service-specific client ID for identification

    Graceful shutdown:
    - Call close() to drain and close connection
    - In-flight messages will be delivered before shutdown

    Attributes:
        MAX_RECONNECT_ATTEMPTS: Maximum reconnection attempts (None = infinite)
    """

    # Maximum reconnection attempts (None = infinite, int = limit)
    MAX_RECONNECT_ATTEMPTS = None
    # Default reconnect wait time in seconds (can be overridden by settings)
    DEFAULT_RECONNECT_WAIT_SECONDS = 2

    def __init__(
        self,
        nats_url: str,
        nats_client_id: str | None = None,
        service_name: str = "service",
        max_reconnect_attempts: int | None = None,
        reconnect_wait_seconds: int | None = None,
    ) -> None:
        """Initialize NATS service.

        Args:
            nats_url: NATS server URL (e.g., "__REDACTADO_NATS_USER_PASS__//localhost:4222")
            nats_client_id: Client ID for identification (auto-generated if None)
            service_name: Name of the service for client ID generation
            max_reconnect_attempts: Maximum reconnection attempts (None = infinite)
            reconnect_wait_seconds: Delay between reconnect attempts (default: 2)
        """
        self._nc: NatsClient | None = None
        self._js: JetStreamContext | None = None
        self._nats_url = nats_url
        self._nats_client_id = nats_client_id or self._generate_client_id(service_name)
        self._max_reconnect_attempts = max_reconnect_attempts or self.MAX_RECONNECT_ATTEMPTS
        self._reconnect_wait_seconds = reconnect_wait_seconds or self.DEFAULT_RECONNECT_WAIT_SECONDS
        self._connect_attempt = 0

    def _generate_client_id(self, service_name: str) -> str:
        """Generate a unique NATS client ID.

        Args:
            service_name: Name of the service (e.g., "catalog", "library")

        Returns:
            Unique client ID in format: {service_name}-service-{hostname}-{uuid}
        """
        import socket
        import uuid

        hostname = socket.gethostname()
        unique_id = str(uuid.uuid4())[:8]
        return f"{service_name}-service-{hostname}-{unique_id}"

    async def connect(self) -> None:
        """Connect to NATS with automatic reconnection.

        Reconnection behavior:
        - If max_reconnect_attempts is None: infinite retries (resilient mode)
        - If max_reconnect_attempts is set: limited retries with failure on exhaustion
        - Reconnect delay: reconnect_wait_seconds between attempts
        """
        max_attempts = -1 if self._max_reconnect_attempts is None else self._max_reconnect_attempts

        self._nc = await nats.connect(
            servers=[self._nats_url],
            reconnect_time_wait=self._reconnect_wait_seconds,
            max_reconnect_attempts=max_attempts,
            error_cb=self._error_callback,
            disconnected_cb=self._disconnected_callback,
            reconnected_cb=self._reconnected_callback,
            name=self._nats_client_id,
        )
        self._js = self._nc.jetstream()
        self._connect_attempt = 0  # Reset on successful connection
        logger.info(f"Connected to NATS at {_redact_url(self._nats_url)} as {self._nats_client_id}")

    async def close(self) -> None:
        """Close NATS connection."""
        if self._nc:
            await self._nc.drain()
            await self._nc.close()
            logger.info("NATS connection closed")

    @property
    def jetstream(self) -> JetStreamContext:
        """Get JetStream context.

        Returns:
            JetStream context for publishing/subscribing

        Raises:
            RuntimeError: If NATS is not connected
        """
        if not self._js:
            raise RuntimeError("NATS not connected")
        return self._js

    @property
    def is_connected(self) -> bool:
        """Check if connected to NATS.

        Returns:
            True if connected, False otherwise
        """
        return self._nc is not None and self._nc.is_connected

    async def _error_callback(self, e: Exception) -> None:
        """Handle NATS errors.

        Args:
            e: Exception that occurred

        Raises:
            RuntimeError: If max reconnection attempts exceeded
        """
        self._connect_attempt += 1
        logger.error(f"NATS error (attempt {self._connect_attempt}): {e}")

        # Check if we've exceeded max reconnect attempts
        if (
            self._max_reconnect_attempts is not None
            and self._connect_attempt > self._max_reconnect_attempts
        ):
            logger.critical(
                f"NATS connection failed after {self._connect_attempt} attempts. "
                "Shutting down service."
            )
            # Force close to prevent infinite reconnection attempts
            if self._nc:
                try:
                    await self._nc.close()
                except Exception:
                    pass
            raise RuntimeError(f"NATS connection failed after {self._connect_attempt} attempts") from e

    async def _disconnected_callback(self) -> None:
        """Handle NATS disconnection."""
        logger.warning(f"NATS disconnected (reconnect attempt {self._connect_attempt + 1})")

    async def _reconnected_callback(self) -> None:
        """Handle NATS reconnection."""
        logger.info("NATS reconnected")
