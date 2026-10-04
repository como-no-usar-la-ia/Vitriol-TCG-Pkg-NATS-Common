"""Tests for BaseNatsService connection logging (credential redaction)."""

import logging
from unittest.mock import AsyncMock, MagicMock

import pytest

from mtcg_nats_common.client import BaseNatsService, _redact_url

NATS_URL_WITH_CREDS = "__REDACTADO_NATS_USER_PASS__//mtcg:__REDACTADO_URL_CON_CREDENCIAL_DE_PACKAGES_MTCG_COMM__@nats:4222"
NATS_URL_REDACTED = "__REDACTADO_NATS_USER_PASS__//nats:4222"


@pytest.fixture
def mock_nats_connect(monkeypatch) -> MagicMock:
    """Reemplaza nats.connect para no abrir conexiones reales."""
    mock_connection = MagicMock()
    mock_connection.jetstream = MagicMock(return_value=MagicMock())
    connect = AsyncMock(return_value=mock_connection)
    monkeypatch.setattr("mtcg_nats_common.client.nats.connect", connect)
    return connect


class TestConnectLogRedaction:
    """El log de conexión nunca debe contener credenciales."""

    async def test_connect_log_does_not_leak_password(
        self, mock_nats_connect, caplog
    ):
        """Falla si el string de conexión con credenciales aparece en el log."""
        service = BaseNatsService(nats_url=NATS_URL_WITH_CREDS, service_name="test")

        with caplog.at_level(logging.INFO, logger="mtcg_nats_common.client"):
            await service.connect()

        assert "Connected to NATS" in caplog.text
        assert "__REDACTADO_URL_CON_CREDENCIAL_DE_PACKAGES_MTCG_COMM__" not in caplog.text, f"Password leaked: {caplog.text}"
        assert "mtcg:__REDACTADO_URL_CON_CREDENCIAL_DE_PACKAGES_MTCG_COMM__" not in caplog.text
        assert NATS_URL_REDACTED in caplog.text

    async def test_connect_log_does_not_leak_username_only_url(
        self, mock_nats_connect, caplog
    ):
        """URL con usuario sin password tampoco se loggea completa."""
        service = BaseNatsService(nats_url="__REDACTADO_NATS_USER_PASS__//opsuser@nats:4222")

        with caplog.at_level(logging.INFO, logger="mtcg_nats_common.client"):
            await service.connect()

        assert "opsuser@" not in caplog.text
        assert "__REDACTADO_NATS_USER_PASS__//nats:4222" in caplog.text

    async def test_connect_log_keeps_host_and_client_id(
        self, mock_nats_connect, caplog
    ):
        """El log conserva host:puerto y el client id (utilidad operativa)."""
        service = BaseNatsService(nats_url=NATS_URL_WITH_CREDS, service_name="catalog")

        with caplog.at_level(logging.INFO, logger="mtcg_nats_common.client"):
            await service.connect()

        assert "nats:4222" in caplog.text
        assert service._nats_client_id in caplog.text

    async def test_connect_log_without_credentials_unchanged(
        self, mock_nats_connect, caplog
    ):
        """URL sin credenciales se loggea completa, sin cambios."""
        service = BaseNatsService(nats_url=NATS_URL_REDACTED)

        with caplog.at_level(logging.INFO, logger="mtcg_nats_common.client"):
            await service.connect()

        assert f"Connected to NATS at {NATS_URL_REDACTED}" in caplog.text


class TestRedactUrlHelper:
    """Comportamiento del helper privado de redacción."""

    @pytest.mark.parametrize(
        "url,expected",
        [
            (NATS_URL_WITH_CREDS, NATS_URL_REDACTED),
            ("redis://:pw@redis:6379/0", "redis://redis:6379/0"),
            ("postgresql://app:pw@db:5432/mtcg", "postgresql://db:5432/mtcg"),
            ("__REDACTADO_NATS_USER_PASS__//user:__REDACTADO_URL_CON_CREDENCIAL_DE_PACKAGES_MTCG_COMM__@nats:4222", "__REDACTADO_NATS_USER_PASS__//nats:4222"),
            (NATS_URL_REDACTED, NATS_URL_REDACTED),
            ("", ""),
            ("not a url", "not a url"),
        ],
    )
    def test_redact_url_cases(self, url, expected):
        assert _redact_url(url) == expected
