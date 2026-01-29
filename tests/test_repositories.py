"""Tests for repository classes."""

import json
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_events.envelope import EventEnvelope
from mtcg_nats_common.repositories import (
    BaseOutboxRepository,
    OutboxEventRow,
    ProcessedEventRepository,
)


class TestOutboxRepository(BaseOutboxRepository):
    """Test implementation of BaseOutboxRepository."""

    @property
    def service_name(self) -> str:
        return "test-service"


@pytest.fixture
def mock_session():
    """Create mock async session."""
    session = MagicMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def sample_event() -> EventEnvelope:
    """Create sample event envelope."""
    return EventEnvelope(
        event_id=uuid.uuid4(),
        event_type="evt.test.published.v1",
        schema_version=1,
        occurred_at=datetime.now(UTC),
        producer="test-service",
        tenant_id="tenant-123",
        user_id="user-456",
        correlation_id="corr-789",
        idempotency_key="idem-012",
        payload={"test": "data"},
    )


class TestBaseOutboxRepository:
    """Tests for BaseOutboxRepository."""

    @pytest.mark.asyncio
    async def test_insert_event(self, mock_session, sample_event):
        """Test inserting event into outbox."""
        repo = TestOutboxRepository(mock_session)
        await repo.insert(sample_event)

        assert mock_session.execute.called
        call_args = mock_session.execute.call_args[0][0]
        sql = call_args.text if hasattr(call_args, "text") else str(call_args)
        assert "INSERT INTO outbox_event_unified" in sql

    @pytest.mark.asyncio
    async def test_get_unpublished(self, mock_session):
        """Test getting unpublished events."""
        # Mock database response as a list with one row tuple
        test_id = uuid.uuid4()
        test_time = datetime.now(UTC)
        row_data = (
            str(test_id),  # id as string
            "test-service",  # service_name
            "evt-123",  # event_id
            "evt.test.v1",  # event_type
            1,  # schema_version
            test_time,  # occurred_at
            "test-service",  # producer
            "evt.test.v1",  # topic
            "tenant:user",  # partition_key
            "tenant-123",  # tenant_id
            "user-456",  # user_id
            "corr-789",  # correlation_id
            "idem-012",  # idempotency_key
            json.dumps({"test": "data"}),  # payload
            False,  # published
            None,  # published_at
            0,  # retry_count
            None,  # last_error
            test_time,  # created_at
        )

        mock_row = MagicMock()
        mock_row.__len__ = lambda self: len(row_data)
        mock_row.__getitem__ = lambda self, i: row_data[i]

        mock_result = MagicMock()
        mock_result.__iter__ = lambda self: iter([mock_row])
        mock_session.execute.return_value = mock_result

        repo = TestOutboxRepository(mock_session)
        events = await repo.get_unpublished(limit=10)

        assert len(events) == 1
        assert events[0].service_name == "test-service"
        assert events[0].event_type == "evt.test.v1"

    @pytest.mark.asyncio
    async def test_mark_published(self, mock_session):
        """Test marking event as published."""
        outbox_id = uuid.uuid4()
        repo = TestOutboxRepository(mock_session)
        await repo.mark_published(outbox_id)

        assert mock_session.execute.called
        call_args = mock_session.execute.call_args[0][0]
        sql = call_args.text if hasattr(call_args, "text") else str(call_args)
        assert "UPDATE outbox_event_unified" in sql
        assert "published = TRUE" in sql

    @pytest.mark.asyncio
    async def test_increment_retry(self, mock_session):
        """Test incrementing retry counter."""
        outbox_id = uuid.uuid4()
        repo = TestOutboxRepository(mock_session)
        await repo.increment_retry(outbox_id, "Test error")

        assert mock_session.execute.called
        call_args = mock_session.execute.call_args[0][0]
        sql = call_args.text if hasattr(call_args, "text") else str(call_args)
        assert "UPDATE outbox_event_unified" in sql
        assert "retry_count = retry_count + 1" in sql

    @pytest.mark.asyncio
    async def test_move_to_poison(self, mock_session):
        """Test moving events to poison table."""
        # Mock empty result
        mock_result = MagicMock()
        mock_result.__iter__ = lambda self: iter([])
        mock_session.execute.return_value = mock_result

        repo = TestOutboxRepository(mock_session)
        count = await repo.move_to_poison(limit=10)

        assert isinstance(count, int)
        assert mock_session.execute.called


class TestProcessedEventRepository:
    """Tests for ProcessedEventRepository."""

    @pytest.mark.asyncio
    async def test_is_processed_returns_true(self, mock_session):
        """Test is_processed returns True when event was processed."""
        mock_result = MagicMock()
        mock_result.first.return_value = (1,)  # Row exists
        mock_session.execute.return_value = mock_result

        repo = ProcessedEventRepository(mock_session, "test-service")
        event_id = uuid.uuid4()

        result = await repo.is_processed(event_id, "test-consumer")

        assert result is True

    @pytest.mark.asyncio
    async def test_is_processed_returns_false(self, mock_session):
        """Test is_processed returns False when event was not processed."""
        mock_result = MagicMock()
        mock_result.first.return_value = None  # No row
        mock_session.execute.return_value = mock_result

        repo = ProcessedEventRepository(mock_session, "test-service")
        event_id = uuid.uuid4()

        result = await repo.is_processed(event_id, "test-consumer")

        assert result is False

    @pytest.mark.asyncio
    async def test_mark_processed(self, mock_session):
        """Test marking event as processed."""
        repo = ProcessedEventRepository(mock_session, "test-service")
        event_id = uuid.uuid4()

        await repo.mark_processed(event_id, "test-consumer")

        assert mock_session.execute.called
        call_args = mock_session.execute.call_args[0][0]
        sql = call_args.text if hasattr(call_args, "text") else str(call_args)
        assert "INSERT INTO processed_event_unified" in sql


class TestOutboxEventRow:
    """Tests for OutboxEventRow dataclass."""

    def test_create_row(self):
        """Test creating an OutboxEventRow."""
        row = OutboxEventRow(
            id=uuid.uuid4(),
            service_name="test-service",
            topic="evt.test.v1",
            partition_key="tenant:user",
            event_id="evt-123",
            event_type="evt.test.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-service",
            tenant_id="tenant-123",
            user_id="user-456",
            correlation_id="corr-789",
            idempotency_key="idem-012",
            payload={"test": "data"},
            published=False,
            published_at=None,
            retry_count=0,
            last_error=None,
            created_at=datetime.now(UTC),
        )

        assert row.service_name == "test-service"
        assert row.event_type == "evt.test.v1"
        assert row.published is False
