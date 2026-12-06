# ⚠️ Archivo educativo — no usar en producción

Este repositorio se publica **tal como quedó**, como parte de la colección
[«Cómo NO usar la IA»](https://github.com/como-no-usar-la-ia): un museo de
anti-patrones sobre lo que ocurre cuando un sistema grande queda en manos de
agentes de IA sin los controles adecuados.

- **No lo uses en producción.** Credenciales, hosts y datos personales fueron
  reemplazados por placeholders, así que lo más probable es que no funcione.
- **Sin soporte ni mantenimiento.** Las ramas y el historial se conservan a propósito.
- Licencia: [AGPL-3.0](LICENSE). Las marcas y los materiales de terceros
  pertenecen a sus dueños.

---

# mtcg-nats-common

Common NATS integration patterns for MTCG (Multi-TCG) microservices.

## Overview

This package provides shared NATS JetStream integration components for MTCG microservices:

- **`NatsServiceManager`** - Centralized NATS connection management with lifecycle
- **`BaseConsumer`** - Generic pull consumer for event processing
- **`ConsumerManager`** - Run multiple consumers together
- **`BaseOutboxRelay`** - Outbox pattern relay for reliable event publishing
- **`DLQConsumer`** - Dead Letter Queue monitoring
- **`BaseOutboxRepository`** - Repository for outbox table operations
- **`ProcessedEventRepository`** - Repository for idempotency tracking

## Installation

```bash
pip install mtcg-nats-common
```

## Usage

### NatsServiceManager

```python
from mtcg_nats_common import NatsServiceManager
from nats import NATS

# Create manager with factory
manager = NatsServiceManager(service_factory=NATS)

# Use with context manager
async with manager as nc:
    # nc is connected NATS instance
    js = nc.jetstream()
    # Use js...

# Or manual lifecycle
await manager.get_service()  # Connects
await manager.close()  # Disconnects
```

### BaseConsumer

```python
from mtcg_nats_common import BaseConsumer
import json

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
        data = json.loads(msg.data)
        print(f"Processing: {data}")
        await msg.ack()

# Use consumer
consumer = MyConsumer()
await consumer.start()
# ... runs until stopped ...
await consumer.stop()
```

### ConsumerManager

```python
from mtcg_nats_common import ConsumerManager

manager = ConsumerManager()
manager.add_consumer(CatalogResolvedConsumer())
manager.add_consumer(LibraryItemAddedConsumer())

await manager.start_all()
# ... service runs ...
await manager.stop_all()
```

### BaseOutboxRelay

```python
from mtcg_nats_common import BaseOutboxRelay, BaseOutboxRepository
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

class MyOutboxRelay(BaseOutboxRelay):
    @property
    def service_name(self) -> str:
        return "my-service"

    def create_session(self) -> AsyncSession:
        return async_session_factory()

    def get_repository(self, session: AsyncSession):
        return MyOutboxRepository(session)

# Use relay
relay = MyOutboxRelay(poll_interval=1.0)
await relay.start()
# ... runs until stopped ...
await relay.stop()

# Get metrics
metrics = relay.get_metrics()
print(f"Published: {metrics['published_count']}")
```

### Repositories

```python
from mtcg_nats_common import BaseOutboxRepository, ProcessedEventRepository
from mtcg_events import EventEnvelope

class MyOutboxRepository(BaseOutboxRepository):
    @property
    def service_name(self) -> str:
        return "my-service"

# Insert event to outbox
async with session_factory() as session:
    repo = MyOutboxRepository(session)
    await repo.insert(event)
    await session.commit()

# Check idempotency
processed_repo = ProcessedEventRepository(session, "my-service")
if await processed_repo.is_processed(event_id, "my-consumer"):
    print("Already processed!")
else:
    await processed_repo.mark_processed(event_id, "my-consumer")
```

## Database Schema

This package expects the following unified tables:

### `outbox_event_unified`

Stores events pending publication to NATS.

| Column | Type | Description |
|--------|------|-------------|
| id | UUID | Primary key |
| service_name | VARCHAR(50) | Service name (indexed) |
| event_id | VARCHAR(100) | Event ID (indexed) |
| event_type | VARCHAR(255) | Event type (indexed) |
| schema_version | INTEGER | Schema version |
| occurred_at | TIMESTAMPTZ | When event occurred |
| producer | VARCHAR(255) | Event producer |
| topic | VARCHAR(255) | NATS subject |
| partition_key | VARCHAR(255) | Partitioning key |
| tenant_id | VARCHAR(100) | Tenant ID (indexed) |
| user_id | VARCHAR(200) | User ID (indexed) |
| correlation_id | VARCHAR(100) | Correlation ID |
| idempotency_key | VARCHAR(100) | Idempotency key (indexed) |
| payload | JSONB | Event payload |
| published | BOOLEAN | Publication status (indexed) |
| published_at | TIMESTAMPTZ | When published |
| retry_count | INTEGER | Retry attempts |
| last_error | TEXT | Last error message |
| created_at | TIMESTAMPTZ | Creation time |

**Constraints:**
- `uq_outbox_event_unified(service_name, event_id)`

### `processed_event_unified`

Tracks processed events for idempotency.

| Column | Type | Description |
|--------|------|-------------|
| id | UUID | Primary key |
| service_name | VARCHAR(50) | Service name (indexed) |
| event_id | VARCHAR(100) | Event ID (indexed) |
| consumer_name | VARCHAR(255) | Consumer name (indexed) |
| processed_at | TIMESTAMPTZ | When processed |

**Constraints:**
- `uq_processed_event_unified(service_name, event_id, consumer_name)`

### `outbox_poison_unified`

Stores events that failed after max retries.

| Column | Type | Description |
|--------|------|-------------|
| id | UUID | Primary key |
| service_name | VARCHAR(50) | Service name |
| topic | VARCHAR(255) | Subject |
| original_id | UUID | Original outbox ID |
| event_id | VARCHAR(100) | Event ID |
| event_type | VARCHAR(255) | Event type |
| payload | JSONB | Event payload |
| retry_count | INTEGER | Total retries |
| last_error | TEXT | Error message |
| created_at | TIMESTAMPTZ | When created |

## Configuration

Consumer and Relay behavior can be customized via properties:

### BaseConsumer Properties

| Property | Default | Description |
|----------|---------|-------------|
| `max_deliveries` | 5 | Max deliveries before DLQ |
| `ack_wait_seconds` | 30 | Time to wait for ACK |
| `batch_size` | 10 | Messages per fetch |
| `fetch_timeout_seconds` | 5 | Fetch timeout |
| `nak_delay_seconds` | 5 | Delay before NAK retry |

### BaseOutboxRelay Properties

| Property | Default | Description |
|----------|---------|-------------|
| `batch_size` | 100 | Events per batch |
| `poison_batch_size` | 100 | Poison events per batch |

## Development

```bash
# Install with dev dependencies
pip install -e ".[dev]"

# Run tests
pytest tests/

# Run with coverage
pytest --cov=mtcg_nats_common --cov-report=html

# Format code
ruff format .

# Lint code
ruff check .

# Type check
mypy src/
```

## Testing

The package includes comprehensive tests:

- **37 tests** covering all components
- **Async tests** using pytest-asyncio
- **Mock-based** for fast execution

```bash
pytest tests/ -v
```

## Version

Current version: **0.2.0**

## License

MIT
