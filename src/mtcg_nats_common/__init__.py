"""mtcg-nats-common - Common NATS integration for MTCG microservices."""

from mtcg_nats_common.client import BaseNatsService
from mtcg_nats_common.consumer import BaseConsumer, ConsumerManager
from mtcg_nats_common.manager import NatsServiceManager
from mtcg_nats_common.publisher import BaseOutboxRelay, DLQConsumer
from mtcg_nats_common.repositories import (
    BaseOutboxRepository,
    OutboxEventRow,
    ProcessedEventRepository,
)

__all__ = [
    # Client
    "BaseNatsService",
    # Manager
    "NatsServiceManager",
    # Consumer
    "BaseConsumer",
    "ConsumerManager",
    # Publisher
    "BaseOutboxRelay",
    "DLQConsumer",
    # Repositories
    "BaseOutboxRepository",
    "OutboxEventRow",
    "ProcessedEventRepository",
]
__version__ = "0.3.0"
