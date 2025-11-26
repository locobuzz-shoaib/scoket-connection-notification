"""
Notifications Module

Kafka-based notification system supporting individual and group notifications.
"""

from app.notifications.models import (
    Notification,
    NotificationType,
    NotificationPriority,
    NotificationStatus,
    NotificationPayload,
    UserNotification,
    GroupNotification
)
from app.notifications.producer import NotificationProducer
from app.notifications.consumer import NotificationConsumer
from app.notifications.exceptions import (
    NotificationError,
    NotificationProducerError,
    NotificationConsumerError
)

__all__ = [
    "Notification",
    "NotificationType",
    "NotificationPriority",
    "NotificationStatus",
    "NotificationPayload",
    "UserNotification",
    "GroupNotification",
    "NotificationProducer",
    "NotificationConsumer",
    "NotificationError",
    "NotificationProducerError",
    "NotificationConsumerError",
]
