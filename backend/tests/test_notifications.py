"""
Tests for Notification System

Run with: pytest tests/test_notifications.py -v
"""

import pytest
import asyncio
from datetime import datetime
from uuid import uuid4

from app.notifications.models import (
    NotificationPayload,
    UserNotification,
    GroupNotification,
    NotificationType,
    NotificationPriority,
    NotificationStatus
)
from app.notifications.database import NotificationRepository
from app.notifications.metrics import NotificationMetrics


@pytest.fixture
def notification_payload():
    """Create a sample notification payload."""
    return NotificationPayload(
        title="Test Notification",
        message="This is a test notification",
        notification_type=NotificationType.INFO,
        priority=NotificationPriority.MEDIUM,
        source_service="test-service"
    )


@pytest.fixture
def user_notification(notification_payload):
    """Create a sample user notification."""
    return UserNotification(
        user_id="user123",
        payload=notification_payload
    )


@pytest.fixture
def group_notification(notification_payload):
    """Create a sample group notification."""
    return GroupNotification(
        group_id="group456",
        user_ids=["user1", "user2", "user3"],
        payload=notification_payload
    )


class TestNotificationModels:
    """Test notification model validation and serialization."""
    
    def test_notification_payload_creation(self, notification_payload):
        """Test NotificationPayload creation."""
        assert notification_payload.title == "Test Notification"
        assert notification_payload.message == "This is a test notification"
        assert notification_payload.notification_type == NotificationType.INFO
        assert notification_payload.priority == NotificationPriority.MEDIUM
        assert notification_payload.source_service == "test-service"
        assert isinstance(notification_payload.notification_id, type(uuid4()))
    
    def test_notification_payload_serialization(self, notification_payload):
        """Test NotificationPayload JSON serialization."""
        json_str = notification_payload.to_json()
        assert isinstance(json_str, str)
        assert "Test Notification" in json_str
        
        # Deserialize and compare
        deserialized = NotificationPayload.from_json(json_str)
        assert deserialized.title == notification_payload.title
        assert deserialized.message == notification_payload.message
    
    def test_user_notification_topic_name(self, user_notification):
        """Test UserNotification topic name generation."""
        topic = user_notification.get_topic_name()
        assert topic == "notifications.user.user123"
    
    def test_group_notification_to_individual(self, group_notification):
        """Test GroupNotification conversion to individual notifications."""
        individual_notifs = group_notification.to_individual_notifications()
        
        assert len(individual_notifs) == 3
        assert all(isinstance(n, UserNotification) for n in individual_notifs)
        assert {n.user_id for n in individual_notifs} == {"user1", "user2", "user3"}
    
    def test_notification_validation_empty_title(self):
        """Test that empty title raises validation error."""
        with pytest.raises(ValueError):
            NotificationPayload(
                title="   ",
                message="Test message",
                source_service="test"
            )
    
    def test_notification_validation_empty_message(self):
        """Test that empty message raises validation error."""
        with pytest.raises(ValueError):
            NotificationPayload(
                title="Test",
                message="   ",
                source_service="test"
            )


class TestNotificationRepository:
    """Test notification database repository."""
    
    @pytest.mark.asyncio
    async def test_save_notification(self, user_notification):
        """Test saving a notification."""
        repo = NotificationRepository()
        
        await repo.save(user_notification)
        
        # Verify it was saved
        retrieved = await repo.get_by_id(user_notification.payload.notification_id)
        assert retrieved is not None
        assert retrieved.user_id == "user123"
    
    @pytest.mark.asyncio
    async def test_get_user_notifications(self, user_notification):
        """Test retrieving user notifications."""
        repo = NotificationRepository()
        
        # Save multiple notifications
        for i in range(5):
            notif = UserNotification(
                user_id="user123",
                payload=NotificationPayload(
                    title=f"Test {i}",
                    message="Test message",
                    source_service="test"
                )
            )
            await repo.save(notif)
        
        # Retrieve all
        notifications = await repo.get_user_notifications("user123")
        assert len(notifications) == 5
    
    @pytest.mark.asyncio
    async def test_mark_as_read(self, user_notification):
        """Test marking notification as read."""
        repo = NotificationRepository()
        
        await repo.save(user_notification)
        
        # Mark as read
        success = await repo.mark_as_read(
            user_notification.payload.notification_id,
            "user123"
        )
        
        assert success is True
        
        # Verify status changed
        retrieved = await repo.get_by_id(user_notification.payload.notification_id)
        assert retrieved.status == NotificationStatus.READ
        assert retrieved.read_at is not None
    
    @pytest.mark.asyncio
    async def test_unread_count(self):
        """Test getting unread count."""
        repo = NotificationRepository()
        
        # Create 3 notifications, mark 1 as read
        notifs = []
        for i in range(3):
            notif = UserNotification(
                user_id="user123",
                payload=NotificationPayload(
                    title=f"Test {i}",
                    message="Test message",
                    source_service="test"
                )
            )
            await repo.save(notif)
            notifs.append(notif)
        
        # Mark one as read
        await repo.mark_as_read(notifs[0].payload.notification_id, "user123")
        
        # Check unread count
        unread = await repo.get_unread_count("user123")
        assert unread == 2
    
    @pytest.mark.asyncio
    async def test_delete_notification(self, user_notification):
        """Test deleting a notification."""
        repo = NotificationRepository()
        
        await repo.save(user_notification)
        
        # Delete
        success = await repo.delete(
            user_notification.payload.notification_id,
            "user123"
        )
        
        assert success is True
        
        # Verify it's gone
        retrieved = await repo.get_by_id(user_notification.payload.notification_id)
        assert retrieved is None


class TestNotificationMetrics:
    """Test notification metrics collection."""
    
    def test_metrics_increment(self):
        """Test metrics counters."""
        metrics = NotificationMetrics.get_instance()
        metrics.reset()
        
        metrics.increment_sent()
        metrics.increment_sent()
        metrics.increment_failed()
        
        snapshot = metrics.get_snapshot()
        assert snapshot.total_sent == 2
        assert snapshot.total_failed == 1
    
    def test_metrics_latency_recording(self):
        """Test latency recording."""
        metrics = NotificationMetrics.get_instance()
        metrics.reset()
        
        # Record some latencies
        metrics.record_latency(100.0)
        metrics.record_latency(200.0)
        metrics.record_latency(300.0)
        
        snapshot = metrics.get_snapshot()
        assert snapshot.avg_latency_ms > 0
        assert snapshot.p95_latency_ms >= snapshot.avg_latency_ms
    
    def test_metrics_by_type(self):
        """Test per-type metrics."""
        metrics = NotificationMetrics.get_instance()
        metrics.reset()
        
        metrics.increment_sent("info")
        metrics.increment_sent("info")
        metrics.increment_sent("success")
        
        metrics_dict = metrics.get_metrics_dict()
        assert metrics_dict["by_type"]["info"]["sent"] == 2
        assert metrics_dict["by_type"]["success"]["sent"] == 1


@pytest.mark.asyncio
async def test_notification_flow_end_to_end():
    """Test complete notification flow from creation to delivery."""
    # This is an integration test that would require Kafka running
    # For now, we'll test the data flow without Kafka
    
    # 1. Create notification
    payload = NotificationPayload(
        title="End-to-End Test",
        message="Testing complete flow",
        notification_type=NotificationType.SUCCESS,
        priority=NotificationPriority.HIGH,
        source_service="test-service"
    )
    
    notification = UserNotification(
        user_id="testuser",
        payload=payload
    )
    
    # 2. Save to database
    repo = NotificationRepository()
    await repo.save(notification)
    
    # 3. Verify saved
    retrieved = await repo.get_by_id(payload.notification_id)
    assert retrieved is not None
    assert retrieved.status == NotificationStatus.PENDING
    
    # 4. Simulate delivery
    retrieved.status = NotificationStatus.DELIVERED
    retrieved.delivered_at = datetime.utcnow()
    await repo.save(retrieved)
    
    # 5. Verify delivered
    final = await repo.get_by_id(payload.notification_id)
    assert final.status == NotificationStatus.DELIVERED
    assert final.delivered_at is not None
    
    # 6. Mark as read
    await repo.mark_as_read(payload.notification_id, "testuser")
    
    # 7. Verify read
    read_notif = await repo.get_by_id(payload.notification_id)
    assert read_notif.status == NotificationStatus.READ
    assert read_notif.read_at is not None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
