"""
Notification API Routes

REST API endpoints for notification management.
"""

from typing import List, Optional
from uuid import UUID
from datetime import datetime

from fastapi import APIRouter, HTTPException, Query, Body
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.logging_config import logger
from app.notifications.models import (
    Notification,
    NotificationPayload,
    NotificationType,
    NotificationPriority,
    NotificationStatus,
    UserNotification,
    GroupNotification
)
from app.notifications.producer import NotificationProducer
from app.notifications.database import get_notification_repository
from app.notifications.metrics import NotificationMetrics
from app.notifications.exceptions import NotificationProducerError


# Request/Response models
class SendNotificationRequest(BaseModel):
    """Request model for sending notifications."""
    target_type: str = Field(..., description="Target type: 'user' or 'group'")
    target_id: str = Field(..., description="User ID or Group ID")
    target_user_ids: Optional[List[str]] = Field(None, description="For group: list of user IDs")
    title: str = Field(..., min_length=1, max_length=200)
    message: str = Field(..., min_length=1, max_length=2000)
    notification_type: NotificationType = Field(default=NotificationType.INFO)
    priority: NotificationPriority = Field(default=NotificationPriority.MEDIUM)
    source_service: str = Field(..., min_length=1, max_length=100)
    metadata: dict = Field(default_factory=dict)
    action_url: Optional[str] = Field(None, max_length=500)


class SendNotificationResponse(BaseModel):
    """Response model for send notification."""
    status: str
    notification_id: UUID
    message: str
    timestamp: datetime


class NotificationListResponse(BaseModel):
    """Response model for notification list."""
    notifications: List[dict]
    total: int
    unread_count: int
    page: int
    page_size: int


# Create router
router = APIRouter(prefix="/api/notifications", tags=["notifications"])


@router.post("/send", response_model=SendNotificationResponse)
async def send_notification(request: SendNotificationRequest):
    """
    Send a notification to a user or group.
    
    **Target Types:**
    - `user`: Send to a single user (requires `target_id` as user ID)
    - `group`: Send to multiple users (requires `target_id` as group ID and `target_user_ids`)
    
    **Priority Levels:**
    - `low`: Non-urgent notifications
    - `medium`: Standard notifications (default)
    - `high`: Important notifications
    - `urgent`: Critical notifications requiring immediate attention
    """
    try:
        # Create notification payload
        payload = NotificationPayload(
            title=request.title,
            message=request.message,
            notification_type=request.notification_type,
            priority=request.priority,
            source_service=request.source_service,
            metadata=request.metadata,
            action_url=request.action_url
        )
        
        # Create notification
        notification = Notification(
            target_type=request.target_type,
            target_id=request.target_id,
            target_user_ids=request.target_user_ids,
            payload=payload
        )
        
        # Get producer instance
        producer = NotificationProducer.get_instance()
        
        if not producer.is_healthy():
            raise HTTPException(
                status_code=503,
                detail="Notification service is unavailable"
            )
        
        # Send notification
        await producer.send_notification(notification)
        
        logger.info(
            f"Notification sent via API: id={notification.notification_id}, "
            f"target_type={request.target_type}, target_id={request.target_id}"
        )
        
        return SendNotificationResponse(
            status="success",
            notification_id=notification.notification_id,
            message="Notification sent successfully",
            timestamp=datetime.utcnow()
        )
        
    except NotificationProducerError as e:
        logger.error(f"Failed to send notification: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        logger.error(f"Unexpected error sending notification: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/user/{user_id}", response_model=NotificationListResponse)
async def get_user_notifications(
    user_id: str,
    status: Optional[NotificationStatus] = Query(None, description="Filter by status"),
    priority: Optional[NotificationPriority] = Query(None, description="Filter by priority"),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(50, ge=1, le=100, description="Page size")
):
    """
    Get notifications for a specific user.
    
    Supports filtering by status and priority, with pagination.
    """
    try:
        repository = get_notification_repository()
        
        # Calculate offset
        offset = (page - 1) * page_size
        
        # Get notifications
        notifications = await repository.get_user_notifications(
            user_id=user_id,
            status=status,
            priority=priority,
            limit=page_size,
            offset=offset
        )
        
        # Get unread count
        unread_count = await repository.get_unread_count(user_id)
        
        # Convert to dict
        notification_dicts = [n.to_dict() for n in notifications]
        
        return NotificationListResponse(
            notifications=notification_dicts,
            total=len(notification_dicts),
            unread_count=unread_count,
            page=page,
            page_size=page_size
        )
        
    except Exception as e:
        logger.error(f"Error getting user notifications: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/user/{user_id}/unread-count")
async def get_unread_count(user_id: str):
    """Get count of unread notifications for a user."""
    try:
        repository = get_notification_repository()
        count = await repository.get_unread_count(user_id)
        
        return {
            "user_id": user_id,
            "unread_count": count,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error getting unread count: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.put("/user/{user_id}/{notification_id}/read")
async def mark_notification_as_read(user_id: str, notification_id: UUID):
    """Mark a specific notification as read."""
    try:
        repository = get_notification_repository()
        success = await repository.mark_as_read(notification_id, user_id)
        
        if not success:
            raise HTTPException(status_code=404, detail="Notification not found")
        
        return {
            "status": "success",
            "message": "Notification marked as read",
            "notification_id": str(notification_id),
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error marking notification as read: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.put("/user/{user_id}/read-all")
async def mark_all_as_read(user_id: str):
    """Mark all notifications as read for a user."""
    try:
        repository = get_notification_repository()
        count = await repository.mark_all_as_read(user_id)
        
        return {
            "status": "success",
            "message": f"Marked {count} notifications as read",
            "count": count,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error marking all as read: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.delete("/user/{user_id}/{notification_id}")
async def delete_notification(user_id: str, notification_id: UUID):
    """Delete a specific notification."""
    try:
        repository = get_notification_repository()
        success = await repository.delete(notification_id, user_id)
        
        if not success:
            raise HTTPException(status_code=404, detail="Notification not found")
        
        return {
            "status": "success",
            "message": "Notification deleted",
            "notification_id": str(notification_id),
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error deleting notification: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/metrics")
async def get_metrics():
    """
    Get notification system metrics.
    
    Returns performance metrics including throughput, latency, and delivery statistics.
    """
    try:
        metrics = NotificationMetrics.get_instance()
        repository = get_notification_repository()
        
        metrics_data = metrics.get_metrics_dict()
        db_stats = await repository.get_statistics()
        
        return {
            "status": "success",
            "timestamp": datetime.utcnow().isoformat(),
            "kafka_metrics": metrics_data,
            "database_stats": db_stats
        }
        
    except Exception as e:
        logger.error(f"Error getting metrics: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/health")
async def health_check():
    """Health check endpoint for notification service."""
    try:
        producer = NotificationProducer.get_instance()
        
        return {
            "status": "healthy" if producer.is_healthy() else "unhealthy",
            "producer_connected": producer.is_healthy(),
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Health check failed: {e}", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={
                "status": "unhealthy",
                "error": str(e),
                "timestamp": datetime.utcnow().isoformat()
            }
        )


# Test endpoint for development
@router.post("/test/send-sample")
async def send_sample_notification(user_id: str = Body(..., embed=True)):
    """
    Send a sample notification for testing.
    
    **Development/Testing Only**
    """
    request = SendNotificationRequest(
        target_type="user",
        target_id=user_id,
        title="Test Notification",
        message="This is a test notification from the notification system.",
        notification_type=NotificationType.INFO,
        priority=NotificationPriority.MEDIUM,
        source_service="test-service",
        metadata={"test": True}
    )
    
    return await send_notification(request)
