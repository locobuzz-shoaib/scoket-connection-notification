"""
Notification Database Models and Repository

In-memory storage for notifications (can be replaced with actual database).
"""

import asyncio
from datetime import datetime
from typing import List, Optional, Dict
from uuid import UUID

from app.notifications.models import (
    UserNotification,
    NotificationStatus,
    NotificationPriority
)
from app.notifications.exceptions import NotificationDatabaseError
from app.logging_config import logger


class NotificationRepository:
    """
    Repository for notification persistence.
    
    Currently uses in-memory storage. In production, replace with:
    - PostgreSQL
    - MongoDB
    - Cassandra
    - etc.
    """
    
    def __init__(self):
        """Initialize repository."""
        # In-memory storage: {user_id: [notifications]}
        self._storage: Dict[str, List[UserNotification]] = {}
        self._lock = asyncio.Lock()
        self.logger = logger
        
        # Global notification index by ID for quick lookup
        self._notification_index: Dict[UUID, UserNotification] = {}
    
    async def save(self, notification: UserNotification) -> None:
        """
        Save a notification to storage.
        
        Args:
            notification: UserNotification to save
        """
        async with self._lock:
            try:
                user_id = notification.user_id
                
                if user_id not in self._storage:
                    self._storage[user_id] = []
                
                # Check if notification already exists (idempotency)
                existing = next(
                    (n for n in self._storage[user_id] 
                     if n.payload.notification_id == notification.payload.notification_id),
                    None
                )
                
                if existing:
                    # Update existing notification
                    self._storage[user_id].remove(existing)
                    self._storage[user_id].append(notification)
                    self._notification_index[notification.payload.notification_id] = notification
                    self.logger.debug(f"Updated notification: {notification.payload.notification_id}")
                else:
                    # Add new notification
                    self._storage[user_id].append(notification)
                    self._notification_index[notification.payload.notification_id] = notification
                    self.logger.debug(f"Saved new notification: {notification.payload.notification_id}")
                
            except Exception as e:
                self.logger.error(f"Error saving notification: {e}")
                raise NotificationDatabaseError(
                    "Failed to save notification",
                    error_details=str(e)
                )
    
    async def get_by_id(self, notification_id: UUID) -> Optional[UserNotification]:
        """
        Get notification by ID.
        
        Args:
            notification_id: Notification UUID
            
        Returns:
            UserNotification if found, None otherwise
        """
        async with self._lock:
            return self._notification_index.get(notification_id)
    
    async def get_user_notifications(
        self,
        user_id: str,
        status: Optional[NotificationStatus] = None,
        priority: Optional[NotificationPriority] = None,
        limit: int = 100,
        offset: int = 0
    ) -> List[UserNotification]:
        """
        Get notifications for a user with filtering and pagination.
        
        Args:
            user_id: User ID
            status: Optional status filter
            priority: Optional priority filter
            limit: Maximum number of notifications to return
            offset: Number of notifications to skip
            
        Returns:
            List of UserNotification objects
        """
        async with self._lock:
            try:
                notifications = self._storage.get(user_id, [])
                
                # Apply filters
                filtered = notifications
                
                if status:
                    filtered = [n for n in filtered if n.status == status]
                
                if priority:
                    filtered = [n for n in filtered if n.payload.priority == priority]
                
                # Sort by timestamp (newest first)
                filtered.sort(key=lambda x: x.payload.timestamp, reverse=True)
                
                # Apply pagination
                paginated = filtered[offset:offset + limit]
                
                return paginated
                
            except Exception as e:
                self.logger.error(f"Error getting user notifications: {e}")
                raise NotificationDatabaseError(
                    f"Failed to get notifications for user {user_id}",
                    error_details=str(e)
                )
    
    async def get_unread_count(self, user_id: str) -> int:
        """
        Get count of unread notifications for a user.
        
        Args:
            user_id: User ID
            
        Returns:
            Count of unread notifications
        """
        async with self._lock:
            notifications = self._storage.get(user_id, [])
            return sum(1 for n in notifications if n.status != NotificationStatus.READ)
    
    async def mark_as_read(self, notification_id: UUID, user_id: str) -> bool:
        """
        Mark notification as read.
        
        Args:
            notification_id: Notification UUID
            user_id: User ID
            
        Returns:
            True if updated, False if not found
        """
        async with self._lock:
            try:
                notification = self._notification_index.get(notification_id)
                
                if not notification or notification.user_id != user_id:
                    return False
                
                notification.status = NotificationStatus.READ
                notification.read_at = datetime.utcnow()
                
                self.logger.info(f"Marked notification as read: {notification_id}")
                return True
                
            except Exception as e:
                self.logger.error(f"Error marking notification as read: {e}")
                raise NotificationDatabaseError(
                    "Failed to mark notification as read",
                    error_details=str(e)
                )
    
    async def mark_all_as_read(self, user_id: str) -> int:
        """
        Mark all notifications as read for a user.
        
        Args:
            user_id: User ID
            
        Returns:
            Number of notifications marked as read
        """
        async with self._lock:
            try:
                notifications = self._storage.get(user_id, [])
                count = 0
                
                for notification in notifications:
                    if notification.status != NotificationStatus.READ:
                        notification.status = NotificationStatus.READ
                        notification.read_at = datetime.utcnow()
                        count += 1
                
                self.logger.info(f"Marked {count} notifications as read for user {user_id}")
                return count
                
            except Exception as e:
                self.logger.error(f"Error marking all notifications as read: {e}")
                raise NotificationDatabaseError(
                    "Failed to mark all notifications as read",
                    error_details=str(e)
                )
    
    async def delete(self, notification_id: UUID, user_id: str) -> bool:
        """
        Delete a notification.
        
        Args:
            notification_id: Notification UUID
            user_id: User ID
            
        Returns:
            True if deleted, False if not found
        """
        async with self._lock:
            try:
                notification = self._notification_index.get(notification_id)
                
                if not notification or notification.user_id != user_id:
                    return False
                
                self._storage[user_id].remove(notification)
                del self._notification_index[notification_id]
                
                self.logger.info(f"Deleted notification: {notification_id}")
                return True
                
            except Exception as e:
                self.logger.error(f"Error deleting notification: {e}")
                raise NotificationDatabaseError(
                    "Failed to delete notification",
                    error_details=str(e)
                )
    
    async def delete_old_notifications(self, days: int = 30) -> int:
        """
        Delete notifications older than specified days.
        
        Args:
            days: Number of days to keep
            
        Returns:
            Number of deleted notifications
        """
        async with self._lock:
            try:
                from datetime import timedelta
                cutoff_date = datetime.utcnow() - timedelta(days=days)
                count = 0
                
                for user_id in list(self._storage.keys()):
                    notifications = self._storage[user_id]
                    old_notifications = [
                        n for n in notifications
                        if n.payload.timestamp < cutoff_date
                    ]
                    
                    for notification in old_notifications:
                        notifications.remove(notification)
                        del self._notification_index[notification.payload.notification_id]
                        count += 1
                
                self.logger.info(f"Deleted {count} old notifications (older than {days} days)")
                return count
                
            except Exception as e:
                self.logger.error(f"Error deleting old notifications: {e}")
                raise NotificationDatabaseError(
                    "Failed to delete old notifications",
                    error_details=str(e)
                )
    
    async def get_statistics(self) -> Dict:
        """
        Get repository statistics.
        
        Returns:
            Dictionary with statistics
        """
        async with self._lock:
            total_users = len(self._storage)
            total_notifications = sum(len(notifs) for notifs in self._storage.values())
            
            status_counts = {}
            for notifications in self._storage.values():
                for notif in notifications:
                    status = notif.status.value
                    status_counts[status] = status_counts.get(status, 0) + 1
            
            return {
                "total_users": total_users,
                "total_notifications": total_notifications,
                "status_breakdown": status_counts
            }


# Global repository instance
_notification_repository: Optional[NotificationRepository] = None


def get_notification_repository() -> NotificationRepository:
    """Get the global notification repository instance."""
    global _notification_repository
    if _notification_repository is None:
        _notification_repository = NotificationRepository()
    return _notification_repository
