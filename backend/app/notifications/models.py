"""
Notification Models

Pydantic models for notification system.
"""

import json
from datetime import datetime
from enum import Enum
from typing import Optional, List, Dict, Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator


class NotificationType(str, Enum):
    """Notification type enumeration."""
    INFO = "info"
    SUCCESS = "success"
    WARNING = "warning"
    ERROR = "error"
    ALERT = "alert"
    SYSTEM = "system"


class NotificationPriority(str, Enum):
    """Notification priority levels."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    URGENT = "urgent"


class NotificationStatus(str, Enum):
    """Notification delivery status."""
    PENDING = "pending"
    SENT = "sent"
    DELIVERED = "delivered"
    READ = "read"
    FAILED = "failed"


class NotificationPayload(BaseModel):
    """
    Base notification payload model.
    
    Attributes:
        notification_id: Unique identifier for the notification
        title: Notification title
        message: Notification content/body
        notification_type: Type of notification
        priority: Priority level
        source_service: Service that created the notification
        metadata: Additional metadata as key-value pairs
        timestamp: When the notification was created
        expires_at: Optional expiration timestamp
        action_url: Optional URL for notification action
    """
    notification_id: UUID = Field(default_factory=uuid4, description="Unique notification ID")
    title: str = Field(..., min_length=1, max_length=200, description="Notification title")
    message: str = Field(..., min_length=1, max_length=2000, description="Notification message")
    notification_type: NotificationType = Field(default=NotificationType.INFO, description="Notification type")
    priority: NotificationPriority = Field(default=NotificationPriority.MEDIUM, description="Priority level")
    source_service: str = Field(..., min_length=1, max_length=100, description="Source service name")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Additional metadata")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Creation timestamp")
    expires_at: Optional[datetime] = Field(default=None, description="Expiration timestamp")
    action_url: Optional[str] = Field(default=None, max_length=500, description="Action URL")
    
    @field_validator("title")
    @classmethod
    def validate_title(cls, v: str) -> str:
        """Validate title is not empty."""
        if not v.strip():
            raise ValueError("Title cannot be empty or whitespace only")
        return v.strip()
    
    @field_validator("message")
    @classmethod
    def validate_message(cls, v: str) -> str:
        """Validate message is not empty."""
        if not v.strip():
            raise ValueError("Message cannot be empty or whitespace only")
        return v.strip()
    
    def to_json(self) -> str:
        """Serialize to JSON."""
        return self.model_dump_json()
    
    @classmethod
    def from_json(cls, json_str: str) -> "NotificationPayload":
        """Deserialize from JSON."""
        return cls.model_validate_json(json_str)
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return self.model_dump(mode="python")


class UserNotification(BaseModel):
    """
    User-specific notification targeting a single user.
    
    Attributes:
        user_id: Target user ID
        payload: Notification payload
        status: Delivery status
        delivered_at: When the notification was delivered
        read_at: When the notification was read
        retry_count: Number of delivery retry attempts
    """
    user_id: str = Field(..., min_length=1, max_length=100, description="Target user ID")
    payload: NotificationPayload = Field(..., description="Notification payload")
    status: NotificationStatus = Field(default=NotificationStatus.PENDING, description="Delivery status")
    delivered_at: Optional[datetime] = Field(default=None, description="Delivery timestamp")
    read_at: Optional[datetime] = Field(default=None, description="Read timestamp")
    retry_count: int = Field(default=0, ge=0, description="Retry attempt count")
    
    def get_topic_name(self) -> str:
        """Get Kafka topic name for this user notification."""
        return f"notifications.user.{self.user_id}"
    
    def to_json(self) -> str:
        """Serialize to JSON."""
        return self.model_dump_json()
    
    @classmethod
    def from_json(cls, json_str: str) -> "UserNotification":
        """Deserialize from JSON."""
        return cls.model_validate_json(json_str)
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return self.model_dump(mode="python")


class GroupNotification(BaseModel):
    """
    Group notification targeting multiple users.
    
    Attributes:
        group_id: Unique group identifier
        user_ids: List of target user IDs
        payload: Notification payload
        status: Overall delivery status
        delivery_statuses: Per-user delivery status tracking
        created_at: When the group notification was created
    """
    group_id: str = Field(..., min_length=1, max_length=100, description="Group identifier")
    user_ids: List[str] = Field(..., min_items=1, description="Target user IDs")
    payload: NotificationPayload = Field(..., description="Notification payload")
    status: NotificationStatus = Field(default=NotificationStatus.PENDING, description="Overall status")
    delivery_statuses: Dict[str, NotificationStatus] = Field(
        default_factory=dict, 
        description="Per-user delivery status"
    )
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Creation timestamp")
    
    @field_validator("user_ids")
    @classmethod
    def validate_user_ids(cls, v: List[str]) -> List[str]:
        """Validate user IDs are unique and not empty."""
        if not v:
            raise ValueError("User IDs list cannot be empty")
        
        unique_ids = list(set(v))
        if len(unique_ids) != len(v):
            raise ValueError("User IDs must be unique")
        
        return v
    
    def get_topic_name(self) -> str:
        """Get Kafka topic name for this group notification."""
        return f"notifications.group.{self.group_id}"
    
    def to_individual_notifications(self) -> List[UserNotification]:
        """Convert group notification to individual user notifications."""
        return [
            UserNotification(
                user_id=user_id,
                payload=self.payload,
                status=NotificationStatus.PENDING
            )
            for user_id in self.user_ids
        ]
    
    def to_json(self) -> str:
        """Serialize to JSON."""
        return self.model_dump_json()
    
    @classmethod
    def from_json(cls, json_str: str) -> "GroupNotification":
        """Deserialize from JSON."""
        return cls.model_validate_json(json_str)
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return self.model_dump(mode="python")


class Notification(BaseModel):
    """
    Generic notification wrapper supporting both user and group notifications.
    
    This is the main model used for API interactions.
    """
    notification_id: UUID = Field(default_factory=uuid4, description="Unique ID")
    target_type: str = Field(..., description="Target type: 'user' or 'group'")
    target_id: str = Field(..., description="User ID or Group ID")
    target_user_ids: Optional[List[str]] = Field(default=None, description="For group: list of user IDs")
    payload: NotificationPayload = Field(..., description="Notification payload")
    status: NotificationStatus = Field(default=NotificationStatus.PENDING, description="Status")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Creation time")
    
    @field_validator("target_type")
    @classmethod
    def validate_target_type(cls, v: str) -> str:
        """Validate target type."""
        if v not in ["user", "group"]:
            raise ValueError("target_type must be 'user' or 'group'")
        return v
    
    def to_json(self) -> str:
        """Serialize to JSON."""
        return self.model_dump_json()
    
    @classmethod
    def from_json(cls, json_str: str) -> "Notification":
        """Deserialize from JSON."""
        return cls.model_validate_json(json_str)
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return self.model_dump(mode="python")
