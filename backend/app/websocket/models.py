"""
WebSocket Message Models

Pydantic models for WebSocket message validation and serialization.
"""

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from app.kafka.models import ChatMessage, MessageType


class WebSocketMessage(BaseModel):
    """
    Model for client-to-server WebSocket messages.
    
    Attributes:
        user_id: ID of the user sending the message
        username: Username of the sender
        content: Message content
        message_type: Type of message (default: 'chat')
    """
    user_id: str = Field(..., min_length=1, max_length=100, description="User ID")
    username: str = Field(..., min_length=1, max_length=50, description="Username")
    content: str = Field(..., min_length=1, max_length=5000, description="Message content")
    message_type: str = Field(default="chat", description="Type of message")
    
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "user_id": "user123",
                    "username": "John Doe",
                    "content": "Hello, everyone!",
                    "message_type": "chat"
                }
            ]
        }
    }
    
    @field_validator("username")
    @classmethod
    def validate_username(cls, v: str) -> str:
        """
        Validate username format.
        
        Allows alphanumeric characters, underscores, hyphens, periods, and spaces.
        """
        # Remove allowed special characters to check if rest is alphanumeric
        cleaned = v.replace("_", "").replace("-", "").replace(".", "").replace(" ", "")
        if not cleaned.isalnum():
            raise ValueError(
                "Username must contain only alphanumeric characters, "
                "underscores, hyphens, periods, and spaces"
            )
        # Ensure username doesn't start or end with whitespace
        if v != v.strip():
            raise ValueError("Username cannot start or end with whitespace")
        return v
    
    @field_validator("content")
    @classmethod
    def validate_content(cls, v: str) -> str:
        """Validate content is not empty or whitespace only."""
        if not v.strip():
            raise ValueError("Content cannot be empty or whitespace only")
        return v
    
    @field_validator("message_type")
    @classmethod
    def validate_message_type(cls, v: str) -> str:
        """Validate message type is valid."""
        allowed_types = ["chat", "notification", "system"]
        if v not in allowed_types:
            raise ValueError(f"message_type must be one of {allowed_types}")
        return v
    
    def to_chat_message(self) -> ChatMessage:
        """
        Convert WebSocketMessage to ChatMessage for Kafka publishing.
        
        Returns:
            ChatMessage instance ready for Kafka
        """
        return ChatMessage(
            user_id=self.user_id,
            username=self.username,
            content=self.content,
            message_type=MessageType(self.message_type)
        )


class WebSocketResponse(BaseModel):
    """
    Model for server-to-client WebSocket messages.
    
    Attributes:
        message_id: Unique identifier for the message
        user_id: ID of the user who sent the message
        username: Username of the sender
        content: Message content
        timestamp: When the message was created
        message_type: Type of message
    """
    message_id: str = Field(..., description="Unique message identifier")
    user_id: str = Field(..., description="User ID")
    username: str = Field(..., description="Username")
    content: str = Field(..., description="Message content")
    timestamp: str = Field(..., description="Message timestamp (ISO format)")
    message_type: str = Field(..., description="Type of message")
    
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "message_id": "123e4567-e89b-12d3-a456-426614174000",
                    "user_id": "user123",
                    "username": "John Doe",
                    "content": "Hello, everyone!",
                    "timestamp": "2025-11-26T17:30:00.123456",
                    "message_type": "chat"
                }
            ]
        }
    }
    
    @classmethod
    def from_chat_message(cls, message: ChatMessage) -> "WebSocketResponse":
        """
        Create WebSocketResponse from ChatMessage.
        
        Args:
            message: ChatMessage from Kafka
            
        Returns:
            WebSocketResponse instance
        """
        return cls(
            message_id=str(message.message_id),
            user_id=message.user_id,
            username=message.username,
            content=message.content,
            timestamp=message.timestamp.isoformat(),
            message_type=message.message_type.value
        )
