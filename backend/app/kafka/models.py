"""
Kafka Message Models

Pydantic models for message serialization and deserialization.
"""

import json
from datetime import datetime
from enum import Enum
from typing import Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator

from app.kafka.exceptions import KafkaSerializationError


class MessageType(str, Enum):
    """Enumeration of message types."""
    CHAT = "chat"
    NOTIFICATION = "notification"
    SYSTEM = "system"


class ChatMessage(BaseModel):
    """
    Main message model for chat messages.
    
    Attributes:
        message_id: Unique identifier for the message
        user_id: ID of the user who sent the message
        username: Username of the sender
        content: Message content
        timestamp: When the message was created
        message_type: Type of message (chat, notification, system)
    """
    message_id: UUID = Field(default_factory=uuid4, description="Unique message identifier")
    user_id: str = Field(..., min_length=1, max_length=100, description="User ID")
    username: str = Field(..., min_length=1, max_length=50, description="Username")
    content: str = Field(..., min_length=1, max_length=5000, description="Message content")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Message timestamp")
    message_type: MessageType = Field(default=MessageType.CHAT, description="Type of message")
    
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "message_id": "123e4567-e89b-12d3-a456-426614174000",
                    "user_id": "user123",
                    "username": "John Doe",
                    "content": "Hello, world!",
                    "timestamp": "2025-11-26T17:30:00Z",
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
        This accommodates common username formats and display names.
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
    
    def to_json(self) -> str:
        """
        Serialize message to JSON string for Kafka.
        
        Returns:
            JSON string representation of the message
            
        Raises:
            KafkaSerializationError: If serialization fails
        """
        try:
            return self.model_dump_json()
        except Exception as e:
            raise KafkaSerializationError(
                "Failed to serialize ChatMessage to JSON",
                error_details=str(e)
            )
    
    @classmethod
    def from_json(cls, json_str: str) -> "ChatMessage":
        """
        Deserialize message from JSON string.
        
        Args:
            json_str: JSON string to deserialize
            
        Returns:
            ChatMessage instance
            
        Raises:
            KafkaSerializationError: If deserialization fails
        """
        try:
            return cls.model_validate_json(json_str)
        except Exception as e:
            raise KafkaSerializationError(
                "Failed to deserialize JSON to ChatMessage",
                error_details=str(e)
            )
    
    def to_dict(self) -> dict:
        """
        Convert message to dictionary.
        
        Returns:
            Dictionary representation of the message
        """
        return self.model_dump(mode="python")


class KafkaMessage(BaseModel):
    """
    Wrapper model for Kafka messages with metadata.
    
    Attributes:
        key: Optional message key for partitioning
        value: The actual message payload
        headers: Optional message headers
    """
    key: Optional[str] = Field(default=None, description="Message key for partitioning")
    value: ChatMessage = Field(..., description="Message payload")
    headers: Optional[dict] = Field(default=None, description="Message headers")
    
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "key": "user123",
                    "value": {
                        "message_id": "123e4567-e89b-12d3-a456-426614174000",
                        "user_id": "user123",
                        "username": "john_doe",
                        "content": "Hello, world!",
                        "timestamp": "2025-11-26T17:30:00Z",
                        "message_type": "chat"
                    },
                    "headers": {
                        "source": "websocket-service",
                        "version": "1.0"
                    }
                }
            ]
        }
    }
    
    def to_json(self) -> str:
        """
        Serialize wrapper message to JSON string.
        
        Returns:
            JSON string representation
            
        Raises:
            KafkaSerializationError: If serialization fails
        """
        try:
            return self.model_dump_json()
        except Exception as e:
            raise KafkaSerializationError(
                "Failed to serialize KafkaMessage to JSON",
                error_details=str(e)
            )
    
    @classmethod
    def from_json(cls, json_str: str) -> "KafkaMessage":
        """
        Deserialize wrapper message from JSON string.
        
        Args:
            json_str: JSON string to deserialize
            
        Returns:
            KafkaMessage instance
            
        Raises:
            KafkaSerializationError: If deserialization fails
        """
        try:
            return cls.model_validate_json(json_str)
        except Exception as e:
            raise KafkaSerializationError(
                "Failed to deserialize JSON to KafkaMessage",
                error_details=str(e)
            )
    
    def to_dict(self) -> dict:
        """
        Convert wrapper message to dictionary.
        
        Returns:
            Dictionary representation
        """
        return self.model_dump(mode="python")
