"""
Kafka Utility Functions

Helper functions for common Kafka operations, testing, and health checks.
"""

from datetime import datetime
from typing import Tuple, Optional
from uuid import uuid4

from confluent_kafka.admin import AdminClient

from app.kafka.models import ChatMessage, MessageType
from app.kafka.exceptions import KafkaSerializationError, KafkaConnectionError
from app.logging_config import logger


def create_chat_message(
    user_id: str,
    username: str,
    content: str,
    message_type: str = "chat"
) -> ChatMessage:
    """
    Factory function to create a ChatMessage with auto-generated UUID and timestamp.
    
    Args:
        user_id: User ID
        username: Username
        content: Message content
        message_type: Type of message (default: 'chat')
        
    Returns:
        ChatMessage instance
        
    Example:
        >>> msg = create_chat_message("user123", "john_doe", "Hello!")
        >>> print(msg.message_id)
        UUID('...')
    """
    return ChatMessage(
        message_id=uuid4(),
        user_id=user_id,
        username=username,
        content=content,
        timestamp=datetime.utcnow(),
        message_type=MessageType(message_type)
    )


def validate_message(message: dict) -> Tuple[bool, Optional[str]]:
    """
    Validate raw message dictionary before deserialization.
    
    Args:
        message: Dictionary to validate
        
    Returns:
        Tuple of (is_valid, error_message)
        
    Example:
        >>> valid, error = validate_message({"user_id": "123", "username": "john", "content": "Hi"})
        >>> print(valid)
        True
    """
    required_fields = ["user_id", "username", "content"]
    
    for field in required_fields:
        if field not in message:
            return False, f"Missing required field: {field}"
    
    # Validate field types
    if not isinstance(message["user_id"], str):
        return False, "user_id must be a string"
    
    if not isinstance(message["username"], str):
        return False, "username must be a string"
    
    if not isinstance(message["content"], str):
        return False, "content must be a string"
    
    # Validate content length
    if len(message["content"]) == 0:
        return False, "content cannot be empty"
    
    if len(message["content"]) > 5000:
        return False, "content exceeds maximum length of 5000 characters"
    
    return True, None


def serialize_message(message: ChatMessage) -> bytes:
    """
    Convert ChatMessage to JSON bytes for Kafka.
    
    Args:
        message: ChatMessage to serialize
        
    Returns:
        JSON bytes
        
    Raises:
        KafkaSerializationError: If serialization fails
        
    Example:
        >>> msg = create_chat_message("user123", "john", "Hello")
        >>> data = serialize_message(msg)
        >>> print(type(data))
        <class 'bytes'>
    """
    try:
        json_str = message.to_json()
        return json_str.encode('utf-8')
    except Exception as e:
        logger.error(f"Failed to serialize message: {e}")
        raise KafkaSerializationError(
            "Failed to serialize ChatMessage to bytes",
            error_details=str(e)
        )


def deserialize_message(data: bytes) -> ChatMessage:
    """
    Parse JSON bytes to ChatMessage.
    
    Args:
        data: JSON bytes to deserialize
        
    Returns:
        ChatMessage instance
        
    Raises:
        KafkaSerializationError: If deserialization fails
        
    Example:
        >>> data = b'{"user_id": "123", "username": "john", "content": "Hi", "message_type": "chat"}'
        >>> msg = deserialize_message(data)
        >>> print(msg.user_id)
        '123'
    """
    try:
        json_str = data.decode('utf-8')
        return ChatMessage.from_json(json_str)
    except Exception as e:
        logger.error(f"Failed to deserialize message: {e}")
        raise KafkaSerializationError(
            "Failed to deserialize bytes to ChatMessage",
            error_details=str(e)
        )


def check_kafka_connection(bootstrap_servers: str, timeout: int = 5) -> Tuple[bool, Optional[str]]:
    """
    Test connectivity to Kafka broker.
    
    Args:
        bootstrap_servers: Kafka broker URL
        timeout: Connection timeout in seconds
        
    Returns:
        Tuple of (is_connected, error_message)
        
    Example:
        >>> connected, error = check_kafka_connection("localhost:9092")
        >>> if connected:
        ...     print("Kafka is reachable")
    """
    try:
        admin_client = AdminClient({
            'bootstrap.servers': bootstrap_servers,
            'socket.timeout.ms': timeout * 1000
        })
        
        # Try to get cluster metadata
        metadata = admin_client.list_topics(timeout=timeout)
        
        if metadata:
            logger.info(f"Successfully connected to Kafka broker: {bootstrap_servers}")
            return True, None
        else:
            error_msg = "No metadata received from broker"
            logger.warning(error_msg)
            return False, error_msg
            
    except Exception as e:
        error_msg = f"Failed to connect to Kafka: {str(e)}"
        logger.error(error_msg)
        return False, error_msg


def get_kafka_metadata(bootstrap_servers: str, timeout: int = 5) -> dict:
    """
    Retrieve broker metadata (topics, partitions).
    
    Args:
        bootstrap_servers: Kafka broker URL
        timeout: Request timeout in seconds
        
    Returns:
        Dictionary containing metadata information
        
    Raises:
        KafkaConnectionError: If unable to retrieve metadata
        
    Example:
        >>> metadata = get_kafka_metadata("localhost:9092")
        >>> print(metadata["topics"])
        ['topic1', 'topic2']
    """
    try:
        admin_client = AdminClient({
            'bootstrap.servers': bootstrap_servers,
            'socket.timeout.ms': timeout * 1000
        })
        
        metadata = admin_client.list_topics(timeout=timeout)
        
        topics_info = {}
        for topic_name, topic_metadata in metadata.topics.items():
            topics_info[topic_name] = {
                'partitions': len(topic_metadata.partitions),
                'error': str(topic_metadata.error) if topic_metadata.error else None
            }
        
        result = {
            'broker_id': metadata.orig_broker_id,
            'broker_name': metadata.orig_broker_name,
            'topics': list(metadata.topics.keys()),
            'topics_info': topics_info
        }
        
        logger.info(f"Retrieved metadata for {len(metadata.topics)} topics")
        return result
        
    except Exception as e:
        error_msg = f"Failed to retrieve Kafka metadata: {str(e)}"
        logger.error(error_msg)
        raise KafkaConnectionError(
            "Failed to retrieve broker metadata",
            broker_url=bootstrap_servers,
            error_details=str(e)
        )


def create_test_message() -> ChatMessage:
    """
    Generate a sample ChatMessage for testing.
    
    Returns:
        ChatMessage instance with test data
        
    Example:
        >>> msg = create_test_message()
        >>> print(msg.content)
        'This is a test message'
    """
    return create_chat_message(
        user_id="test_user_123",
        username="test_user",
        content="This is a test message",
        message_type="chat"
    )


def mock_kafka_callback(message: ChatMessage) -> None:
    """
    No-op callback for testing consumer.
    
    Args:
        message: ChatMessage received
        
    Example:
        >>> msg = create_test_message()
        >>> mock_kafka_callback(msg)  # Does nothing, just logs
    """
    logger.debug(f"Mock callback received message: {message.message_id}")
