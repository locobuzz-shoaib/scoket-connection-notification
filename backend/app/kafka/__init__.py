"""
Kafka Integration Module

This module provides Kafka producer and consumer functionality for the WebSocket-Kafka service.
It enables asynchronous message production and consumption with FastAPI integration.

Main Components:
- KafkaProducer: Singleton producer for sending messages to Kafka topics
- KafkaConsumer: Background consumer for processing messages from Kafka topics
- ChatMessage: Pydantic model for chat message serialization
- Custom exceptions for error handling

Usage:
    from app.kafka import KafkaProducer, KafkaConsumer, ChatMessage
    
    # Producer
    producer = KafkaProducer.get_instance()
    await producer.send_message(message)
    
    # Consumer
    consumer = KafkaConsumer(callback=handle_message)
    await consumer.start_consuming()
"""

from app.kafka.producer import KafkaProducer
from app.kafka.consumer import KafkaConsumer
from app.kafka.models import ChatMessage, KafkaMessage
from app.kafka.exceptions import (
    KafkaException,
    KafkaConnectionError,
    KafkaProducerError,
    KafkaConsumerError,
    KafkaSerializationError,
)

__all__ = [
    "KafkaProducer",
    "KafkaConsumer",
    "ChatMessage",
    "KafkaMessage",
    "KafkaException",
    "KafkaConnectionError",
    "KafkaProducerError",
    "KafkaConsumerError",
    "KafkaSerializationError",
]
