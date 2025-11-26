"""
Kafka Producer

Singleton Kafka producer for thread-safe message production.
"""

import threading
from typing import Optional

from confluent_kafka import Producer, KafkaException

from app.config import settings
from app.logging_config import logger
from app.kafka.models import ChatMessage
from app.kafka.exceptions import KafkaConnectionError, KafkaProducerError


class KafkaProducer:
    """
    Singleton Kafka producer for sending messages to Kafka topics.
    
    This class implements the singleton pattern to ensure only one producer
    instance exists throughout the application lifecycle.
    """
    
    _instance: Optional["KafkaProducer"] = None
    _lock: threading.Lock = threading.Lock()
    
    def __init__(self):
        """Initialize the Kafka producer."""
        if KafkaProducer._instance is not None:
            raise RuntimeError("Use get_instance() to get the singleton instance")
        
        self.settings = settings
        self.producer: Optional[Producer] = None
        self.connected: bool = False
        self.logger = logger
        
        # Get producer configuration from centralized Settings
        self.config = self.settings.get_producer_config()
    
    @classmethod
    def get_instance(cls) -> "KafkaProducer":
        """
        Get the singleton instance of KafkaProducer.
        
        Returns:
            KafkaProducer instance
        """
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance
    
    def connect(self, max_retries: int = 3, initial_delay: float = 1.0) -> None:
        """
        Establish connection to Kafka broker with retry logic.
        
        Args:
            max_retries: Maximum number of connection attempts
            initial_delay: Initial delay between retries in seconds
        
        Raises:
            KafkaConnectionError: If all connection attempts fail
        """
        last_exception = None
        delay = initial_delay
        
        for attempt in range(1, max_retries + 1):
            try:
                self.logger.info(
                    f"Connecting to Kafka broker: {self.settings.kafka_bootstrap_servers} "
                    f"(attempt {attempt}/{max_retries})"
                )
                self.producer = Producer(self.config)
                self.connected = True
                self.logger.info("Kafka producer connected successfully")
                return  # Success, exit
                
            except KafkaException as e:
                last_exception = e
                self.connected = False
                self.logger.warning(
                    f"Failed to connect Kafka producer (attempt {attempt}/{max_retries}): {e}"
                )
                
            except Exception as e:
                last_exception = e
                self.connected = False
                self.logger.warning(
                    f"Unexpected error connecting Kafka producer (attempt {attempt}/{max_retries}): {e}"
                )
            
            # If not the last attempt, sleep with exponential backoff
            if attempt < max_retries:
                self.logger.info(f"Retrying in {delay} seconds...")
                import time
                time.sleep(delay)
                delay *= 2  # Exponential backoff
        
        # All retries exhausted
        self.logger.error(f"Failed to connect Kafka producer after {max_retries} attempts")
        raise KafkaConnectionError(
            broker_url=self.settings.kafka_bootstrap_servers,
            error_details=str(last_exception) if last_exception else "Unknown error"
        )
    
    def _delivery_callback(self, err, msg):
        """
        Callback for message delivery reports.
        
        Args:
            err: Delivery error if any
            msg: Message that was delivered
        """
        if err is not None:
            self.logger.error(f"Message delivery failed: {err}")
        else:
            self.logger.debug(
                f"Message delivered to {msg.topic()} "
                f"[partition {msg.partition()}] at offset {msg.offset()}"
            )
    
    async def send_message(
        self,
        message: ChatMessage,
        topic: Optional[str] = None
    ) -> None:
        """
        Send a message to Kafka topic.
        
        Args:
            message: ChatMessage to send
            topic: Topic to send to (default: from settings)
            
        Raises:
            KafkaProducerError: If message production fails
        """
        if not self.connected or self.producer is None:
            raise KafkaProducerError(
                "Producer not connected",
                topic=topic or self.settings.kafka_topic
            )
        
        target_topic = topic or self.settings.kafka_topic
        
        try:
            # Serialize message to JSON
            message_json = message.to_json()
            
            # Produce message
            self.producer.produce(
                topic=target_topic,
                value=message_json.encode('utf-8'),
                key=message.user_id.encode('utf-8'),
                callback=self._delivery_callback
            )
            
            # Trigger delivery reports
            self.producer.poll(0)
            
            self.logger.info(
                f"Message sent to topic '{target_topic}': "
                f"message_id={message.message_id}, user_id={message.user_id}"
            )
            
        except KafkaException as e:
            self.logger.error(f"Kafka error producing message: {e}")
            raise KafkaProducerError(
                "Failed to produce message to Kafka",
                topic=target_topic,
                error_details=str(e)
            )
        except Exception as e:
            self.logger.error(f"Unexpected error producing message: {e}")
            raise KafkaProducerError(
                "Unexpected error during message production",
                topic=target_topic,
                error_details=str(e)
            )
    
    def flush(self, timeout: int = 10) -> None:
        """
        Flush pending messages.
        
        Args:
            timeout: Timeout in seconds
        """
        if self.producer is not None:
            try:
                self.logger.info(f"Flushing producer with {timeout}s timeout")
                remaining = self.producer.flush(timeout)
                if remaining > 0:
                    self.logger.warning(f"{remaining} messages were not delivered in time")
                else:
                    self.logger.info("All messages flushed successfully")
            except Exception as e:
                self.logger.error(f"Error flushing producer: {e}")
    
    def close(self) -> None:
        """Gracefully close the producer and flush remaining messages."""
        if self.producer is not None:
            try:
                self.logger.info("Closing Kafka producer")
                self.flush()
                self.producer = None
                self.connected = False
                self.logger.info("Kafka producer closed successfully")
            except Exception as e:
                self.logger.error(f"Error closing producer: {e}")
    
    def is_healthy(self) -> bool:
        """
        Check if producer is healthy and connected.
        
        Returns:
            True if producer is connected and healthy
        """
        return self.connected and self.producer is not None
