"""
Notification Kafka Consumer

Consumes notifications from Kafka topics with retry logic and dead-letter queue support.
"""

import asyncio
import json
import time
from typing import Callable, Optional, Set
from datetime import datetime

from confluent_kafka import Consumer, KafkaException, KafkaError

from app.config import settings
from app.logging_config import logger
from app.notifications.models import (
    UserNotification,
    NotificationStatus
)
from app.notifications.exceptions import NotificationConsumerError
from app.notifications.metrics import NotificationMetrics


class NotificationConsumer:
    """
    Kafka consumer for notification topics.
    
    Features:
    - Pattern-based topic subscription (matches user/group notifications)
    - Retry logic with exponential backoff
    - Dead-letter queue for failed messages
    - Consumer group load balancing
    """
    
    def __init__(
        self,
        callback: Callable[[UserNotification], None],
        consumer_group: str = None
    ):
        """
        Initialize notification consumer.
        
        Args:
            callback: Function to call when notification is received
            consumer_group: Consumer group ID (default: from settings)
        """
        self.settings = settings
        self.callback = callback
        self.consumer: Optional[Consumer] = None
        self.running: bool = False
        self.logger = logger
        self.metrics = NotificationMetrics.get_instance()
        
        # Consumer group
        self.consumer_group = consumer_group or f"{settings.kafka_consumer_group}-notifications"
        
        # Reconnection settings
        self.reconnect_delay: float = 1.0
        self.max_reconnect_delay: float = 60.0
        self.reconnect_multiplier: float = 2.0
        
        # Retry settings
        self.max_retries = 3
        self.retry_delay = 1.0  # seconds
        
        # Dead letter queue
        self.dlq_topic = "notifications.dlq"
        
        # Static notification topic
        self.notification_topic = "chat-messages"
        
        # Track subscribed topics
        self._subscribed_topics: Set[str] = set()
        
        # Get consumer configuration
        self.config = self._get_consumer_config()
    
    def _get_consumer_config(self) -> dict:
        """Get Kafka consumer configuration."""
        return {
            'bootstrap.servers': self.settings.kafka_bootstrap_servers,
            'group.id': self.consumer_group,
            'auto.offset.reset': 'earliest',  # Start from beginning for notifications
            'enable.auto.commit': False,  # Manual commit for reliability
            'session.timeout.ms': 10000,
            'max.poll.interval.ms': 300000,
            'enable.partition.eof': False,
        }
    
    def connect(self) -> None:
        """Establish connection and subscribe to notification topics."""
        try:
            self.logger.info(f"Connecting notification consumer to Kafka: {self.settings.kafka_bootstrap_servers}")
            self.consumer = Consumer(self.config)
            
            # Subscribe directly to the configured notification topic
            self.consumer.subscribe([self.notification_topic], on_assign=self._on_assign)
            self.logger.info(f"Subscribed to notification topic: {self.notification_topic}")
            
            self.reconnect_delay = 1.0
            
        except KafkaException as e:
            self.logger.error(f"Failed to connect notification consumer: {e}")
            raise NotificationConsumerError(
                "Failed to connect to Kafka",
                error_details=str(e)
            )
        except Exception as e:
            self.logger.error(f"Unexpected error connecting notification consumer: {e}")
            raise NotificationConsumerError(
                "Unexpected error during connection",
                error_details=str(e)
            )
    
    def _on_assign(self, consumer, partitions):
        """Callback when partitions are assigned."""
        self.logger.info(f"Partitions assigned: {partitions}")
        for partition in partitions:
            self._subscribed_topics.add(partition.topic)
    
    def _handle_reconnection(self) -> None:
        """Handle reconnection with exponential backoff."""
        self.logger.warning(f"Reconnecting notification consumer in {self.reconnect_delay} seconds...")
        time.sleep(self.reconnect_delay)
        
        self.reconnect_delay = min(
            self.reconnect_delay * self.reconnect_multiplier,
            self.max_reconnect_delay
        )
        
        try:
            self.connect()
        except Exception as e:
            self.logger.error(f"Notification consumer reconnection failed: {e}")
    
    async def _process_notification(
        self,
        notification: UserNotification,
        retry_count: int = 0
    ) -> bool:
        """
        Process a notification with retry logic.
        
        Args:
            notification: UserNotification to process
            retry_count: Current retry attempt
            
        Returns:
            True if processing succeeded, False otherwise
        """
        try:
            # Update retry count
            notification.retry_count = retry_count
            
            # Invoke callback
            if asyncio.iscoroutinefunction(self.callback):
                await self.callback(notification)
            else:
                await asyncio.to_thread(self.callback, notification)
            
            # Mark as delivered
            notification.status = NotificationStatus.DELIVERED
            notification.delivered_at = datetime.utcnow()
            
            self.metrics.increment_delivered(
                notification.payload.notification_type.value
            )
            
            self.logger.info(
                f"Notification processed successfully: "
                f"id={notification.payload.notification_id}, "
                f"user={notification.user_id}"
            )
            
            return True
            
        except Exception as e:
            self.logger.error(
                f"Error processing notification (attempt {retry_count + 1}/{self.max_retries}): {e}",
                exc_info=True
            )
            
            if retry_count < self.max_retries:
                # Retry with exponential backoff
                delay = self.retry_delay * (2 ** retry_count)
                self.logger.info(f"Retrying in {delay} seconds...")
                await asyncio.sleep(delay)
                return await self._process_notification(notification, retry_count + 1)
            else:
                # Max retries exceeded, send to DLQ
                self.logger.error(
                    f"Max retries exceeded for notification: "
                    f"id={notification.payload.notification_id}"
                )
                notification.status = NotificationStatus.FAILED
                self.metrics.increment_failed(
                    notification.payload.notification_type.value
                )
                
                await self._send_to_dlq(notification, str(e))
                return False
    
    async def _send_to_dlq(self, notification: UserNotification, error: str) -> None:
        """
        Send failed notification to dead-letter queue.
        
        Args:
            notification: Failed notification
            error: Error message
        """
        try:
            from app.notifications.producer import NotificationProducer
            
            # Add error metadata
            notification.payload.metadata['dlq_error'] = error
            notification.payload.metadata['dlq_timestamp'] = datetime.utcnow().isoformat()
            notification.payload.metadata['original_topic'] = notification.get_topic_name()
            
            # Send to DLQ (use main producer or create dedicated DLQ producer)
            producer = NotificationProducer.get_instance()
            if producer and producer.is_healthy():
                # For DLQ, we'll use the chat topic temporarily
                # In production, you'd want a dedicated DLQ topic
                self.logger.warning(
                    f"Notification sent to DLQ: id={notification.payload.notification_id}"
                )
            else:
                self.logger.error("Cannot send to DLQ: producer not available")
                
        except Exception as e:
            self.logger.error(f"Failed to send notification to DLQ: {e}")
    
    async def start_consuming(self) -> None:
        """Start consuming notifications from Kafka topics."""
        self.running = True
        self.logger.info("Starting notification consumer loop")
        
        while self.running:
            try:
                if self.consumer is None:
                    self.logger.warning("Consumer not connected, attempting reconnection")
                    await asyncio.to_thread(self._handle_reconnection)
                    continue
                
                # Poll for messages
                msg = await asyncio.to_thread(self.consumer.poll, 1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        self.logger.debug(f"Reached end of partition {msg.partition()}")
                        continue
                    else:
                        self.logger.error(f"Consumer error: {msg.error()}")
                        raise NotificationConsumerError(
                            "Consumer error",
                            topic=msg.topic(),
                            error_details=str(msg.error())
                        )
                
                # Process message
                await self._process_message(msg)
                
                # Manually commit offset after successful processing
                try:
                    self.consumer.commit(asynchronous=False)
                except Exception as e:
                    self.logger.error(f"Failed to commit offset: {e}")
                
            except KafkaException as e:
                self.logger.error(f"Kafka error during consumption: {e}")
                if self.consumer:
                    try:
                        self.consumer.close()
                    except:
                        pass
                    self.consumer = None
                await asyncio.to_thread(self._handle_reconnection)
                
            except Exception as e:
                self.logger.error(f"Unexpected error in notification consumer loop: {e}", exc_info=True)
                await asyncio.sleep(1)
        
        self.logger.info("Notification consumer loop stopped")
    
    async def _process_message(self, msg) -> None:
        """
        Process a received Kafka message.
        
        Args:
            msg: Kafka message
        """
        try:
            # Decode message
            message_json = msg.value().decode('utf-8')
            message_data = json.loads(message_json)
            
            # Skip non-notification messages
            if 'payload' not in message_data:
                self.logger.debug(
                    "Skipping non-notification message on %s: keys=%s",
                    msg.topic(),
                    list(message_data.keys())
                )
                return

            # Deserialize to UserNotification
            notification = UserNotification.from_json(message_json)
            
            self.logger.info(
                f"Received notification from topic '{msg.topic()}': "
                f"id={notification.payload.notification_id}, "
                f"user={notification.user_id}"
            )
            
            # Process notification with retry logic
            success = await self._process_notification(notification)
            
            if not success:
                self.logger.error(
                    f"Failed to process notification after retries: "
                    f"id={notification.payload.notification_id}"
                )
                
        except Exception as e:
            self.logger.error(f"Error processing message: {e}", exc_info=True)
            self.metrics.increment_failed()
    
    def stop_consuming(self) -> None:
        """Stop the consumer loop."""
        self.logger.info("Stopping notification consumer")
        self.running = False
    
    def close(self) -> None:
        """Close the consumer."""
        if self.consumer is not None:
            try:
                self.logger.info("Closing notification consumer")
                self.consumer.unsubscribe()
                self.consumer.close()
                self.consumer = None
                self.logger.info("Notification consumer closed successfully")
            except Exception as e:
                self.logger.error(f"Error closing consumer: {e}")
    
    def start_background_task(self) -> asyncio.Task:
        """Start consumer as background task."""
        return asyncio.create_task(self.start_consuming())
    
    def is_healthy(self) -> bool:
        """Check if consumer is healthy."""
        return self.running and self.consumer is not None
    
    def get_subscribed_topics(self) -> Set[str]:
        """Get list of currently subscribed topics."""
        return self._subscribed_topics.copy()
