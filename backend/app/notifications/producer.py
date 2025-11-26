"""
Notification Kafka Producer

High-performance Kafka producer for sending notifications.
"""

import threading
from typing import Optional, Union
from datetime import datetime

from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import settings
from app.logging_config import logger
from app.notifications.models import (
    UserNotification,
    GroupNotification,
    Notification,
    NotificationStatus
)
from app.notifications.exceptions import NotificationProducerError
from app.notifications.metrics import NotificationMetrics


class NotificationProducer:
    """
    Singleton Kafka producer for sending notifications.
    
    Supports both individual user and group notifications with automatic
    topic creation and message routing.
    """
    
    _instance: Optional["NotificationProducer"] = None
    _lock: threading.Lock = threading.Lock()
    
    def __init__(self):
        """Initialize the notification producer."""
        if NotificationProducer._instance is not None:
            raise RuntimeError("Use get_instance() to get the singleton instance")
        
        self.settings = settings
        self.producer: Optional[Producer] = None
        self.admin_client: Optional[AdminClient] = None
        self.connected: bool = False
        self.logger = logger
        self.metrics = NotificationMetrics.get_instance()
        
        # Topic cache to avoid redundant topic creation checks
        self._topic_cache = set()
        
        # Get producer configuration
        self.config = self._get_producer_config()
    
    def _get_producer_config(self) -> dict:
        """Get Kafka producer configuration."""
        return {
            'bootstrap.servers': self.settings.kafka_bootstrap_servers,
            'client.id': 'notification-service-producer',
            'acks': 'all',  # Ensure all replicas acknowledge
            'retries': 5,  # Retry up to 5 times
            'max.in.flight.requests.per.connection': 5,
            'enable.idempotence': True,  # Exactly-once semantics
            'compression.type': 'snappy',  # Compress messages
            'linger.ms': 10,  # Batch messages for 10ms for better throughput
            'batch.size': 32768,  # 32KB batch size
        }
    
    @classmethod
    def get_instance(cls) -> "NotificationProducer":
        """Get the singleton instance."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance
    
    def connect(self) -> None:
        """Establish connection to Kafka broker."""
        try:
            self.logger.info(f"Connecting notification producer to Kafka: {self.settings.kafka_bootstrap_servers}")
            self.producer = Producer(self.config)
            
            # Initialize admin client for topic management
            self.admin_client = AdminClient({
                'bootstrap.servers': self.settings.kafka_bootstrap_servers
            })
            
            self.connected = True
            self.logger.info("Notification producer connected successfully")
            
        except KafkaException as e:
            self.connected = False
            self.logger.error(f"Failed to connect notification producer: {e}")
            raise NotificationProducerError(
                "Failed to connect to Kafka",
                error_details=str(e)
            )
        except Exception as e:
            self.connected = False
            self.logger.error(f"Unexpected error connecting notification producer: {e}")
            raise NotificationProducerError(
                "Unexpected error during connection",
                error_details=str(e)
            )
    
    def _ensure_topic_exists(self, topic_name: str) -> None:
        """
        Ensure Kafka topic exists, create if necessary.
        
        Args:
            topic_name: Name of the topic to check/create
        """
        # Check cache first
        if topic_name in self._topic_cache:
            return
        
        try:
            # Get existing topics
            metadata = self.admin_client.list_topics(timeout=5)
            existing_topics = metadata.topics.keys()
            
            if topic_name in existing_topics:
                self._topic_cache.add(topic_name)
                return
            
            # Create new topic
            new_topic = NewTopic(
                topic=topic_name,
                num_partitions=3,  # 3 partitions for parallelism
                replication_factor=1  # Adjust based on your cluster
            )
            
            fs = self.admin_client.create_topics([new_topic])
            
            # Wait for topic creation
            for topic, f in fs.items():
                try:
                    f.result()  # Block until topic is created
                    self.logger.info(f"Created notification topic: {topic}")
                    self._topic_cache.add(topic)
                except Exception as e:
                    # Topic might already exist (race condition)
                    if "already exists" in str(e).lower():
                        self._topic_cache.add(topic)
                    else:
                        self.logger.warning(f"Failed to create topic {topic}: {e}")
                        
        except Exception as e:
            self.logger.error(f"Error ensuring topic exists: {e}")
            # Don't fail the send operation, topic might exist
    
    def _delivery_callback(self, err, msg):
        """Callback for message delivery reports."""
        if err is not None:
            self.logger.error(f"Notification delivery failed: {err}")
            self.metrics.increment_failed()
        else:
            self.logger.debug(
                f"Notification delivered to {msg.topic()} "
                f"[partition {msg.partition()}] at offset {msg.offset()}"
            )
            self.metrics.increment_sent()
    
    async def send_user_notification(
        self,
        notification: UserNotification
    ) -> None:
        """
        Send notification to a specific user.
        
        Args:
            notification: UserNotification object to send
            
        Raises:
            NotificationProducerError: If sending fails
        """
        if not self.connected or self.producer is None:
            raise NotificationProducerError("Producer not connected")
        
        topic_name = notification.get_topic_name()
        start_time = datetime.utcnow()
        
        try:
            # Ensure topic exists
            self._ensure_topic_exists(topic_name)
            
            # Serialize notification
            message_json = notification.to_json()
            
            # Produce message
            self.producer.produce(
                topic=topic_name,
                value=message_json.encode('utf-8'),
                key=notification.user_id.encode('utf-8'),
                callback=self._delivery_callback
            )
            
            # Trigger delivery reports
            self.producer.poll(0)
            
            # Record metrics
            latency = (datetime.utcnow() - start_time).total_seconds() * 1000
            self.metrics.record_latency(latency)
            
            self.logger.info(
                f"User notification sent: notification_id={notification.payload.notification_id}, "
                f"user_id={notification.user_id}, topic={topic_name}"
            )
            
        except KafkaException as e:
            self.metrics.increment_failed()
            self.logger.error(f"Kafka error sending user notification: {e}")
            raise NotificationProducerError(
                "Failed to send user notification",
                topic=topic_name,
                error_details=str(e)
            )
        except Exception as e:
            self.metrics.increment_failed()
            self.logger.error(f"Unexpected error sending user notification: {e}")
            raise NotificationProducerError(
                "Unexpected error sending notification",
                topic=topic_name,
                error_details=str(e)
            )
    
    async def send_group_notification(
        self,
        notification: GroupNotification
    ) -> None:
        """
        Send notification to a group of users.
        
        Distributes the notification to individual user topics for better
        load balancing and delivery tracking.
        
        Args:
            notification: GroupNotification object to send
            
        Raises:
            NotificationProducerError: If sending fails
        """
        if not self.connected or self.producer is None:
            raise NotificationProducerError("Producer not connected")
        
        self.logger.info(
            f"Sending group notification: group_id={notification.group_id}, "
            f"users={len(notification.user_ids)}"
        )
        
        # Convert to individual notifications
        user_notifications = notification.to_individual_notifications()
        
        failed_users = []
        for user_notif in user_notifications:
            try:
                await self.send_user_notification(user_notif)
            except Exception as e:
                self.logger.error(f"Failed to send to user {user_notif.user_id}: {e}")
                failed_users.append(user_notif.user_id)
        
        if failed_users:
            self.logger.warning(
                f"Group notification partially failed. "
                f"Failed users: {failed_users}"
            )
            # Don't raise exception, partial delivery is acceptable
        else:
            self.logger.info(f"Group notification sent successfully to all {len(user_notifications)} users")
    
    async def send_notification(
        self,
        notification: Notification
    ) -> None:
        """
        Send notification (auto-routes to user or group).
        
        Args:
            notification: Generic Notification object
            
        Raises:
            NotificationProducerError: If sending fails
        """
        if notification.target_type == "user":
            user_notif = UserNotification(
                user_id=notification.target_id,
                payload=notification.payload,
                status=notification.status
            )
            await self.send_user_notification(user_notif)
            
        elif notification.target_type == "group":
            if not notification.target_user_ids:
                raise NotificationProducerError(
                    "Group notification requires target_user_ids"
                )
            
            group_notif = GroupNotification(
                group_id=notification.target_id,
                user_ids=notification.target_user_ids,
                payload=notification.payload,
                status=notification.status
            )
            await self.send_group_notification(group_notif)
        else:
            raise NotificationProducerError(
                f"Invalid target_type: {notification.target_type}"
            )
    
    def flush(self, timeout: int = 10) -> None:
        """Flush pending messages."""
        if self.producer is not None:
            try:
                self.logger.info(f"Flushing notification producer with {timeout}s timeout")
                remaining = self.producer.flush(timeout)
                if remaining > 0:
                    self.logger.warning(f"{remaining} notifications were not delivered in time")
                else:
                    self.logger.info("All notifications flushed successfully")
            except Exception as e:
                self.logger.error(f"Error flushing producer: {e}")
    
    def close(self) -> None:
        """Close the producer."""
        if self.producer is not None:
            try:
                self.logger.info("Closing notification producer")
                self.flush()
                self.producer = None
                self.admin_client = None
                self.connected = False
                self.logger.info("Notification producer closed successfully")
            except Exception as e:
                self.logger.error(f"Error closing producer: {e}")
    
    def is_healthy(self) -> bool:
        """Check if producer is healthy."""
        return self.connected and self.producer is not None
