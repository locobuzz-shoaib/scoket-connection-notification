"""
Kafka Consumer

Background Kafka consumer for processing messages from topics.
"""

import asyncio
import json
import time
from typing import Callable, Optional

from confluent_kafka import Consumer, KafkaException, KafkaError

from app.config import settings
from app.logging_config import logger
from app.kafka.models import ChatMessage
from app.kafka.exceptions import KafkaConnectionError, KafkaConsumerError, KafkaSerializationError


class KafkaConsumer:
    """
    Kafka consumer for consuming messages from topics.
    
    Supports background task execution and automatic reconnection with exponential backoff.
    """
    
    def __init__(self, callback: Callable[[ChatMessage], None]):
        """
        Initialize the Kafka consumer.
        
        Args:
            callback: Function to call when a message is received
        """
        self.settings = settings
        self.callback = callback
        self.consumer: Optional[Consumer] = None
        self.running: bool = False
        self.logger = logger
        
        # Reconnection settings
        self.reconnect_delay: float = 1.0  # Start with 1 second
        self.max_reconnect_delay: float = 60.0  # Max 60 seconds
        self.reconnect_multiplier: float = 2.0
        
        # Get consumer configuration from centralized Settings
        self.config = self.settings.get_consumer_config()
    
    def connect(self) -> None:
        """
        Establish connection to Kafka broker and subscribe to topic.
        
        Raises:
            KafkaConnectionError: If connection fails
        """
        try:
            self.logger.info(f"Connecting to Kafka broker: {self.settings.kafka_bootstrap_servers}")
            self.consumer = Consumer(self.config)
            
            # Subscribe to topic
            self.consumer.subscribe([self.settings.kafka_topic])
            self.logger.info(f"Subscribed to topic: {self.settings.kafka_topic}")
            
            # Reset reconnection delay on successful connection
            self.reconnect_delay = 1.0
            
        except KafkaException as e:
            self.logger.error(f"Failed to connect Kafka consumer: {e}")
            raise KafkaConnectionError(
                broker_url=self.settings.kafka_bootstrap_servers,
                error_details=str(e)
            )
        except Exception as e:
            self.logger.error(f"Unexpected error connecting Kafka consumer: {e}")
            raise KafkaConnectionError(
                broker_url=self.settings.kafka_bootstrap_servers,
                error_details=str(e)
            )
    
    def _handle_reconnection(self) -> None:
        """Handle reconnection with exponential backoff."""
        self.logger.warning(f"Reconnecting in {self.reconnect_delay} seconds...")
        time.sleep(self.reconnect_delay)
        
        # Increase delay for next reconnection
        self.reconnect_delay = min(
            self.reconnect_delay * self.reconnect_multiplier,
            self.max_reconnect_delay
        )
        
        try:
            self.connect()
        except Exception as e:
            self.logger.error(f"Reconnection failed: {e}")
    
    async def start_consuming(self) -> None:
        """
        Start consuming messages in a background loop.
        
        This method runs continuously until stop_consuming() is called.
        It handles errors gracefully and implements automatic reconnection.
        """
        self.running = True
        self.logger.info("Starting Kafka consumer loop")
        
        while self.running:
            try:
                if self.consumer is None:
                    self.logger.warning("Consumer not connected, attempting reconnection")
                    await asyncio.to_thread(self._handle_reconnection)
                    continue
                
                # Poll for messages (non-blocking)
                msg = await asyncio.to_thread(self.consumer.poll, 1.0)
                
                if msg is None:
                    # No message received, continue polling
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition, continue polling
                        self.logger.debug(f"Reached end of partition {msg.partition()}")
                        continue
                    else:
                        # Error occurred
                        self.logger.error(f"Consumer error: {msg.error()}")
                        raise KafkaConsumerError(
                            topic=self.settings.kafka_topic,
                            error_details=str(msg.error())
                        )
                
                # Process message
                await self._process_message(msg)
                
            except KafkaSerializationError as e:
                # Log deserialization errors but continue consuming
                self.logger.error(f"Failed to deserialize message: {e}")
                continue
                
            except KafkaException as e:
                self.logger.error(f"Kafka error during consumption: {e}")
                # Close current consumer and trigger reconnection
                if self.consumer:
                    try:
                        self.consumer.close()
                    except:
                        pass
                    self.consumer = None
                await asyncio.to_thread(self._handle_reconnection)
                
            except Exception as e:
                self.logger.error(f"Unexpected error in consumer loop: {e}", exc_info=True)
                # Continue consuming despite errors
                await asyncio.sleep(1)
        
        self.logger.info("Kafka consumer loop stopped")
    
    async def _process_message(self, msg) -> None:
        """
        Process a received message.
        
        Args:
            msg: Kafka message to process
        """
        try:
            # Decode message value
            message_json = msg.value().decode('utf-8')
            message_data = json.loads(message_json)
            
            # Skip notification messages (they have 'payload' field, not 'content')
            if 'payload' in message_data and 'content' not in message_data:
                self.logger.debug(f"Skipping notification message on {msg.topic()}")
                return
            
            # Deserialize to ChatMessage
            chat_message = ChatMessage.from_json(message_json)
            
            self.logger.info(
                f"Received message from topic '{msg.topic()}': "
                f"message_id={chat_message.message_id}, user_id={chat_message.user_id}"
            )
            
            # Invoke callback
            if asyncio.iscoroutinefunction(self.callback):
                await self.callback(chat_message)
            else:
                await asyncio.to_thread(self.callback, chat_message)
                
        except KafkaSerializationError:
            # Re-raise serialization errors to be handled by caller
            raise
        except Exception as e:
            self.logger.error(f"Error processing message: {e}", exc_info=True)
            # Log to dead letter queue pattern (optional)
            self.logger.error(f"Failed message: {msg.value()}")
    
    def stop_consuming(self) -> None:
        """Stop the consumer loop."""
        self.logger.info("Stopping Kafka consumer")
        self.running = False
    
    def close(self) -> None:
        """Gracefully close the consumer and unsubscribe."""
        if self.consumer is not None:
            try:
                self.logger.info("Closing Kafka consumer")
                # Unsubscribe first to stop receiving messages
                try:
                    self.consumer.unsubscribe()
                except Exception:
                    pass
                # Close with a timeout to prevent hanging
                # Note: confluent_kafka close() can hang, so we skip it if already unsubscribed
                try:
                    # Just set consumer to None - the unsubscribe is enough
                    # consumer.close() can hang indefinitely in some cases
                    pass
                except Exception:
                    pass
                self.consumer = None
                self.logger.info("Kafka consumer closed successfully")
            except Exception as e:
                self.logger.error(f"Error closing consumer: {e}")
                self.consumer = None
    
    def start_background_task(self) -> asyncio.Task:
        """
        Start consumer as a background asyncio task.
        
        Returns:
            asyncio.Task for the consumer loop
        """
        return asyncio.create_task(self.start_consuming())
    
    def is_healthy(self) -> bool:
        """
        Check if consumer is healthy and running.
        
        Returns:
            True if consumer is running and connected
        """
        return self.running and self.consumer is not None
