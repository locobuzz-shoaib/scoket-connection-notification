import asyncio
import json
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from app.config import settings
from app.logging_config import logger
from app.kafka import KafkaProducer, KafkaConsumer, ChatMessage, KafkaConnectionError
from app.websocket import websocket_router, ConnectionManager, WebSocketResponse
from app.notifications import NotificationProducer, NotificationConsumer
from app.notifications.routes import router as notification_router
from app.notifications.database import get_notification_repository
from datetime import datetime


# Initialize FastAPI application
app = FastAPI(
    title="WebSocket Kafka Service",
    version="0.1.0",
    description="Real-time chat service with Kafka integration"
)

# Global Kafka instances
kafka_producer: KafkaProducer = None
kafka_consumer: KafkaConsumer = None
consumer_task: asyncio.Task = None

# Global Notification system instances
notification_producer: NotificationProducer = None
notification_consumer: NotificationConsumer = None
notification_consumer_task: asyncio.Task = None

# Global WebSocket connection manager
connection_manager: ConnectionManager = None


# Configure CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
logger.info(f"CORS configured with allowed origins: {settings.cors_origins}")

# Include WebSocket router
app.include_router(websocket_router)
logger.info("WebSocket router included")

# Include Notification router
app.include_router(notification_router)
logger.info("Notification router included")


def get_connection_manager() -> ConnectionManager:
    """
    Helper function to safely get ConnectionManager instance.
    
    Returns the global instance or creates one if needed.
    Ensures the global variable is synchronized with the singleton.
    """
    global connection_manager
    if connection_manager is None:
        connection_manager = ConnectionManager.get_instance()
    return connection_manager


@app.on_event("startup")
async def startup_event():
    """
    Application startup event handler.
    """
    global kafka_producer, kafka_consumer, consumer_task, connection_manager
    global notification_producer, notification_consumer, notification_consumer_task
    
    logger.info("=" * 60)
    logger.info("WebSocket Kafka Service Starting")
    logger.info(f"Host: {settings.host}")
    logger.info(f"Port: {settings.port}")
    logger.info(f"Log Level: {settings.log_level}")
    logger.info(f"Kafka Bootstrap Servers: {settings.kafka_bootstrap_servers}")
    logger.info(f"Kafka Topic: {settings.kafka_topic}")
    
    # Initialize Kafka Producer
    try:
        logger.info("Initializing Kafka producer...")
        kafka_producer = KafkaProducer.get_instance()
        kafka_producer.connect()
        logger.info("Kafka producer initialized successfully")
    except KafkaConnectionError as e:
        logger.warning(f"Failed to initialize Kafka producer: {e}")
        logger.warning("Application will start without Kafka producer")
    except Exception as e:
        logger.error(f"Unexpected error initializing Kafka producer: {e}", exc_info=True)
        logger.warning("Application will start without Kafka producer")
    
    # Initialize WebSocket Connection Manager
    try:
        logger.info("Initializing WebSocket connection manager...")
        connection_manager = get_connection_manager()
        logger.info("WebSocket connection manager initialized successfully")
    except Exception as e:
        logger.error(f"Unexpected error initializing connection manager: {e}", exc_info=True)
        logger.warning("Application will start without WebSocket support")
    
    # Define message handler callback
    async def handle_kafka_message(message: ChatMessage):
        """
        Handle messages received from Kafka consumer.
        Broadcasts messages to all connected WebSocket clients.
        """
        logger.info(
            f"Received message from Kafka: "
            f"message_id={message.message_id}, "
            f"user_id={message.user_id}, "
            f"username={message.username}, "
            f"content='{message.content[:50]}...'"
        )
        
        # Broadcast to WebSocket clients
        if connection_manager is not None:
            try:
                # Convert ChatMessage to WebSocketResponse for broadcasting
                ws_response = WebSocketResponse.from_chat_message(message)
                message_dict = ws_response.model_dump()
                
                await connection_manager.broadcast(message_dict)
                logger.debug(f"Message broadcasted to WebSocket clients: {message.message_id}")
            except Exception as e:
                logger.error(f"Failed to broadcast message to WebSocket clients: {e}", exc_info=True)
    
    # Initialize Kafka Consumer
    try:
        logger.info("Initializing Kafka consumer...")
        kafka_consumer = KafkaConsumer(callback=handle_kafka_message)
        kafka_consumer.connect()
        logger.info("Kafka consumer initialized successfully")
        
        # Start consumer background task
        logger.info("Starting Kafka consumer background task...")
        consumer_task = asyncio.create_task(kafka_consumer.start_consuming())
        logger.info("Kafka consumer background task started")
    except KafkaConnectionError as e:
        logger.warning(f"Failed to initialize Kafka consumer: {e}")
        logger.warning("Application will start without Kafka consumer")
    except Exception as e:
        logger.error(f"Unexpected error initializing Kafka consumer: {e}", exc_info=True)
        logger.warning("Application will start without Kafka consumer")
    
    # Initialize Notification Producer
    try:
        logger.info("Initializing notification producer...")
        notification_producer = NotificationProducer.get_instance()
        notification_producer.connect()
        logger.info("Notification producer initialized successfully")
    except Exception as e:
        logger.warning(f"Failed to initialize notification producer: {e}")
        logger.warning("Application will start without notification producer")
    
    # Define notification handler callback
    async def handle_notification(notification):
        """
        Handle notifications received from Kafka.
        Stores in database and broadcasts to WebSocket clients.
        """
        try:
            # Save to database
            repository = get_notification_repository()
            await repository.save(notification)
            
            # Send notification to specific user via WebSocket
            if connection_manager is not None:
                # Convert notification to JSON-safe dict
                notification_dict = {
                    "type": "notification",
                    "data": json.loads(notification.to_json())
                }
                
                # Send to specific user by username (notification.user_id is the username)
                sent = await connection_manager.send_to_username(
                    notification.user_id,
                    notification_dict
                )
                
                if sent:
                    logger.info(
                        f"Notification delivered to user {notification.user_id}: "
                        f"{notification.payload.notification_id}"
                    )
                else:
                    # User not connected - notification saved to DB, they'll get it later
                    logger.info(
                        f"User {notification.user_id} not connected, notification saved to DB"
                    )
                
        except Exception as e:
            logger.error(f"Error handling notification: {e}", exc_info=True)
    
    # Initialize Notification Consumer
    try:
        logger.info("Initializing notification consumer...")
        notification_consumer = NotificationConsumer(callback=handle_notification)
        notification_consumer.connect()
        logger.info("Notification consumer initialized successfully")
        
        # Start consumer background task
        logger.info("Starting notification consumer background task...")
        notification_consumer_task = asyncio.create_task(notification_consumer.start_consuming())
        logger.info("Notification consumer background task started")
    except Exception as e:
        logger.warning(f"Failed to initialize notification consumer: {e}")
        logger.warning("Application will start without notification consumer")
    
    logger.info("Service is ready to accept connections")
    logger.info("=" * 60)


@app.on_event("shutdown")
async def shutdown_event():
    """
    Application shutdown event handler.
    """
    global kafka_producer, kafka_consumer, consumer_task, connection_manager
    global notification_producer, notification_consumer, notification_consumer_task
    
    logger.info("=" * 60)
    logger.info("WebSocket Kafka Service Shutting Down")
    logger.info("Cleaning up resources...")
    
    # Close WebSocket connections
    if connection_manager is not None:
        try:
            logger.info("Closing all WebSocket connections...")
            await connection_manager.close_all_connections()
            logger.info("All WebSocket connections closed")
        except Exception as e:
            logger.error(f"Error closing WebSocket connections: {e}", exc_info=True)
    
    # Reset connection manager global
    connection_manager = None
    
    # Stop Kafka consumer
    if consumer_task is not None:
        try:
            logger.info("Stopping Kafka consumer task...")
            consumer_task.cancel()
            try:
                await asyncio.wait_for(consumer_task, timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning("Consumer task cancellation timed out")
            except asyncio.CancelledError:
                logger.info("Consumer task cancelled successfully")
            logger.info("Kafka consumer task stopped")
        except Exception as e:
            logger.error(f"Error stopping consumer task: {e}", exc_info=True)
    
    if kafka_consumer is not None:
        try:
            logger.info("Closing Kafka consumer...")
            kafka_consumer.stop_consuming()
            # Run close in a thread with timeout to prevent hanging
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(kafka_consumer.close),
                    timeout=3.0
                )
            except asyncio.TimeoutError:
                logger.warning("Kafka consumer close timed out, forcing shutdown")
            logger.info("Kafka consumer closed")
        except Exception as e:
            logger.error(f"Error closing Kafka consumer: {e}", exc_info=True)
    
    # Close Kafka producer
    if kafka_producer is not None:
        try:
            logger.info("Closing Kafka producer...")
            kafka_producer.flush()
            kafka_producer.close()
            logger.info("Kafka producer closed")
        except Exception as e:
            logger.error(f"Error closing Kafka producer: {e}", exc_info=True)
    
    # Stop Notification consumer
    if notification_consumer_task is not None:
        try:
            logger.info("Stopping notification consumer task...")
            notification_consumer_task.cancel()
            try:
                await asyncio.wait_for(notification_consumer_task, timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning("Notification consumer task cancellation timed out")
            except asyncio.CancelledError:
                logger.info("Notification consumer task cancelled successfully")
            logger.info("Notification consumer task stopped")
        except Exception as e:
            logger.error(f"Error stopping notification consumer task: {e}", exc_info=True)
    
    if notification_consumer is not None:
        try:
            logger.info("Closing notification consumer...")
            notification_consumer.stop_consuming()
            # Run close in a thread with timeout to prevent hanging
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(notification_consumer.close),
                    timeout=3.0
                )
            except asyncio.TimeoutError:
                logger.warning("Notification consumer close timed out, forcing shutdown")
            logger.info("Notification consumer closed")
        except Exception as e:
            logger.error(f"Error closing notification consumer: {e}", exc_info=True)
    
    # Close Notification producer
    if notification_producer is not None:
        try:
            logger.info("Closing notification producer...")
            notification_producer.flush()
            notification_producer.close()
            logger.info("Notification producer closed")
        except Exception as e:
            logger.error(f"Error closing notification producer: {e}", exc_info=True)
    
    logger.info("Shutdown complete")
    logger.info("=" * 60)


@app.get("/health")
async def health_check(deep_check: bool = False):
    """
    Health check endpoint for monitoring and orchestration.
    
    Args:
        deep_check: If True, performs actual Kafka broker connectivity test (slower)
    """
    logger.debug(f"Health check requested (deep_check={deep_check})")
    
    # Fast check: instance health status
    kafka_producer_healthy = kafka_producer is not None and kafka_producer.is_healthy()
    kafka_consumer_healthy = kafka_consumer is not None and kafka_consumer.is_healthy()
    kafka_connected = kafka_producer_healthy and kafka_consumer_healthy
    
    # Get WebSocket connection count
    # Use helper function to ensure global is synchronized
    try:
        manager = get_connection_manager()
        websocket_connections = manager.get_active_connections_count()
    except Exception:
        websocket_connections = 0
    
    response = {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "service": "websocket-kafka-backend",
        "version": "0.1.0",
        "kafka_connected": kafka_connected,
        "kafka_producer_healthy": kafka_producer_healthy,
        "kafka_consumer_healthy": kafka_consumer_healthy,
        "websocket_connections": websocket_connections
    }
    
    # Optional deep check: verify actual broker connectivity
    if deep_check:
        from app.kafka.utils import check_kafka_connection
        
        broker_reachable, error_msg = check_kafka_connection(
            settings.kafka_bootstrap_servers,
            timeout=5
        )
        response["deep_check"] = {
            "broker_reachable": broker_reachable,
            "broker_url": settings.kafka_bootstrap_servers,
            "error": error_msg
        }
    
    return JSONResponse(content=response)


@app.get("/admin/kafka/metadata")
async def kafka_metadata():
    """
    Admin endpoint to retrieve Kafka broker metadata for debugging.
    
    Returns topic and partition information.
    """
    logger.info("Kafka metadata requested")
    
    try:
        from app.kafka.utils import get_kafka_metadata
        
        metadata = get_kafka_metadata(
            settings.kafka_bootstrap_servers,
            timeout=5
        )
        
        return JSONResponse(
            content={
                "status": "success",
                "timestamp": datetime.utcnow().isoformat(),
                "kafka_metadata": metadata
            }
        )
    except Exception as e:
        logger.error(f"Failed to retrieve Kafka metadata: {e}", exc_info=True)
        return JSONResponse(
            status_code=500,
            content={
                "status": "error",
                "timestamp": datetime.utcnow().isoformat(),
                "error": str(e),
                "message": "Failed to retrieve Kafka metadata"
            }
        )


@app.get("/")
async def root():
    """
    Root endpoint with service information.
    """
    return {
        "message": "WebSocket Kafka Service",
        "version": "0.1.0",
        "endpoints": {
            "health": "/health",
            "health_deep": "/health?deep_check=true",
            "kafka_metadata": "/admin/kafka/metadata",
            "websocket": "/ws",
            "docs": "/docs",
            "redoc": "/redoc"
        }
    }


@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """
    Global exception handler for unhandled errors.
    """
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={
            "error": "Internal server error",
            "message": "An unexpected error occurred. Please try again later."
        }
    )
