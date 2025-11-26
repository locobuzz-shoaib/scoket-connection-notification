"""
WebSocket Routes

FastAPI router with WebSocket endpoint for real-time chat functionality.
"""

import json
from uuid import uuid4

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from app.logging_config import logger
from app.websocket.manager import ConnectionManager
from app.websocket.models import WebSocketMessage
from app.websocket.exceptions import WebSocketValidationError
from app.kafka.exceptions import KafkaProducerError


# Create router
websocket_router = APIRouter()


@websocket_router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for real-time chat.
    
    Handles bidirectional communication:
    - Receives messages from clients and publishes to Kafka
    - Broadcasts Kafka messages to all connected clients (via ConnectionManager)
    
    Message Flow:
    1. Client connects and receives welcome message
    2. Client sends JSON messages with user_id, username, content
    3. Server validates and publishes to Kafka
    4. Kafka consumer broadcasts to all connected clients
    
    Args:
        websocket: WebSocket connection instance
        
    Note: For production, consider implementing:
    - Rate limiting per connection
    - Authentication/authorization
    - Message size limits
    - Connection timeout handling
    """
    # Generate unique connection ID
    connection_id = str(uuid4())
    user_id = None  # Will be extracted from first message
    
    # Get connection manager and kafka producer instances
    manager = ConnectionManager.get_instance()
    
    # Import here to avoid circular dependency
    from app.main import kafka_producer
    
    try:
        # Accept connection and register with manager (user_id will be added later)
        try:
            await manager.connect(websocket, connection_id, user_id=None)
        except Exception as e:
            from app.websocket.exceptions import WebSocketConnectionError
            raise WebSocketConnectionError(
                message="Failed to accept WebSocket connection",
                connection_id=connection_id,
                error_details=str(e)
            )
        logger.info(f"New WebSocket connection established: {connection_id}")
        
        # Send welcome message
        welcome_message = {
            "type": "connection",
            "connection_id": connection_id,
            "message": "Connected to WebSocket Chat Service",
            "active_connections": manager.get_active_connections_count()
        }
        await websocket.send_json(welcome_message)
        logger.info(f"Welcome message sent to {connection_id}")
        
        # Enter receive loop
        while True:
            try:
                # Receive text message from client
                data = await websocket.receive_text()
                logger.debug(f"Received message from {connection_id}: {data[:100]}...")
                
                # Parse JSON
                try:
                    message_data = json.loads(data)
                except json.JSONDecodeError as e:
                    error_response = {
                        "type": "error",
                        "error": "Invalid JSON format",
                        "details": str(e)
                    }
                    await websocket.send_json(error_response)
                    logger.warning(f"Invalid JSON from {connection_id}: {e}")
                    continue
                
                # Validate message using Pydantic model
                try:
                    ws_message = WebSocketMessage(**message_data)
                    
                    # Update user_id mapping on first message
                    if user_id is None and ws_message.user_id:
                        user_id = ws_message.user_id
                        # Update connection manager with user_id
                        async with manager.connection_lock:
                            manager.user_connections[user_id] = connection_id
                        logger.info(f"User {user_id} mapped to connection {connection_id}")
                    
                    # Also register username for notification routing
                    if ws_message.username:
                        await manager.register_username(ws_message.username, connection_id)
                    
                    logger.info(
                        f"Validated message from {connection_id}: "
                        f"user_id={ws_message.user_id}, username={ws_message.username}"
                    )
                except ValidationError as e:
                    # Wrap Pydantic error in custom exception
                    validation_error = WebSocketValidationError(
                        message="Message validation failed",
                        error_details=str(e)
                    )
                    error_response = {
                        "type": "error",
                        "error": validation_error.message,
                        "details": e.errors()
                    }
                    await websocket.send_json(error_response)
                    logger.warning(f"Validation error from {connection_id}: {validation_error}")
                    continue
                
                # Convert to ChatMessage for Kafka
                chat_message = ws_message.to_chat_message()
                
                # Publish to Kafka
                if kafka_producer is None or not kafka_producer.is_healthy():
                    error_response = {
                        "type": "error",
                        "error": "Kafka producer not available",
                        "details": "Message could not be published"
                    }
                    await websocket.send_json(error_response)
                    logger.error(f"Kafka producer not available for message from {connection_id}")
                    continue
                
                try:
                    await kafka_producer.send_message(chat_message)
                    logger.info(
                        f"Message published to Kafka: message_id={chat_message.message_id}, "
                        f"from connection {connection_id}"
                    )
                    
                    # Send acknowledgment to sender
                    ack_response = {
                        "type": "ack",
                        "message_id": str(chat_message.message_id),
                        "status": "published"
                    }
                    await websocket.send_json(ack_response)
                    
                except KafkaProducerError as e:
                    error_response = {
                        "type": "error",
                        "error": "Failed to publish message to Kafka",
                        "details": str(e)
                    }
                    await websocket.send_json(error_response)
                    logger.error(f"Kafka producer error from {connection_id}: {e}")
                    continue
                
            except WebSocketDisconnect:
                logger.info(f"WebSocket client disconnected: {connection_id}")
                break
            
            except Exception as e:
                logger.error(
                    f"Unexpected error processing message from {connection_id}: {e}",
                    exc_info=True
                )
                try:
                    error_response = {
                        "type": "error",
                        "error": "Internal server error",
                        "details": "An unexpected error occurred"
                    }
                    await websocket.send_json(error_response)
                except:
                    # Connection might be closed, break the loop
                    break
    
    except Exception as e:
        logger.error(
            f"Error in WebSocket connection {connection_id}: {e}",
            exc_info=True
        )
    
    finally:
        # Clean up connection
        await manager.disconnect(connection_id)
        logger.info(f"WebSocket connection cleanup complete: {connection_id}")
