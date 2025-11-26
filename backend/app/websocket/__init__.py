"""
WebSocket Integration Module

This module provides WebSocket connection management and real-time messaging functionality
for the WebSocket-Kafka service. It enables bidirectional communication between clients
and the Kafka message broker.

Main Components:
- ConnectionManager: Singleton manager for tracking and broadcasting to WebSocket connections
- websocket_router: FastAPI router with WebSocket endpoint
- WebSocketMessage: Pydantic model for client message validation
- Custom exceptions for error handling

Usage:
    from app.websocket import ConnectionManager, websocket_router, WebSocketMessage
    
    # Get connection manager instance
    manager = ConnectionManager.get_instance()
    
    # Include router in FastAPI app
    app.include_router(websocket_router)
    
    # Broadcast message to all clients
    await manager.broadcast(message_data)
"""

from app.websocket.manager import ConnectionManager
from app.websocket.routes import websocket_router
from app.websocket.models import WebSocketMessage, WebSocketResponse
from app.websocket.exceptions import (
    WebSocketException,
    WebSocketConnectionError,
    WebSocketValidationError,
    WebSocketBroadcastError,
)

__all__ = [
    "ConnectionManager",
    "websocket_router",
    "WebSocketMessage",
    "WebSocketResponse",
    "WebSocketException",
    "WebSocketConnectionError",
    "WebSocketValidationError",
    "WebSocketBroadcastError",
]
