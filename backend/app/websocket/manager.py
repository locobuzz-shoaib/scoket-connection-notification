"""
WebSocket Connection Manager

Singleton manager for tracking and broadcasting to active WebSocket connections.
"""

import asyncio
import threading
from typing import Dict, Optional
from uuid import UUID

from fastapi import WebSocket

from app.logging_config import logger


class ConnectionManager:
    """
    Singleton WebSocket connection manager.
    
    Manages active WebSocket connections and handles message broadcasting
    to all connected clients.
    """
    
    _instance: Optional["ConnectionManager"] = None
    _lock: threading.Lock = threading.Lock()
    
    def __init__(self):
        """Initialize the connection manager."""
        if ConnectionManager._instance is not None:
            raise RuntimeError("Use get_instance() to get the singleton instance")
        
        self.active_connections: Dict[str, WebSocket] = {}
        self.user_connections: Dict[str, str] = {}  # user_id -> connection_id mapping
        self.username_connections: Dict[str, str] = {}  # username -> connection_id mapping
        self.connection_lock = asyncio.Lock()
        self.logger = logger
        
        self.logger.info("ConnectionManager initialized")
    
    @classmethod
    def get_instance(cls) -> "ConnectionManager":
        """
        Get the singleton instance of ConnectionManager.
        
        Returns:
            ConnectionManager instance
        """
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance
    
    async def connect(self, websocket: WebSocket, connection_id: str, user_id: str = None) -> None:
        """
        Register a new WebSocket connection.
        
        Args:
            websocket: WebSocket connection instance
            connection_id: Unique identifier for the connection
            user_id: Optional user ID for user-specific message routing
        """
        async with self.connection_lock:
            await websocket.accept()
            self.active_connections[connection_id] = websocket
            
            if user_id:
                self.user_connections[user_id] = connection_id
            
            self.logger.info(
                f"WebSocket connected: connection_id={connection_id}, "
                f"user_id={user_id}, "
                f"total_connections={len(self.active_connections)}"
            )
    
    async def disconnect(self, connection_id: str) -> None:
        """
        Remove a WebSocket connection and clean up.
        
        Args:
            connection_id: Unique identifier of the connection to remove
        """
        async with self.connection_lock:
            if connection_id in self.active_connections:
                websocket = self.active_connections[connection_id]
                try:
                    await websocket.close()
                except Exception as e:
                    self.logger.warning(f"Error closing WebSocket {connection_id}: {e}")
                
                # Remove from active connections
                del self.active_connections[connection_id]
                
                # Remove from user connections mapping
                user_id_to_remove = None
                for user_id, conn_id in self.user_connections.items():
                    if conn_id == connection_id:
                        user_id_to_remove = user_id
                        break
                
                if user_id_to_remove:
                    del self.user_connections[user_id_to_remove]
                
                # Remove from username connections mapping
                username_to_remove = None
                for username, conn_id in self.username_connections.items():
                    if conn_id == connection_id:
                        username_to_remove = username
                        break
                
                if username_to_remove:
                    del self.username_connections[username_to_remove]
                
                self.logger.info(
                    f"WebSocket disconnected: connection_id={connection_id}, "
                    f"total_connections={len(self.active_connections)}"
                )
            else:
                self.logger.warning(f"Attempted to disconnect unknown connection: {connection_id}")
    
    async def broadcast(self, message: dict) -> None:
        """
        Broadcast a message to all active WebSocket connections.
        
        Args:
            message: Message dictionary to broadcast
            
        Note:
            This method does not raise WebSocketBroadcastError for individual delivery failures.
            Instead, it logs errors and removes failed connections to ensure broadcast continues
            to other clients.
        """
        if not self.active_connections:
            self.logger.debug("No active connections to broadcast to")
            return
        
        self.logger.info(f"Broadcasting message to {len(self.active_connections)} connections")
        
        failed_connections = []
        disconnected_ids = []
        
        # Create a snapshot of connections to avoid modification during iteration
        async with self.connection_lock:
            connections_snapshot = list(self.active_connections.items())
        
        for connection_id, websocket in connections_snapshot:
            try:
                await websocket.send_json(message)
                self.logger.debug(f"Message sent to connection {connection_id}")
            except Exception as e:
                self.logger.error(
                    f"Failed to send message to connection {connection_id}: {e}"
                )
                failed_connections.append(connection_id)
                # Mark for disconnection if send failed
                disconnected_ids.append(connection_id)
        
        # Clean up failed connections
        if disconnected_ids:
            async with self.connection_lock:
                for connection_id in disconnected_ids:
                    if connection_id in self.active_connections:
                        del self.active_connections[connection_id]
                        self.logger.info(f"Removed failed connection: {connection_id}")
        
        if failed_connections:
            self.logger.warning(
                f"Broadcast completed with {len(failed_connections)} failures out of "
                f"{len(connections_snapshot)} connections"
            )
    
    async def send_personal_message(self, message: dict, connection_id: str) -> None:
        """
        Send a message to a specific WebSocket connection.
        
        Args:
            message: Message dictionary to send
            connection_id: Target connection identifier
            
        Raises:
            ValueError: If connection_id not found
        """
        async with self.connection_lock:
            if connection_id not in self.active_connections:
                raise ValueError(f"Connection {connection_id} not found")
            
            websocket = self.active_connections[connection_id]
        
        try:
            await websocket.send_json(message)
            self.logger.debug(f"Personal message sent to connection {connection_id}")
        except Exception as e:
            self.logger.error(
                f"Failed to send personal message to connection {connection_id}: {e}"
            )
            # Clean up failed connection
            await self.disconnect(connection_id)
            raise
    
    def get_active_connections_count(self) -> int:
        """
        Get the number of active WebSocket connections.
        
        Returns:
            Number of active connections
        """
        return len(self.active_connections)
    
    async def send_to_user(self, user_id: str, message: dict) -> bool:
        """
        Send a message to a specific user by user ID.
        
        Args:
            user_id: Target user ID
            message: Message dictionary to send
            
        Returns:
            True if message was sent, False if user not connected
        """
        async with self.connection_lock:
            connection_id = self.user_connections.get(user_id)
            
            if not connection_id or connection_id not in self.active_connections:
                self.logger.debug(f"User {user_id} not connected")
                return False
            
            websocket = self.active_connections[connection_id]
        
        try:
            await websocket.send_json(message)
            self.logger.debug(f"Message sent to user {user_id} (connection {connection_id})")
            return True
        except Exception as e:
            self.logger.error(
                f"Failed to send message to user {user_id}: {e}"
            )
            # Clean up failed connection
            await self.disconnect(connection_id)
            return False
    
    async def register_username(self, username: str, connection_id: str) -> None:
        """
        Register a username to a connection for notification routing.
        
        Args:
            username: Username to register
            connection_id: Connection ID to associate
        """
        async with self.connection_lock:
            self.username_connections[username] = connection_id
            self.logger.info(f"Username {username} mapped to connection {connection_id}")
    
    async def send_to_username(self, username: str, message: dict) -> bool:
        """
        Send a message to a specific user by username.
        
        Args:
            username: Target username
            message: Message dictionary to send
            
        Returns:
            True if message was sent, False if user not connected
        """
        async with self.connection_lock:
            connection_id = self.username_connections.get(username)
            
            if not connection_id or connection_id not in self.active_connections:
                self.logger.debug(f"Username {username} not connected")
                return False
            
            websocket = self.active_connections[connection_id]
        
        try:
            await websocket.send_json(message)
            self.logger.info(f"Message sent to username {username} (connection {connection_id})")
            return True
        except Exception as e:
            self.logger.error(f"Failed to send message to username {username}: {e}")
            await self.disconnect(connection_id)
            return False
    
    async def close_all_connections(self) -> None:
        """Close all active WebSocket connections gracefully."""
        self.logger.info("Closing all WebSocket connections...")
        
        async with self.connection_lock:
            connection_ids = list(self.active_connections.keys())
        
        for connection_id in connection_ids:
            try:
                await self.disconnect(connection_id)
            except Exception as e:
                self.logger.error(f"Error closing connection {connection_id}: {e}")
        
        self.logger.info("All WebSocket connections closed")
