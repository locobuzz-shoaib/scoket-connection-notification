"""
WebSocket Exception Classes

Custom exceptions for WebSocket-specific error handling.
"""


class WebSocketException(Exception):
    """Base exception class for all WebSocket-related errors."""
    
    def __init__(self, message: str, context: dict = None):
        self.message = message
        self.context = context or {}
        super().__init__(self.format_message())
    
    def format_message(self) -> str:
        """Format error message with context information."""
        msg = self.message
        if self.context:
            context_str = ", ".join(f"{k}={v}" for k, v in self.context.items())
            msg = f"{msg} [{context_str}]"
        return msg


class WebSocketConnectionError(WebSocketException):
    """Raised when WebSocket connection fails."""
    
    def __init__(self, message: str = "WebSocket connection failed", connection_id: str = None, error_details: str = None):
        context = {}
        if connection_id:
            context["connection_id"] = connection_id
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)


class WebSocketValidationError(WebSocketException):
    """Raised when WebSocket message validation fails."""
    
    def __init__(self, message: str = "Invalid message format", error_details: str = None):
        context = {}
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)


class WebSocketBroadcastError(WebSocketException):
    """Raised when message broadcast fails."""
    
    def __init__(self, message: str = "Failed to broadcast message", failed_connections: int = None, error_details: str = None):
        context = {}
        if failed_connections is not None:
            context["failed_connections"] = failed_connections
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)
