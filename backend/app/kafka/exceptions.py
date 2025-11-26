"""
Kafka Exception Classes

Custom exceptions for Kafka-specific error handling.
"""


class KafkaException(Exception):
    """Base exception class for all Kafka-related errors."""
    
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


class KafkaConnectionError(KafkaException):
    """Raised when unable to connect to Kafka broker."""
    
    def __init__(self, message: str = "Failed to connect to Kafka broker", broker_url: str = None, error_details: str = None):
        context = {}
        if broker_url:
            context["broker_url"] = broker_url
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)


class KafkaProducerError(KafkaException):
    """Raised when message production fails."""
    
    def __init__(self, message: str = "Failed to produce message", topic: str = None, error_details: str = None):
        context = {}
        if topic:
            context["topic"] = topic
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)


class KafkaConsumerError(KafkaException):
    """Raised when message consumption fails."""
    
    def __init__(self, message: str = "Failed to consume message", topic: str = None, error_details: str = None):
        context = {}
        if topic:
            context["topic"] = topic
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)


class KafkaSerializationError(KafkaException):
    """Raised when message serialization/deserialization fails."""
    
    def __init__(self, message: str = "Failed to serialize/deserialize message", error_details: str = None):
        context = {}
        if error_details:
            context["error"] = error_details
        super().__init__(message, context)
