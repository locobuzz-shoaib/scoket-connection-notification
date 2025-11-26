"""
Notification System Exceptions

Custom exception classes for the notification system.
"""


class NotificationError(Exception):
    """Base exception for notification system errors."""
    
    def __init__(self, message: str, error_details: str = None):
        self.message = message
        self.error_details = error_details
        super().__init__(self.message)
    
    def __str__(self):
        if self.error_details:
            return f"{self.message}: {self.error_details}"
        return self.message


class NotificationProducerError(NotificationError):
    """Exception for notification producer errors."""
    
    def __init__(self, message: str, topic: str = None, error_details: str = None):
        self.topic = topic
        super().__init__(message, error_details)
    
    def __str__(self):
        base = super().__str__()
        if self.topic:
            return f"{base} (topic: {self.topic})"
        return base


class NotificationConsumerError(NotificationError):
    """Exception for notification consumer errors."""
    
    def __init__(self, message: str, topic: str = None, error_details: str = None):
        self.topic = topic
        super().__init__(message, error_details)
    
    def __str__(self):
        base = super().__str__()
        if self.topic:
            return f"{base} (topic: {self.topic})"
        return base


class NotificationValidationError(NotificationError):
    """Exception for notification validation errors."""
    pass


class NotificationDeliveryError(NotificationError):
    """Exception for notification delivery failures."""
    
    def __init__(self, message: str, notification_id: str = None, error_details: str = None):
        self.notification_id = notification_id
        super().__init__(message, error_details)
    
    def __str__(self):
        base = super().__str__()
        if self.notification_id:
            return f"{base} (notification_id: {self.notification_id})"
        return base


class NotificationDatabaseError(NotificationError):
    """Exception for notification database operations."""
    pass
