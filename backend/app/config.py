from pydantic_settings import BaseSettings
from pydantic import Field, field_validator
from typing import List


class Settings(BaseSettings):
    """
    Application configuration settings loaded from environment variables.
    """

    # Kafka Configuration
    kafka_bootstrap_servers: str = Field(
        default="b-2.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092,b-1.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092",
        description="Kafka broker URL",
    )
    kafka_topic: str = Field(
        default="chat-messages",
        description="Kafka topic name for messages",
    )
    kafka_consumer_group: str = Field(
        default="websocket-service",
        description="Kafka consumer group identifier",
    )
    
    # Advanced Kafka Consumer Configuration
    kafka_auto_offset_reset: str = Field(
        default="latest",
        description="Consumer offset reset strategy (earliest/latest)",
    )
    kafka_session_timeout_ms: int = Field(
        default=10000,
        description="Consumer session timeout in milliseconds",
    )
    kafka_max_poll_interval_ms: int = Field(
        default=300000,
        description="Maximum poll interval for consumer in milliseconds",
    )
    kafka_enable_auto_commit: bool = Field(
        default=True,
        description="Enable automatic offset commits",
    )
    
    # Advanced Kafka Producer Configuration
    kafka_producer_acks: str = Field(
        default="all",
        description="Producer acknowledgment mode (0/1/all)",
    )
    kafka_producer_retries: int = Field(
        default=3,
        description="Number of producer retry attempts",
    )

    @field_validator("kafka_auto_offset_reset")
    @classmethod
    def validate_offset_reset(cls, v: str) -> str:
        """Validate offset reset strategy."""
        allowed = ["earliest", "latest"]
        if v not in allowed:
            raise ValueError(f"kafka_auto_offset_reset must be one of {allowed}")
        return v

    @field_validator("kafka_session_timeout_ms")
    @classmethod
    def validate_session_timeout(cls, v: int) -> int:
        """Validate session timeout is at least 1 second."""
        if v < 1000:
            raise ValueError("kafka_session_timeout_ms must be >= 1000")
        return v

    @field_validator("kafka_max_poll_interval_ms")
    @classmethod
    def validate_max_poll_interval(cls, v: int) -> int:
        """Validate max poll interval is reasonable."""
        if v < 10000:
            raise ValueError("kafka_max_poll_interval_ms must be >= 10000")
        return v

    @field_validator("kafka_producer_acks")
    @classmethod
    def validate_producer_acks(cls, v: str) -> str:
        """Validate producer acknowledgment mode."""
        allowed = ["0", "1", "all"]
        if v not in allowed:
            raise ValueError(f"kafka_producer_acks must be one of {allowed}")
        return v

    @field_validator("kafka_producer_retries")
    @classmethod
    def validate_producer_retries(cls, v: int) -> int:
        """Validate producer retries is non-negative."""
        if v < 0:
            raise ValueError("kafka_producer_retries must be >= 0")
        return v

    # CORS Configuration
    cors_origins: List[str] = Field(
        default_factory=lambda: ["http://localhost:3000", "http://localhost:5173"],
        description="Allowed CORS origins",
        alias="CORS_ORIGINS",
    )

    @field_validator("cors_origins", mode="before")
    @classmethod
    def split_cors_origins(cls, v: str | List[str]) -> List[str]:
        if isinstance(v, str):
            return [origin.strip() for origin in v.split(",") if origin.strip()]
        return v

    # Logging Configuration
    log_level: str = Field(
        default="INFO",
        description="Logging level: DEBUG, INFO, WARNING, ERROR",
    )

    # Server Configuration
    host: str = Field(
        default="0.0.0.0",
        description="Server host address",
    )
    port: int = Field(
        default=8000,
        description="Server port number",
    )

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "case_sensitive": False,
    }
    
    def get_producer_config(self) -> dict:
        """
        Generate Kafka producer configuration dictionary.
        
        Returns:
            Dictionary with producer configuration for confluent_kafka
        """
        return {
            'bootstrap.servers': self.kafka_bootstrap_servers,
            'client.id': 'websocket-service-producer',
            'acks': self.kafka_producer_acks,
            'retries': self.kafka_producer_retries,
            'max.in.flight.requests.per.connection': 1,
        }
    
    def get_consumer_config(self) -> dict:
        """
        Generate Kafka consumer configuration dictionary.
        
        Returns:
            Dictionary with consumer configuration for confluent_kafka
        """
        return {
            'bootstrap.servers': "b-2.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092,b-1.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092",
            'group.id': self.kafka_consumer_group,
            'auto.offset.reset': self.kafka_auto_offset_reset,
            'enable.auto.commit': self.kafka_enable_auto_commit,
            'session.timeout.ms': self.kafka_session_timeout_ms,
            'max.poll.interval.ms': self.kafka_max_poll_interval_ms,
        }


# Create a global settings instance
settings = Settings()
