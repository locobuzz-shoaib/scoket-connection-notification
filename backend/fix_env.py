
content = """# Kafka Configuration
# URL of the Kafka broker (e.g., localhost:9092 for local development)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Kafka topic name for chat messages
KAFKA_TOPIC=chat-messages

# Kafka consumer group identifier for this service
KAFKA_CONSUMER_GROUP=websocket-service

# Advanced Kafka Consumer Configuration
# Consumer offset reset strategy: 'earliest' (from beginning) or 'latest' (new messages only)
KAFKA_AUTO_OFFSET_RESET=latest

# Consumer session timeout in milliseconds (must be >= 1000)
KAFKA_SESSION_TIMEOUT_MS=10000

# Maximum poll interval for consumer in milliseconds (must be >= 10000)
KAFKA_MAX_POLL_INTERVAL_MS=300000

# Enable automatic offset commits (true/false)
KAFKA_ENABLE_AUTO_COMMIT=true

# Advanced Kafka Producer Configuration
# Producer acknowledgment mode: '0' (no ack), '1' (leader only), 'all' (all replicas)
# Recommended: 'all' for production, '1' for development
KAFKA_PRODUCER_ACKS=all

# Number of producer retry attempts on failure (>= 0)
KAFKA_PRODUCER_RETRIES=3

# CORS Configuration
# Comma-separated list of allowed frontend origins
CORS_ORIGINS=["http://localhost:3000", "http://localhost:5173"]

# Logging Configuration
# Log verbosity level: DEBUG, INFO, WARNING, ERROR
LOG_LEVEL=INFO

# Server Configuration
# Host address to bind the server (0.0.0.0 for all interfaces)
HOST=0.0.0.0

# Port number for the server
PORT=8000
"""
with open(".env", "w") as f:
    f.write(content)
print("Fixed .env file")
