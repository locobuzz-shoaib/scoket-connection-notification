# WebSocket Kafka Backend Service

A FastAPI-based WebSocket service with Confluent Kafka integration for real-time chat applications.

## Technology Stack

- **Python**: 3.11
- **FastAPI**: 0.122.0
- **Uvicorn**: 0.38.0
- **WebSockets**: 15.0.1
- **Confluent Kafka**: 2.12.2
- **Pydantic**: 2.10.5
- **Pydantic Settings**: 2.7.0

## Prerequisites

- Python 3.11 installed on your system
- `uv` package manager installed: `pip install uv`
- Kafka broker accessible via plaintext protocol (no SSL required for development)

## Setup Instructions

### 1. Create Virtual Environment

```bash
uv venv --python 3.11
```

This creates a `.venv` directory with Python 3.11.

### 2. Activate Virtual Environment

**Windows:**
```bash
.venv\Scripts\activate
```

**Linux/Mac:**
```bash
source .venv/bin/activate
```

### 3. Install Dependencies

```bash
uv pip install -e .
```

This installs all dependencies from `pyproject.toml` in editable mode.

### 4. Configure Environment

Copy the example environment file and update with your settings:

```bash
cp .env.example .env
```

Edit `.env` and update:
- `KAFKA_BOOTSTRAP_SERVERS`: Your Kafka broker URL
- Other settings as needed for your environment

### 5. Run the Application

**Development Mode (with auto-reload):**
```bash
python run.py
```

Or using uvicorn directly:
```bash
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

**Production Mode:**
```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 4
```

## Kafka Integration

### Overview

The service integrates with Apache Kafka for distributed message streaming and real-time chat functionality. The Kafka module provides:

- **KafkaProducer**: Singleton producer for sending messages to Kafka topics
- **KafkaConsumer**: Background consumer for processing messages from Kafka topics
- **ChatMessage**: Pydantic models for type-safe message serialization
- **Automatic Reconnection**: Exponential backoff retry logic for resilient connections
- **Graceful Shutdown**: Proper cleanup of Kafka resources on application shutdown

### Message Flow Architecture

```
Client → WebSocket → FastAPI App → Kafka Producer → Kafka Broker
                                                         ↓
Client ← WebSocket ← FastAPI App ← Kafka Consumer ← Kafka Broker
```

The producer uses a **singleton pattern** for thread-safe message production, while the consumer runs as a **background asyncio task** that continuously polls for new messages.

### Kafka Setup Instructions

#### Prerequisites

1. **Kafka Broker**: You need a running Kafka broker accessible via plaintext protocol (no SSL required for development).

2. **Install Kafka** (if running locally):
   - Download from [Apache Kafka](https://kafka.apache.org/downloads)
   - Or use Docker:
     ```bash
     docker run -d --name kafka -p 9092:9092 \
       -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
       -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
       -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
       wurstmeister/kafka
     ```

#### Configuration

1. **Update .env file**:
   ```bash
   KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   KAFKA_TOPIC=chat-messages
   KAFKA_CONSUMER_GROUP=websocket-service
   ```

2. **Create Kafka Topic**:
   ```bash
   kafka-topics.sh --create \
     --topic chat-messages \
     --bootstrap-server localhost:9092 \
     --partitions 3 \
     --replication-factor 1
   ```
   
   **Windows:**
   ```bash
   kafka-topics.bat --create --topic chat-messages --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   ```

3. **Verify Topic Creation**:
   ```bash
   kafka-topics.sh --list --bootstrap-server localhost:9092
   ```

#### Testing Connectivity

**Test Producer**:
```bash
kafka-console-producer.sh --topic chat-messages --bootstrap-server localhost:9092
```

**Test Consumer**:
```bash
kafka-console-consumer.sh --topic chat-messages --bootstrap-server localhost:9092 --from-beginning
```

### Usage Examples

#### Sending Messages (Producer)

```python
from app.kafka import KafkaProducer
from app.kafka.utils import create_chat_message

# Get producer instance (singleton)
producer = KafkaProducer.get_instance()

# Connect with automatic retry (3 attempts with exponential backoff)
producer.connect()  # Optional: connect(max_retries=5, initial_delay=2.0)

# Create and send a message
# Note: username allows alphanumeric, spaces, underscores, hyphens, periods
message = create_chat_message(
    user_id="user123",
    username="John Doe",  # Display names with spaces are allowed
    content="Hello, Kafka!",
    message_type="chat"
)

await producer.send_message(message)
```

**Producer Retry Behavior:**
- **Connection**: Automatic retry with exponential backoff (default: 3 attempts, 1s initial delay)
- **Message Production**: Relies on Confluent Kafka client's internal retry mechanism configured via `KAFKA_PRODUCER_RETRIES` (default: 3 retries)
- For critical operations requiring application-level retry beyond client retries, implement custom retry logic in your calling code

#### Consuming Messages (Consumer)

```python
from app.kafka import KafkaConsumer, ChatMessage

# Define callback function
async def handle_message(message: ChatMessage):
    print(f"Received: {message.content} from {message.username}")
    # Broadcast to WebSocket clients, save to database, etc.

# Initialize consumer
consumer = KafkaConsumer(callback=handle_message)
consumer.connect()

# Start consuming in background
task = consumer.start_background_task()
```

#### Error Handling

```python
from app.kafka import KafkaProducerError, KafkaConnectionError

try:
    producer = KafkaProducer.get_instance()
    producer.connect()
except KafkaConnectionError as e:
    logger.error(f"Failed to connect: {e}")
    # Handle connection failure
```

### Advanced Configuration

All Kafka settings can be configured via environment variables:

| Variable | Description | Default | Valid Values |
|----------|-------------|---------|--------------|
| `KAFKA_AUTO_OFFSET_RESET` | Consumer offset reset strategy | `latest` | `earliest`, `latest` |
| `KAFKA_SESSION_TIMEOUT_MS` | Consumer session timeout | `10000` | >= 1000 |
| `KAFKA_MAX_POLL_INTERVAL_MS` | Max poll interval | `300000` | >= 10000 |
| `KAFKA_ENABLE_AUTO_COMMIT` | Auto-commit offsets | `true` | `true`, `false` |
| `KAFKA_PRODUCER_ACKS` | Producer acknowledgment mode | `all` | `0`, `1`, `all` |
| `KAFKA_PRODUCER_RETRIES` | Producer retry attempts | `3` | >= 0 |

**Recommendations**:
- **Development**: Use `KAFKA_PRODUCER_ACKS=1` for faster throughput
- **Production**: Use `KAFKA_PRODUCER_ACKS=all` for guaranteed delivery
- **Offset Reset**: Use `latest` to avoid processing old messages on startup

### Troubleshooting

#### Connection Refused

**Error**: `Failed to connect to Kafka broker`

**Solutions**:
1. Verify Kafka is running: `netstat -an | grep 9092` (Linux/Mac) or `netstat -an | findstr 9092` (Windows)
2. Check `KAFKA_BOOTSTRAP_SERVERS` in `.env` matches your broker address
3. Ensure no firewall blocking port 9092
4. Check Kafka logs for errors

#### Topic Does Not Exist

**Error**: `Unknown topic or partition`

**Solutions**:
1. Create topic manually (see Kafka Setup Instructions above)
2. Enable auto-topic creation in Kafka broker config:
   ```properties
   auto.create.topics.enable=true
   ```

#### Consumer Not Receiving Messages

**Possible Causes**:
1. **Offset Position**: Consumer started with `auto.offset.reset=latest` and no new messages sent
   - Solution: Change to `earliest` or send new messages
2. **Consumer Group**: Different consumer group won't see messages from before it joined
   - Solution: Reset consumer group offset or use a new group
3. **Connection Issues**: Check logs for reconnection attempts
   - Solution: Verify network connectivity and broker health

#### Message Deserialization Errors

**Error**: `Failed to deserialize JSON to ChatMessage`

**Solutions**:
1. Verify message format matches `ChatMessage` schema
2. Check for required fields: `user_id`, `username`, `content`
3. Review Kafka topic with console consumer to inspect raw messages

### Kafka Module Architecture

```
app/kafka/
├── __init__.py          # Package exports
├── exceptions.py        # Custom exceptions (KafkaConnectionError, etc.)
├── models.py           # Pydantic models (ChatMessage, KafkaMessage)
├── producer.py         # KafkaProducer singleton class
├── consumer.py         # KafkaConsumer with background task support
└── utils.py            # Helper functions (create_message, validate, etc.)
```

**Key Design Patterns**:
- **Singleton Producer**: Ensures single producer instance for thread-safe operations
- **Background Consumer**: Runs as asyncio task, non-blocking message polling
- **Exponential Backoff**: Automatic reconnection with increasing delays (1s → 60s)
- **Graceful Degradation**: App starts even if Kafka unavailable, logs warnings

### Performance Tuning

For high-throughput scenarios:

1. **Increase Partitions**:
   ```bash
   kafka-topics.sh --alter --topic chat-messages --partitions 10 --bootstrap-server localhost:9092
   ```

2. **Tune Consumer Poll Interval**:
   ```bash
   KAFKA_MAX_POLL_INTERVAL_MS=600000  # 10 minutes for batch processing
   ```

3. **Adjust Producer Batching**:
   Modify `producer.py` config to add:
   ```python
   'linger.ms': 10,  # Wait 10ms for batch
   'batch.size': 16384,  # 16KB batch size
   ```

4. **Use Multiple Consumers**:
   Deploy multiple instances with same `KAFKA_CONSUMER_GROUP` for parallel processing

## API Endpoints

### `GET /`
Welcome message and service information.

**Response:**
```json
{
  "message": "WebSocket Kafka Service",
  "version": "0.1.0",
  "endpoints": {
    "health": "/health",
    "health_deep": "/health?deep_check=true",
    "kafka_metadata": "/admin/kafka/metadata",
    "docs": "/docs",
    "redoc": "/redoc"
  }
}
```

### `GET /health`
Health check endpoint for monitoring and container orchestration.

**Query Parameters:**
- `deep_check` (optional, boolean): If `true`, performs actual Kafka broker connectivity test (slower, default: `false`)

**Fast Check Response (default):**
```json
{
  "status": "healthy",
  "timestamp": "2025-11-26T17:24:15.123456",
  "service": "websocket-kafka-backend",
  "version": "0.1.0",
  "kafka_connected": true,
  "kafka_producer_healthy": true,
  "kafka_consumer_healthy": true,
  "websocket_connections": 5
}
```

**Deep Check Response** (`GET /health?deep_check=true`):
```json
{
  "status": "healthy",
  "timestamp": "2025-11-26T17:24:15.123456",
  "service": "websocket-kafka-backend",
  "version": "0.1.0",
  "kafka_connected": true,
  "kafka_producer_healthy": true,
  "kafka_consumer_healthy": true,
  "websocket_connections": 5,
  "deep_check": {
    "broker_reachable": true,
    "broker_url": "localhost:9092",
    "error": null
  }
}
```

**Usage:**
- **Fast Check**: Use for frequent health polling (Kubernetes liveness/readiness probes)
- **Deep Check**: Use for detailed diagnostics or one-time validation

### `GET /admin/kafka/metadata`
Admin endpoint to retrieve Kafka broker metadata for debugging and monitoring.

**Response (Success):**
```json
{
  "status": "success",
  "timestamp": "2025-11-26T17:24:15.123456",
  "kafka_metadata": {
    "broker_id": 0,
    "broker_name": "localhost:9092",
    "topics": ["chat-messages", "__consumer_offsets"],
    "topics_info": {
      "chat-messages": {
        "partitions": 3,
        "error": null
      }
    }
  }
}
```

**Response (Error):**
```json
{
  "status": "error",
  "timestamp": "2025-11-26T17:24:15.123456",
  "error": "Failed to connect to broker",
  "message": "Failed to retrieve Kafka metadata"
}
```

**Usage:**
- Verify topic configuration and partition count
- Debug connection issues
- Monitor broker health

### ChatMessage Validation Rules

The `ChatMessage` model enforces the following validation:

**Username Field:**
- Allowed characters: alphanumeric, spaces, underscores (`_`), hyphens (`-`), periods (`.`)
- Cannot start or end with whitespace
- Length: 1-50 characters
- Examples: `"John Doe"`, `"user_123"`, `"alice.smith"`, `"bob-jones"`

**Content Field:**
- Cannot be empty or whitespace-only
- Length: 1-5000 characters

**Message Type:**
- Must be one of: `"chat"`, `"notification"`, `"system"`

**Note:** Incoming usernames should be validated or normalized to match these rules before creating `ChatMessage` instances.

## WebSocket Endpoint

### Overview

The WebSocket endpoint provides real-time bidirectional communication for the chat service. Messages sent by clients are published to Kafka and then broadcasted to all connected WebSocket clients.

**Endpoint URL:**
```
ws://localhost:8000/ws
wss://your-domain.com/ws  (for production with SSL)
```

### Message Flow

```
Client A → WebSocket → FastAPI → Kafka Producer → Kafka Broker
                                                         ↓
All Clients ← WebSocket ← FastAPI ← Kafka Consumer ← Kafka Broker
```

1. Client connects to `/ws` and receives a welcome message
2. Client sends JSON message with `user_id`, `username`, `content`
3. Server validates message and publishes to Kafka
4. Kafka consumer receives message and broadcasts to all connected WebSocket clients
5. All clients receive the message in real-time

### Connection Lifecycle

#### 1. Connect to WebSocket

The server accepts the connection and sends a welcome message:

**Welcome Message (server → client):**
```json
{
  "type": "connection",
  "connection_id": "550e8400-e29b-41d4-a716-446655440000",
  "message": "Connected to WebSocket Chat Service",
  "active_connections": 5
}
```

#### 2. Send Messages (client → server)

**Client Message Format:**
```json
{
  "user_id": "user123",
  "username": "John Doe",
  "content": "Hello, everyone!",
  "message_type": "chat"
}
```

**Required Fields:**
- `user_id` (string, 1-100 chars): Unique user identifier
- `username` (string, 1-50 chars): Username/display name (alphanumeric, spaces, `_`, `-`, `.`)
- `content` (string, 1-5000 chars): Message content (non-empty)
- `message_type` (string, optional): Type of message (`"chat"`, `"notification"`, `"system"`, default: `"chat"`)

**Acknowledgment Response (server → client):**
```json
{
  "type": "ack",
  "message_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "published"
}
```

#### 3. Receive Broadcast Messages (server → client)

When any client sends a message, all connected clients receive:

**Broadcast Message Format:**
```json
{
  "message_id": "123e4567-e89b-12d3-a456-426614174000",
  "user_id": "user123",
  "username": "John Doe",
  "content": "Hello, everyone!",
  "timestamp": "2025-11-26T17:30:00.123456",
  "message_type": "chat"
}
```

#### 4. Error Responses (server → client)

**Validation Error:**
```json
{
  "type": "error",
  "error": "Message validation failed",
  "details": [
    {
      "loc": ["username"],
      "msg": "Username cannot start or end with whitespace",
      "type": "value_error"
    }
  ]
}
```

**Kafka Error:**
```json
{
  "type": "error",
  "error": "Failed to publish message to Kafka",
  "details": "Producer not available"
}
```

#### 5. Disconnect

Connection is automatically cleaned up when client disconnects or encounters an error.

### Usage Examples

#### JavaScript (Browser)

```javascript
// Connect to WebSocket
const ws = new WebSocket('ws://localhost:8000/ws');

// Handle connection open
ws.onopen = () => {
  console.log('Connected to chat service');
  
  // Send a message
  const message = {
    user_id: 'user123',
    username: 'John Doe',
    content: 'Hello from browser!',
    message_type: 'chat'
  };
  ws.send(JSON.stringify(message));
};

// Handle incoming messages
ws.onmessage = (event) => {
  const data = JSON.parse(event.data);
  console.log('Received:', data);
  
  if (data.type === 'connection') {
    console.log(`Connected with ID: ${data.connection_id}`);
  } else if (data.type === 'ack') {
    console.log(`Message ${data.message_id} acknowledged`);
  } else if (data.type === 'error') {
    console.error('Error:', data.error, data.details);
  } else {
    // Broadcast message from another user
    displayMessage(data);
  }
};

// Handle errors
ws.onerror = (error) => {
  console.error('WebSocket error:', error);
};

// Handle close
ws.onclose = () => {
  console.log('Disconnected from chat service');
};

// Function to display message in UI
function displayMessage(msg) {
  const messageElement = document.createElement('div');
  messageElement.innerHTML = `
    <strong>${msg.username}</strong> 
    <span>${new Date(msg.timestamp).toLocaleTimeString()}</span>
    <p>${msg.content}</p>
  `;
  document.getElementById('messages').appendChild(messageElement);
}
```

#### Python (websockets library)

```python
import asyncio
import json
import websockets

async def chat_client():
    uri = "ws://localhost:8000/ws"
    
    async with websockets.connect(uri) as websocket:
        # Receive welcome message
        welcome = await websocket.recv()
        print(f"Welcome: {welcome}")
        
        # Send a message
        message = {
            "user_id": "user456",
            "username": "Python Client",
            "content": "Hello from Python!",
            "message_type": "chat"
        }
        await websocket.send(json.dumps(message))
        print(f"Sent: {message}")
        
        # Listen for messages
        while True:
            try:
                response = await websocket.recv()
                data = json.loads(response)
                print(f"Received: {data}")
            except websockets.exceptions.ConnectionClosed:
                print("Connection closed")
                break

# Run the client
asyncio.run(chat_client())
```

#### Using `websocat` (Command Line)

```bash
# Install websocat: https://github.com/vi/websocat

# Connect to WebSocket
websocat ws://localhost:8000/ws

# Then type JSON messages:
{"user_id": "user789", "username": "CLI User", "content": "Testing from terminal", "message_type": "chat"}
```

### Testing the WebSocket Endpoint

#### Option 1: Browser Console

```javascript
const ws = new WebSocket('ws://localhost:8000/ws');
ws.onmessage = (e) => console.log(JSON.parse(e.data));
ws.send('{"user_id":"test","username":"Tester","content":"Hello!","message_type":"chat"}');
```

#### Option 2: Python Script

Save the Python example above as `test_websocket.py` and run:

```bash
python test_websocket.py
```

#### Option 3: Online WebSocket Tester

Use online tools like [websocket.org](https://www.websocket.org/echo.html) or browser extensions to test the endpoint.

### Production Considerations

For production deployments, consider implementing:

1. **Authentication**: Add authentication middleware to verify user identity
2. **Rate Limiting**: Limit messages per connection (e.g., 10 messages/second)
3. **Message Size Limits**: Enforce maximum message size (currently 5000 chars)
4. **Connection Timeouts**: Auto-disconnect idle connections
5. **Reconnection Logic**: Client-side automatic reconnection with exponential backoff
6. **SSL/TLS**: Use `wss://` protocol with proper certificates
7. **Load Balancing**: Use sticky sessions or Redis for multi-instance deployments
8. **Monitoring**: Track active connections, message throughput, errors

## Configuration

All configuration is managed through environment variables. Available settings:

| Variable | Description | Default |
|----------|-------------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker URL | `localhost:9092` |
| `KAFKA_TOPIC` | Kafka topic name for chat messages | `chat-messages` |
| `KAFKA_CONSUMER_GROUP` | Kafka consumer group identifier | `websocket-service` |
| `KAFKA_AUTO_OFFSET_RESET` | Consumer offset reset strategy (earliest/latest) | `latest` |
| `KAFKA_SESSION_TIMEOUT_MS` | Consumer session timeout in milliseconds | `10000` |
| `KAFKA_MAX_POLL_INTERVAL_MS` | Maximum poll interval for consumer | `300000` |
| `KAFKA_ENABLE_AUTO_COMMIT` | Enable automatic offset commits | `true` |
| `KAFKA_PRODUCER_ACKS` | Producer acknowledgment mode (0/1/all) | `all` |
| `KAFKA_PRODUCER_RETRIES` | Number of producer retry attempts | `3` |
| `CORS_ORIGINS` | Comma-separated list of allowed origins | `http://localhost:3000,http://localhost:5173` |
| `LOG_LEVEL` | Logging verbosity (DEBUG, INFO, WARNING, ERROR) | `INFO` |
| `HOST` | Server bind address | `0.0.0.0` |
| `PORT` | Server port number | `8000` |

## Project Structure

```
backend/
├── app/
│   ├── __init__.py           # Package marker
│   ├── main.py              # FastAPI application entry point
│   ├── config.py            # Configuration management with Pydantic
│   ├── logging_config.py    # Centralized logging setup
│   ├── kafka/               # Kafka integration module
│   │   ├── __init__.py      # Package exports
│   │   ├── exceptions.py    # Custom Kafka exceptions
│   │   ├── models.py        # Pydantic message models
│   │   ├── producer.py      # Kafka producer (singleton)
│   │   ├── consumer.py      # Kafka consumer (background task)
│   │   └── utils.py         # Helper utilities
│   └── websocket/           # WebSocket integration module
│       ├── __init__.py      # Package exports
│       ├── exceptions.py    # Custom WebSocket exceptions
│       ├── models.py        # WebSocket message models
│       ├── manager.py       # Connection manager (singleton)
│       └── routes.py        # WebSocket endpoint routes
├── pyproject.toml           # Project dependencies and metadata
├── .env.example             # Environment variable template
├── .python-version          # Python version specification for uv
├── .gitignore              # Git ignore rules
├── run.py                  # Convenience script to run the app
└── README.md               # This file
```

## Development Notes

- **CORS**: Configured for local development with ports 3000 (React) and 5173 (Vite). Update `CORS_ORIGINS` in `.env` for production.
- **Logging**: Adjust `LOG_LEVEL` environment variable to control verbosity (DEBUG for development, INFO for production).
- **Health Check**: The `/health` endpoint is useful for Docker health checks and Kubernetes probes.
- **Auto-reload**: The `run.py` script enables auto-reload for development convenience.

## Next Steps

This implementation includes the FastAPI foundation, Kafka integration, and WebSocket real-time communication. Upcoming phases:

1. ~~**Phase 1**: FastAPI foundation and configuration~~ ✅ Complete
2. ~~**Phase 2**: Kafka producer/consumer integration~~ ✅ Complete  
3. ~~**Phase 3**: WebSocket endpoint implementation~~ ✅ Complete
4. **Phase 4**: Frontend integration and end-to-end testing

## API Documentation

Once the server is running, interactive API documentation is available at:

- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc
