# WebSocket Kafka Chat Service

A real-time chat application built with FastAPI, React, and Apache Kafka. This project demonstrates a scalable architecture where WebSocket connections are handled by FastAPI, and messages are broadcast across instances using Kafka as a message broker.

## Architecture

```mermaid
graph TD
    Client[React Frontend] <-->|WebSocket| API[FastAPI Backend]
    API <-->|Producer/Consumer| Kafka[Kafka Broker]
```

**Flow:**
1. **Frontend**: React app connects to FastAPI via WebSocket.
2. **Send**: User sends a message -> FastAPI receives it.
3. **Publish**: FastAPI validates and publishes the message to a Kafka topic.
4. **Consume**: FastAPI consumes the message from the Kafka topic.
5. **Broadcast**: FastAPI broadcasts the message to all connected WebSocket clients.
6. **Receive**: Frontend receives the message and updates the UI.

## Technology Stack

- **Backend**: Python 3.11, FastAPI 0.122.0, uvicorn 0.38.0, websockets 15.0.1, confluent-kafka 2.12.2
- **Frontend**: React 18.3.1, Vite 6.x
- **Message Broker**: Apache Kafka (plaintext protocol)

## Prerequisites

- **Python**: 3.11+
- **Node.js**: 18+
- **Package Manager**: `uv` (for Python), `npm` or `yarn` (for Node.js)
- **Kafka**: Access to a running Kafka broker (local or remote)

## Quick Start Guide

### 1. Kafka Setup

Ensure you have a Kafka broker running. You will need the **Broker URL** (e.g., `localhost:9092`) and a **Topic Name** (e.g., `chat-messages`).

**Create Topic (Linux/Mac):**
```bash
kafka-topics.sh --create --topic chat-messages --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

**Create Topic (Windows):**
```powershell
kafka-topics.bat --create --topic chat-messages --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 2. Backend Setup

Navigate to the `backend` directory:

```bash
cd backend
```

Create virtual environment and install dependencies:
```bash
uv venv
# Windows
.venv\Scripts\activate
# Linux/Mac
source .venv/bin/activate

uv pip install -e .
```

Configure environment variables:
```bash
cp .env.example .env
# Edit .env and set KAFKA_BOOTSTRAP_SERVERS and KAFKA_TOPIC
```

Run the server:
```bash
python run.py
# Server running at http://localhost:8000
```

### 3. Frontend Setup

Navigate to the `frontend` directory:

```bash
cd frontend
```

Install dependencies:
```bash
npm install
```

Run the development server:
```bash
npm run dev
# App running at http://localhost:5173
```

### 4. Testing

1. Open `http://localhost:5173` in multiple browser tabs.
2. Enter a username in each tab.
3. Send a message from one tab.
4. Verify that the message appears instantly in all other tabs.

## Project Structure

```
.
├── backend/                # FastAPI application
│   ├── app/                # Application source code
│   │   ├── kafka/          # Kafka producer/consumer logic
│   │   ├── websocket/      # WebSocket connection manager
│   │   ├── main.py         # App entry point
│   │   └── config.py       # Configuration settings
│   ├── run.py              # Convenience script to run server
│   └── pyproject.toml      # Python dependencies
│
├── frontend/               # React application
│   ├── src/
│   │   ├── components/     # React UI components
│   │   ├── hooks/          # Custom hooks (useWebSocket)
│   │   └── App.jsx         # Main component
│   └── vite.config.js      # Vite configuration
│
└── README.md               # This file
```

## Configuration

### Backend (.env)

| Variable | Description | Default |
|----------|-------------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker URL | `localhost:9092` |
| `KAFKA_TOPIC` | Kafka topic for chat messages | `chat-messages` |
| `KAFKA_CONSUMER_GROUP` | Kafka consumer group ID | `chat-group` |
| `CORS_ORIGINS` | Allowed CORS origins | `http://localhost:3000,http://localhost:5173` |

## API Documentation

- **WebSocket Endpoint**: `ws://localhost:8000/ws`
- **Health Check**: `GET /health`
- **Kafka Metadata**: `GET /admin/kafka/metadata`
- **Swagger UI**: `http://localhost:8000/docs`
- **ReDoc**: `http://localhost:8000/redoc`

## Troubleshooting

### Backend Issues
- **Server won't start**: Ensure Python 3.11+ is installed and the virtual environment is activated. Check `uv` installation.
- **Kafka Connection Error**: Verify `KAFKA_BOOTSTRAP_SERVERS` in `.env` matches your running Kafka broker. Ensure Kafka is accessible.

### Frontend Issues
- **App won't load**: Ensure Node.js 18+ is installed. Check if port 5173 is already in use.
- **WebSocket Connection Failed**:
    - Verify backend is running on port 8000.
    - Check browser console for errors.
    - Ensure `CORS_ORIGINS` in backend `.env` includes `http://localhost:5173`.

### General
- **Messages not appearing**:
    - Check if the Kafka topic exists.
    - Verify the backend consumer is running (check backend logs).
    - Ensure no firewall is blocking WebSocket or Kafka ports.

## Development Workflow

1. Start Kafka broker.
2. Start Backend (`python run.py` in `backend/`).
3. Start Frontend (`npm run dev` in `frontend/`).
4. Make changes to code; both Vite and uvicorn support hot-reloading (uvicorn requires restart for some changes, Vite is instant).

## Testing

- **WebSocket**: Use browser DevTools > Network > WS to inspect frames.
- **Kafka**: Use `kafka-console-consumer` to verify messages are reaching the topic.

## License

[MIT](LICENSE)
