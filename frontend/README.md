# WebSocket Kafka Chat - Frontend

Minimal React 18.3.1 chat application with real-time WebSocket communication to FastAPI backend and Kafka message integration.

## Tech Stack

- **React 18.3.1**: UI library
- **Vite 6.x**: Build tool and dev server
- **Native WebSocket API**: Real-time communication
- **CSS3**: Styling (no external UI frameworks)

## Prerequisites

- Node.js 18+ and npm/yarn
- Backend service running on `http://localhost:8000` (see `backend/README.md`)

## Setup Instructions

1. Navigate to frontend directory:
   ```bash
   cd frontend
   ```

2. Install dependencies:
   ```bash
   npm install
   # or
   yarn install
   ```

3. Start development server:
   ```bash
   npm run dev
   # or
   yarn dev
   ```

4. Open browser at `http://localhost:5173`

## Project Structure

```
frontend/
├── src/
│   ├── components/       # React UI components
│   │   ├── ChatInterface.jsx
│   │   ├── ConnectionStatus.jsx
│   │   ├── MessageList.jsx
│   │   ├── MessageItem.jsx
│   │   └── MessageInput.jsx
│   ├── hooks/           # Custom React hooks
│   │   └── useWebSocket.js
│   ├── App.jsx          # Main application component
│   ├── main.jsx         # React entry point
│   └── index.css        # Global styles
├── index.html           # HTML entry point
├── vite.config.js       # Vite configuration
└── package.json         # Dependencies
```

## Features

- **Real-time Messaging**: WebSocket connection to backend
- **Auto-reconnection**: Exponential backoff strategy for robust connections
- **Connection Status**: Visual indicator of connection state
- **User Identity**: Auto-generated user ID and editable username
- **Message Validation**: Client-side validation before sending
- **Responsive Design**: Works on mobile and desktop
- **Modern UI**: Clean, minimal interface with smooth scrolling

## WebSocket Message Format

### Sending (Client → Server)
```json
{
  "user_id": "uuid-string",
  "username": "User123",
  "content": "Hello world",
  "message_type": "chat"
}
```

### Receiving (Server → Client)
```json
{
  "message_id": "uuid-string",
  "user_id": "uuid-string",
  "username": "User123",
  "content": "Hello world",
  "timestamp": "2023-01-01T12:00:00.000Z",
  "message_type": "chat"
}
```

## Configuration

- **WebSocket URL**: Defaults to `ws://localhost:8000/ws`. Currently hardcoded in `src/App.jsx`.
- **Port**: Runs on port 5173 by default (configured in `vite.config.js`).

## Troubleshooting

- **Connection failed**: Ensure backend is running on port 8000.
- **CORS errors**: Verify backend CORS settings include `http://localhost:5173`.
- **Messages not appearing**: Check browser console for WebSocket errors, verify Kafka is running and backend consumer is active.
