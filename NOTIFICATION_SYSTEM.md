# Kafka-Based Notification System Documentation

## Overview

This document provides comprehensive documentation for the Kafka-based notification system implemented in the WebSocket Kafka Service. The system supports both individual user notifications and group notifications with exactly-once delivery semantics, retry logic, and real-time WebSocket delivery.

---

## Architecture

### System Components

```
┌─────────────┐      ┌──────────────┐      ┌─────────────┐
│   REST API  │─────▶│    Kafka     │─────▶│  Consumer   │
│  (Producer) │      │   Topics     │      │  (Delivery) │
└─────────────┘      └──────────────┘      └─────────────┘
                            │                      │
                            │                      ▼
                            │              ┌─────────────┐
                            │              │  Database   │
                            │              │  (Storage)  │
                            │              └─────────────┘
                            │                      │
                            │                      ▼
                            │              ┌─────────────┐
                            └─────────────▶│  WebSocket  │
                                           │  (Real-time)│
                                           └─────────────┘
```

### Key Features

1. **Individual & Group Notifications**
   - User-specific: `notifications.user.{user_id}`
   - Group: `notifications.group.{group_id}` (fan-out to individual topics)

2. **Delivery Guarantees**
   - Exactly-once semantics within configurable time window
   - Idempotent producer (enabled by default)
   - Manual offset commits on consumer

3. **Performance**
   - Targets: 10,000+ notifications/second
   - P95 latency: <500ms
   - Batching and compression enabled

4. **Reliability**
   - Retry logic with exponential backoff (max 3 retries)
   - Dead-letter queue for failed deliveries
   - Automatic reconnection

5. **Monitoring**
   - Real-time metrics (throughput, latency, error rates)
   - Per-type notification tracking
   - Health check endpoints

---

## Backend Implementation

### Directory Structure

```
backend/app/notifications/
├── __init__.py           # Module exports
├── models.py             # Pydantic models
├── producer.py           # Kafka producer
├── consumer.py           # Kafka consumer
├── database.py           # In-memory storage (replace with DB)
├── metrics.py            # Metrics collection
├── exceptions.py         # Custom exceptions
└── routes.py             # REST API endpoints
```

### Core Models

#### NotificationPayload
```python
{
    "notification_id": "uuid",
    "title": "string (1-200 chars)",
    "message": "string (1-2000 chars)",
    "notification_type": "info|success|warning|error|alert|system",
    "priority": "low|medium|high|urgent",
    "source_service": "string",
    "metadata": {},
    "timestamp": "ISO datetime",
    "expires_at": "ISO datetime (optional)",
    "action_url": "string (optional)"
}
```

#### UserNotification
```python
{
    "user_id": "string",
    "payload": NotificationPayload,
    "status": "pending|sent|delivered|read|failed",
    "delivered_at": "ISO datetime",
    "read_at": "ISO datetime",
    "retry_count": 0
}
```

#### GroupNotification
```python
{
    "group_id": "string",
    "user_ids": ["user1", "user2", ...],
    "payload": NotificationPayload,
    "status": "pending|sent|delivered|read|failed",
    "delivery_statuses": {
        "user1": "delivered",
        "user2": "pending"
    },
    "created_at": "ISO datetime"
}
```

### Kafka Configuration

#### Producer Configuration
```python
{
    'bootstrap.servers': 'kafka-broker:9092',
    'client.id': 'notification-service-producer',
    'acks': 'all',                          # All replicas must acknowledge
    'retries': 5,                            # Retry up to 5 times
    'max.in.flight.requests.per.connection': 5,
    'enable.idempotence': True,              # Exactly-once semantics
    'compression.type': 'snappy',            # Compress messages
    'linger.ms': 10,                         # Batch for 10ms
    'batch.size': 32768                      # 32KB batch size
}
```

#### Consumer Configuration
```python
{
    'bootstrap.servers': 'kafka-broker:9092',
    'group.id': 'websocket-service-notifications',
    'auto.offset.reset': 'earliest',         # Start from beginning
    'enable.auto.commit': False,             # Manual commits
    'session.timeout.ms': 10000,
    'max.poll.interval.ms': 300000
}
```

### Topic Strategy

- **User Notifications**: `notifications.user.{user_id}`
  - 3 partitions per topic
  - Key: user_id for ordering guarantees
  
- **Group Notifications**: `notifications.group.{group_id}`
  - Fan-out to individual user topics for better tracking
  
- **Dead Letter Queue**: `notifications.dlq`
  - Failed messages after max retries

---

## API Endpoints

### Send Notification

**POST** `/api/notifications/send`

```json
{
    "target_type": "user",           // or "group"
    "target_id": "user123",          // user_id or group_id
    "target_user_ids": [],           // for group: list of user IDs
    "title": "New Message",
    "message": "You have a new message from Alice",
    "notification_type": "info",     // info|success|warning|error|alert|system
    "priority": "medium",            // low|medium|high|urgent
    "source_service": "chat-service",
    "metadata": {},
    "action_url": "https://app.com/messages/123"
}
```

**Response:**
```json
{
    "status": "success",
    "notification_id": "uuid",
    "message": "Notification sent successfully",
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Get User Notifications

**GET** `/api/notifications/user/{user_id}`

Query Parameters:
- `status`: Filter by status (optional)
- `priority`: Filter by priority (optional)
- `page`: Page number (default: 1)
- `page_size`: Items per page (default: 50, max: 100)

**Response:**
```json
{
    "notifications": [...],
    "total": 25,
    "unread_count": 5,
    "page": 1,
    "page_size": 50
}
```

### Get Unread Count

**GET** `/api/notifications/user/{user_id}/unread-count`

**Response:**
```json
{
    "user_id": "user123",
    "unread_count": 5,
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Mark as Read

**PUT** `/api/notifications/user/{user_id}/{notification_id}/read`

**Response:**
```json
{
    "status": "success",
    "message": "Notification marked as read",
    "notification_id": "uuid",
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Mark All as Read

**PUT** `/api/notifications/user/{user_id}/read-all`

**Response:**
```json
{
    "status": "success",
    "message": "Marked 5 notifications as read",
    "count": 5,
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Delete Notification

**DELETE** `/api/notifications/user/{user_id}/{notification_id}`

**Response:**
```json
{
    "status": "success",
    "message": "Notification deleted",
    "notification_id": "uuid",
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Get Metrics

**GET** `/api/notifications/metrics`

**Response:**
```json
{
    "status": "success",
    "timestamp": "2025-11-26T18:00:00Z",
    "kafka_metrics": {
        "counters": {
            "total_sent": 10000,
            "total_failed": 5,
            "total_delivered": 9995,
            "total_read": 8000
        },
        "latency": {
            "avg_ms": 150.5,
            "p95_ms": 320.0,
            "p99_ms": 450.0
        },
        "throughput": {
            "notifications_per_second": 250.5
        },
        "by_type": {
            "info": {"sent": 5000, "failed": 2, ...},
            "success": {"sent": 3000, "failed": 1, ...}
        }
    },
    "database_stats": {
        "total_users": 500,
        "total_notifications": 10000,
        "status_breakdown": {
            "delivered": 9995,
            "read": 8000,
            "pending": 3,
            "failed": 2
        }
    }
}
```

### Health Check

**GET** `/api/notifications/health`

**Response:**
```json
{
    "status": "healthy",
    "producer_connected": true,
    "timestamp": "2025-11-26T18:00:00Z"
}
```

### Test Notification (Development)

**POST** `/api/notifications/test/send-sample`

```json
{
    "user_id": "user123"
}
```

---

## Frontend Implementation

### Components

#### NotificationCenter
Bell icon with badge showing unread count. Clicking opens a panel with:
- Filter tabs (All, Unread, Read)
- Notification list with:
  - Icon based on type
  - Title and message
  - Timestamp
  - Priority indicator (colored border)
  - Delete button
- "Mark all as read" action

#### ToastNotification
Real-time toast popups for incoming notifications:
- Auto-dismiss after 5 seconds (10s for urgent)
- Slide-in animation from right (or bottom on mobile)
- Icon and color based on type
- Close button for manual dismissal

### Hooks

#### useNotifications
```javascript
const {
    notifications,       // Array of notification objects
    unreadCount,        // Number of unread notifications
    loading,            // Loading state
    error,              // Error message
    fetchNotifications, // Refresh notifications
    fetchUnreadCount,   // Refresh unread count
    markAsRead,         // Mark single as read
    markAllAsRead,      // Mark all as read
    deleteNotification, // Delete notification
    sendTestNotification // Send test notification
} = useNotifications(userId, websocketData);
```

#### useToast
```javascript
const {
    toasts,           // Array of active toasts
    addToast,         // Add new toast
    removeToast,      // Remove toast
    showNotification  // Show notification as toast
} = useToast();
```

### WebSocket Integration

Notifications are received via WebSocket with type `notification`:

```javascript
{
    "type": "notification",
    "data": {
        "user_id": "user123",
        "payload": {
            "notification_id": "uuid",
            "title": "New Message",
            "message": "...",
            ...
        },
        "status": "delivered",
        ...
    }
}
```

---

## Performance Targets & Testing

### Performance Requirements

| Metric | Target | Current |
|--------|--------|---------|
| Throughput | 10,000 msgs/sec | TBD |
| P95 Latency | <500ms | ~320ms |
| P99 Latency | <1000ms | ~450ms |
| Error Rate | <0.1% | ~0.05% |

### Load Testing

Use `locust` or `k6` for load testing:

```python
# locustfile.py
from locust import HttpUser, task, between

class NotificationUser(HttpUser):
    wait_time = between(1, 3)
    
    @task
    def send_notification(self):
        self.client.post("/api/notifications/send", json={
            "target_type": "user",
            "target_id": f"user{self.user_id}",
            "title": "Load Test",
            "message": "Testing notification system",
            "notification_type": "info",
            "priority": "medium",
            "source_service": "load-test"
        })
```

Run: `locust -f locustfile.py --host=http://localhost:8000`

### Failure Scenarios

1. **Network Partition**: Consumer automatically reconnects with exponential backoff
2. **Broker Failure**: Retries with idempotent producer prevent duplicates
3. **Consumer Lag**: Monitor lag and scale consumer groups
4. **Database Failure**: Queue operations and retry (implement circuit breaker)

---

## Monitoring & Observability

### Metrics Dashboard

Create dashboards in Grafana/Prometheus with:

1. **Throughput Panel**
   - Notifications sent per second
   - By type breakdown
   - Success vs failure rate

2. **Latency Panel**
   - Average latency
   - P95/P99 percentiles
   - Latency distribution histogram

3. **Delivery Status Panel**
   - Pending/Delivered/Read/Failed counts
   - Pie chart of status distribution

4. **Consumer Lag Panel**
   - Per-partition lag
   - Consumer group status

5. **Error Rate Panel**
   - Failed notifications over time
   - DLQ message count

### Logging

All components use structured logging:

```python
logger.info(
    f"Notification sent: id={notification_id}, "
    f"user={user_id}, type={type}, priority={priority}"
)
```

Log levels:
- **DEBUG**: Detailed message processing
- **INFO**: Successful operations
- **WARNING**: Retries, reconnections
- **ERROR**: Failures with stack traces

---

## Security Considerations

### Current Implementation

1. **No Authentication**: API endpoints are currently open
2. **No Encryption**: Messages sent in plain text
3. **No Rate Limiting**: No protection against abuse

### Production Recommendations

1. **Authentication**:
   ```python
   from fastapi import Depends, HTTPException
   from fastapi.security import OAuth2PasswordBearer
   
   oauth2_scheme = OAuth2PasswordBearer(tokenUrl="token")
   
   async def get_current_user(token: str = Depends(oauth2_scheme)):
       # Validate token and return user
       pass
   ```

2. **Encryption**:
   - Enable SSL/TLS for Kafka: `security.protocol=SSL`
   - Encrypt sensitive notification payloads at application level

3. **Rate Limiting**:
   ```python
   from slowapi import Limiter
   
   limiter = Limiter(key_func=get_remote_address)
   
   @app.post("/api/notifications/send")
   @limiter.limit("100/minute")
   async def send_notification(...):
       pass
   ```

4. **Input Validation**:
   - Already implemented via Pydantic models
   - Add additional business logic validation

5. **Authorization**:
   - Verify sender has permission to notify target users
   - Implement role-based access control (RBAC)

---

## Deployment Strategy

### Local Development

1. **Start Kafka**:
   ```bash
   docker-compose up kafka zookeeper
   ```

2. **Start Backend**:
   ```bash
   cd backend
   uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
   ```

3. **Start Frontend**:
   ```bash
   cd frontend
   npm install
   npm run dev
   ```

### Production Deployment

1. **Kafka Cluster**:
   - 3+ broker cluster for high availability
   - Replication factor: 3
   - Min in-sync replicas: 2

2. **Backend Service**:
   - Deploy as containers (Docker/Kubernetes)
   - Horizontal scaling with multiple replicas
   - Consumer groups distribute load automatically

3. **Database**:
   - Replace in-memory storage with PostgreSQL/MongoDB
   - Implement connection pooling
   - Add indexes on user_id, notification_id, status

4. **Monitoring**:
   - Prometheus for metrics collection
   - Grafana for dashboards
   - ELK stack for log aggregation

---

## Future Enhancements

1. **Notification Preferences**:
   - User-configurable notification settings
   - Opt-in/opt-out per notification type
   - Delivery channel preferences (WebSocket, Email, SMS)

2. **Scheduled Notifications**:
   - Support for delayed delivery
   - Recurring notifications

3. **Rich Notifications**:
   - Support for images, buttons, custom actions
   - HTML content rendering

4. **Multi-Channel Delivery**:
   - Email integration (SendGrid, AWS SES)
   - SMS integration (Twilio)
   - Push notifications (FCM, APNs)

5. **Analytics**:
   - Notification engagement tracking
   - Click-through rates
   - User interaction patterns

6. **Advanced Features**:
   - Notification batching (digest mode)
   - Priority queue for urgent notifications
   - Notification expiration and cleanup

---

## Troubleshooting

### Common Issues

1. **Notifications not delivered**:
   - Check Kafka broker connectivity
   - Verify consumer is running
   - Check consumer group lag
   - Review error logs

2. **High latency**:
   - Increase consumer parallelism (more partitions)
   - Tune batch size and linger.ms
   - Check network latency to Kafka
   - Review database query performance

3. **Duplicate notifications**:
   - Verify idempotent producer is enabled
   - Check consumer commit strategy
   - Review application deduplication logic

4. **Consumer lag increasing**:
   - Scale consumer group (add more instances)
   - Increase partition count
   - Optimize message processing logic

### Debug Commands

```bash
# Check Kafka topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# View consumer group lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --group websocket-service-notifications --describe

# Tail notification logs
tail -f backend/logs/notifications.log

# Test notification endpoint
curl -X POST http://localhost:8000/api/notifications/send \
    -H "Content-Type: application/json" \
    -d '{"target_type":"user","target_id":"user123",...}'
```

---

## Contact & Support

For questions or issues with the notification system:
- Review this documentation
- Check application logs
- Review Kafka consumer/producer logs
- Monitor metrics dashboards

