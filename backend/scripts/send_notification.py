#!/usr/bin/env python3
"""
Notification Sender Script

A standalone script to send notifications directly to Kafka topics.
Uses the existing Kafka configuration from the application.

Usage:
    python scripts/send_notification.py --user USER_ID --title "Title" --message "Message"
    python scripts/send_notification.py --user user123 --title "Hello" --message "Test notification" --type success --priority high
    python scripts/send_notification.py --group group1 --users user1,user2,user3 --title "Team Update" --message "New feature!"

Run from backend directory:
    cd backend
    python scripts/send_notification.py --user testuser --title "Test" --message "Hello World"
"""

import sys
import os
import json
import argparse
from datetime import datetime
from uuid import uuid4

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# Configuration - matches app/config.py
DEFAULT_KAFKA_SERVERS = "b-2.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092,b-1.locobuzzuatmskcluster.4psd4m.c3.kafka.ap-south-1.amazonaws.com:9092"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_SERVERS)


def create_producer(kafka_servers: str = None):
    """Create a Kafka producer with the same config as the app."""
    servers = kafka_servers or KAFKA_BOOTSTRAP_SERVERS
    config = {
        'bootstrap.servers': servers,
        'client.id': 'notification-script-producer',
        'acks': 'all',
        'retries': 3,
        'enable.idempotence': True,
        'compression.type': 'snappy',
        'linger.ms': 5,
    }
    return Producer(config)


def ensure_topic_exists(topic_name: str, kafka_servers: str = None):
    """Create topic if it doesn't exist."""
    servers = kafka_servers or KAFKA_BOOTSTRAP_SERVERS
    admin = AdminClient({'bootstrap.servers': servers})
    
    # Check if topic exists
    metadata = admin.list_topics(timeout=5)
    if topic_name in metadata.topics:
        return True
    
    # Create topic
    new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
    futures = admin.create_topics([new_topic])
    
    for topic, future in futures.items():
        try:
            future.result()
            print(f"✅ Created topic: {topic}")
        except Exception as e:
            if "already exists" in str(e).lower():
                return True
            print(f"⚠️ Topic creation warning: {e}")
    
    return True


def create_notification_payload(
    title: str,
    message: str,
    notification_type: str = "info",
    priority: str = "medium",
    source_service: str = "script",
    action_url: str = None,
    metadata: dict = None
) -> dict:
    """Create a notification payload matching the app's model."""
    return {
        "notification_id": str(uuid4()),
        "title": title,
        "message": message,
        "notification_type": notification_type,
        "priority": priority,
        "source_service": source_service,
        "metadata": metadata or {},
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "expires_at": None,
        "action_url": action_url
    }


def create_user_notification(user_id: str, payload: dict) -> dict:
    """Create a user notification matching the app's model."""
    return {
        "user_id": user_id,
        "payload": payload,
        "status": "pending",
        "delivered_at": None,
        "read_at": None,
        "retry_count": 0
    }


def create_group_notification(group_id: str, user_ids: list, payload: dict) -> dict:
    """Create a group notification matching the app's model."""
    return {
        "group_id": group_id,
        "user_ids": user_ids,
        "payload": payload,
        "status": "pending",
        "delivery_statuses": {uid: "pending" for uid in user_ids},
        "created_at": datetime.utcnow().isoformat() + "Z"
    }


def delivery_callback(err, msg):
    """Callback for message delivery confirmation."""
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Message delivered to {msg.topic()} [partition {msg.partition()}] @ offset {msg.offset()}")


def send_user_notification(
    producer: Producer,
    user_id: str,
    title: str,
    message: str,
    notification_type: str = "info",
    priority: str = "medium",
    source_service: str = "script",
    action_url: str = None
):
    """Send a notification to a specific user."""
    
    # Shared notifications topic
    topic = "chat-messages"
    
    # Create payload
    payload = create_notification_payload(
        title=title,
        message=message,
        notification_type=notification_type,
        priority=priority,
        source_service=source_service,
        action_url=action_url
    )
    
    # Create notification
    notification = create_user_notification(user_id, payload)
    
    # Serialize to JSON
    message_bytes = json.dumps(notification).encode('utf-8')
    
    print(f"\n📤 Sending notification to user: {user_id}")
    print(f"   Topic: {topic} (shared)")
    print(f"   Title: {title}")
    print(f"   Message: {message}")
    print(f"   Type: {notification_type}")
    print(f"   Priority: {priority}")
    print(f"   ID: {payload['notification_id']}")
    
    # Send message
    producer.produce(
        topic=topic,
        key=user_id.encode('utf-8'),
        value=message_bytes,
        callback=delivery_callback
    )
    
    # Wait for delivery
    producer.flush(timeout=10)
    
    return payload['notification_id']


def send_group_notification(
    producer: Producer,
    group_id: str,
    user_ids: list,
    title: str,
    message: str,
    notification_type: str = "info",
    priority: str = "medium",
    source_service: str = "script"
):
    """Send a notification to a group of users."""
    
    # Create payload
    payload = create_notification_payload(
        title=title,
        message=message,
        notification_type=notification_type,
        priority=priority,
        source_service=source_service
    )
    
    print(f"\n📤 Sending group notification")
    print(f"   Group: {group_id}")
    print(f"   Users: {', '.join(user_ids)}")
    print(f"   Title: {title}")
    print(f"   ID: {payload['notification_id']}")
    
    # Fan-out as multiple messages on shared topic
    topic = "chat-messages"
    for user_id in user_ids:
        notification = create_user_notification(user_id, payload)
        message_bytes = json.dumps(notification).encode('utf-8')
        
        producer.produce(
            topic=topic,
            key=user_id.encode('utf-8'),
            value=message_bytes,
            callback=delivery_callback
        )
    
    # Wait for all deliveries
    producer.flush(timeout=10)
    
    return payload['notification_id']


def interactive_mode(producer: Producer):
    """Interactive mode for sending notifications."""
    print("\n🔔 Interactive Notification Sender")
    print("=" * 40)
    
    while True:
        print("\nOptions:")
        print("  1. Send user notification")
        print("  2. Send group notification")
        print("  3. Send test notification (quick)")
        print("  4. Exit")
        
        choice = input("\nChoice (1-4): ").strip()
        
        if choice == "1":
            user_id = input("User ID: ").strip()
            title = input("Title: ").strip()
            message = input("Message: ").strip()
            notif_type = input("Type (info/success/warning/error) [info]: ").strip() or "info"
            priority = input("Priority (low/medium/high/urgent) [medium]: ").strip() or "medium"
            
            send_user_notification(producer, user_id, title, message, notif_type, priority)
            
        elif choice == "2":
            group_id = input("Group ID: ").strip()
            users = input("User IDs (comma-separated): ").strip()
            user_ids = [u.strip() for u in users.split(",")]
            title = input("Title: ").strip()
            message = input("Message: ").strip()
            
            send_group_notification(producer, group_id, user_ids, title, message)
            
        elif choice == "3":
            user_id = input("User ID [testuser]: ").strip() or "testuser"
            send_user_notification(
                producer,
                user_id,
                "Test Notification",
                f"This is a test notification sent at {datetime.now().strftime('%H:%M:%S')}",
                "info",
                "medium"
            )
            
        elif choice == "4":
            print("👋 Goodbye!")
            break
        else:
            print("Invalid choice, try again.")


def main():
    parser = argparse.ArgumentParser(
        description="Send notifications to Kafka topics",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Send to a user
  python send_notification.py --user user123 --title "Hello" --message "Test message"
  
  # Send with type and priority
  python send_notification.py --user user123 --title "Alert" --message "Important!" --type warning --priority high
  
  # Send to a group
  python send_notification.py --group team1 --users user1,user2,user3 --title "Update" --message "New feature!"
  
  # Interactive mode
  python send_notification.py --interactive
        """
    )
    
    parser.add_argument("--user", "-u", help="Target user ID")
    parser.add_argument("--group", "-g", help="Target group ID")
    parser.add_argument("--users", help="Comma-separated user IDs for group notification")
    parser.add_argument("--title", "-t", help="Notification title")
    parser.add_argument("--message", "-m", help="Notification message")
    parser.add_argument("--type", choices=["info", "success", "warning", "error", "alert", "system"], 
                       default="info", help="Notification type (default: info)")
    parser.add_argument("--priority", "-p", choices=["low", "medium", "high", "urgent"],
                       default="medium", help="Priority level (default: medium)")
    parser.add_argument("--source", "-s", default="script", help="Source service name")
    parser.add_argument("--url", help="Action URL")
    parser.add_argument("--interactive", "-i", action="store_true", help="Interactive mode")
    parser.add_argument("--kafka", "-k", default=None, 
                       help="Kafka bootstrap servers (default: from env or localhost:9092)")
    
    args = parser.parse_args()
    
    # Use provided kafka servers or default
    kafka_servers = args.kafka or KAFKA_BOOTSTRAP_SERVERS
    
    print(f"🔌 Connecting to Kafka at {kafka_servers}...")
    
    try:
        producer = create_producer(kafka_servers)
        print("✅ Producer connected!")
    except Exception as e:
        print(f"❌ Failed to connect to Kafka: {e}")
        sys.exit(1)
    
    try:
        if args.interactive:
            interactive_mode(producer)
        elif args.user:
            if not args.title or not args.message:
                print("❌ Error: --title and --message are required")
                sys.exit(1)
            
            notification_id = send_user_notification(
                producer,
                args.user,
                args.title,
                args.message,
                args.type,
                args.priority,
                args.source,
                args.url
            )
            print(f"\n✅ Notification sent! ID: {notification_id}")
            
        elif args.group:
            if not args.users or not args.title or not args.message:
                print("❌ Error: --users, --title, and --message are required for group notifications")
                sys.exit(1)
            
            user_ids = [u.strip() for u in args.users.split(",")]
            notification_id = send_group_notification(
                producer,
                args.group,
                user_ids,
                args.title,
                args.message,
                args.type,
                args.priority,
                args.source
            )
            print(f"\n✅ Group notification sent! ID: {notification_id}")
            
        else:
            # No arguments - show help or run quick test
            print("\n📋 No arguments provided. Running quick test...")
            print("   (Use --help for all options, or --interactive for interactive mode)\n")
            
            test_user = "testuser"
            notification_id = send_user_notification(
                producer,
                test_user,
                "Quick Test",
                f"Test notification sent at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
                "info",
                "medium",
                "test-script"
            )
            print(f"\n✅ Test notification sent to '{test_user}'! ID: {notification_id}")
            print(f"\n💡 Tip: Start the backend server to see this notification delivered via WebSocket")
            
    except KeyboardInterrupt:
        print("\n\n👋 Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
