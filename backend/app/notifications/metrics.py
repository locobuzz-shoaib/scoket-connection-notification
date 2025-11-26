"""
Notification System Metrics

Tracks performance metrics for the notification system.
"""

import threading
from datetime import datetime
from typing import Dict, List, Optional
from dataclasses import dataclass, field


@dataclass
class MetricSnapshot:
    """Snapshot of metrics at a point in time."""
    timestamp: datetime
    total_sent: int
    total_failed: int
    total_delivered: int
    total_read: int
    avg_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    throughput_per_second: float


class NotificationMetrics:
    """
    Singleton metrics collector for notification system.
    
    Tracks:
    - Throughput (notifications per second)
    - Latency (p50, p95, p99)
    - Error rates
    - Delivery status counts
    """
    
    _instance: Optional["NotificationMetrics"] = None
    _lock: threading.Lock = threading.Lock()
    
    def __init__(self):
        """Initialize metrics collector."""
        if NotificationMetrics._instance is not None:
            raise RuntimeError("Use get_instance() to get the singleton instance")
        
        self._lock_data = threading.Lock()
        
        # Counters
        self.total_sent = 0
        self.total_failed = 0
        self.total_delivered = 0
        self.total_read = 0
        
        # Latency tracking (in milliseconds)
        self.latencies: List[float] = []
        self.max_latency_samples = 10000  # Keep last 10k samples
        
        # Throughput tracking
        self.start_time = datetime.utcnow()
        self.last_snapshot_time = datetime.utcnow()
        self.last_snapshot_count = 0
        
        # Per-type metrics
        self.metrics_by_type: Dict[str, Dict[str, int]] = {}
    
    @classmethod
    def get_instance(cls) -> "NotificationMetrics":
        """Get the singleton instance."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance
    
    def increment_sent(self, notification_type: str = None) -> None:
        """Increment sent counter."""
        with self._lock_data:
            self.total_sent += 1
            if notification_type:
                if notification_type not in self.metrics_by_type:
                    self.metrics_by_type[notification_type] = {
                        'sent': 0, 'failed': 0, 'delivered': 0, 'read': 0
                    }
                self.metrics_by_type[notification_type]['sent'] += 1
    
    def increment_failed(self, notification_type: str = None) -> None:
        """Increment failed counter."""
        with self._lock_data:
            self.total_failed += 1
            if notification_type:
                if notification_type not in self.metrics_by_type:
                    self.metrics_by_type[notification_type] = {
                        'sent': 0, 'failed': 0, 'delivered': 0, 'read': 0
                    }
                self.metrics_by_type[notification_type]['failed'] += 1
    
    def increment_delivered(self, notification_type: str = None) -> None:
        """Increment delivered counter."""
        with self._lock_data:
            self.total_delivered += 1
            if notification_type:
                if notification_type not in self.metrics_by_type:
                    self.metrics_by_type[notification_type] = {
                        'sent': 0, 'failed': 0, 'delivered': 0, 'read': 0
                    }
                self.metrics_by_type[notification_type]['delivered'] += 1
    
    def increment_read(self, notification_type: str = None) -> None:
        """Increment read counter."""
        with self._lock_data:
            self.total_read += 1
            if notification_type:
                if notification_type not in self.metrics_by_type:
                    self.metrics_by_type[notification_type] = {
                        'sent': 0, 'failed': 0, 'delivered': 0, 'read': 0
                    }
                self.metrics_by_type[notification_type]['read'] += 1
    
    def record_latency(self, latency_ms: float) -> None:
        """Record a latency measurement in milliseconds."""
        with self._lock_data:
            self.latencies.append(latency_ms)
            
            # Keep only recent samples to prevent memory growth
            if len(self.latencies) > self.max_latency_samples:
                self.latencies = self.latencies[-self.max_latency_samples:]
    
    def _calculate_percentile(self, percentile: float) -> float:
        """Calculate latency percentile."""
        if not self.latencies:
            return 0.0
        
        sorted_latencies = sorted(self.latencies)
        index = int(len(sorted_latencies) * (percentile / 100.0))
        index = min(index, len(sorted_latencies) - 1)
        return sorted_latencies[index]
    
    def get_snapshot(self) -> MetricSnapshot:
        """Get current metrics snapshot."""
        with self._lock_data:
            now = datetime.utcnow()
            elapsed_seconds = (now - self.start_time).total_seconds()
            
            # Calculate throughput
            throughput = self.total_sent / elapsed_seconds if elapsed_seconds > 0 else 0
            
            # Calculate latency metrics
            avg_latency = sum(self.latencies) / len(self.latencies) if self.latencies else 0
            p95_latency = self._calculate_percentile(95)
            p99_latency = self._calculate_percentile(99)
            
            return MetricSnapshot(
                timestamp=now,
                total_sent=self.total_sent,
                total_failed=self.total_failed,
                total_delivered=self.total_delivered,
                total_read=self.total_read,
                avg_latency_ms=avg_latency,
                p95_latency_ms=p95_latency,
                p99_latency_ms=p99_latency,
                throughput_per_second=throughput
            )
    
    def get_metrics_dict(self) -> Dict:
        """Get metrics as dictionary for API responses."""
        snapshot = self.get_snapshot()
        
        with self._lock_data:
            return {
                "timestamp": snapshot.timestamp.isoformat(),
                "counters": {
                    "total_sent": snapshot.total_sent,
                    "total_failed": snapshot.total_failed,
                    "total_delivered": snapshot.total_delivered,
                    "total_read": snapshot.total_read,
                },
                "latency": {
                    "avg_ms": round(snapshot.avg_latency_ms, 2),
                    "p95_ms": round(snapshot.p95_latency_ms, 2),
                    "p99_ms": round(snapshot.p99_latency_ms, 2),
                },
                "throughput": {
                    "notifications_per_second": round(snapshot.throughput_per_second, 2)
                },
                "by_type": self.metrics_by_type.copy()
            }
    
    def reset(self) -> None:
        """Reset all metrics (useful for testing)."""
        with self._lock_data:
            self.total_sent = 0
            self.total_failed = 0
            self.total_delivered = 0
            self.total_read = 0
            self.latencies = []
            self.start_time = datetime.utcnow()
            self.last_snapshot_time = datetime.utcnow()
            self.last_snapshot_count = 0
            self.metrics_by_type = {}
