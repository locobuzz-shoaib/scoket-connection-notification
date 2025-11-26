import React, { useState } from 'react';
import './NotificationCenter.css';

/**
 * NotificationCenter Component
 * 
 * Displays a list of notifications with filtering, marking as read, and deletion.
 * 
 * @param {Object} props
 * @param {Array} props.notifications - Array of notification objects
 * @param {number} props.unreadCount - Count of unread notifications
 * @param {Function} props.markAsRead - Function to mark a notification as read
 * @param {Function} props.markAllAsRead - Function to mark all notifications as read
 * @param {Function} props.deleteNotification - Function to delete a notification
 * @param {boolean} props.loading - Loading state
 */
const NotificationCenter = ({
    notifications = [],
    unreadCount = 0,
    markAsRead,
    markAllAsRead,
    deleteNotification,
    loading = false
}) => {
    const [isOpen, setIsOpen] = useState(false);
    const [filter, setFilter] = useState('all'); // 'all', 'unread', 'read'

    /**
     * Toggle notification center visibility
     */
    const toggleCenter = () => {
        setIsOpen(!isOpen);
    };

    /**
     * Get filtered notifications based on current filter
     */
    const getFilteredNotifications = () => {
        if (filter === 'unread') {
            return notifications.filter(n => n.status !== 'read');
        } else if (filter === 'read') {
            return notifications.filter(n => n.status === 'read');
        }
        return notifications;
    };

    /**
     * Get notification icon based on type
     */
    const getNotificationIcon = (type) => {
        switch (type) {
            case 'success':
                return '✓';
            case 'warning':
                return '⚠';
            case 'error':
                return '✕';
            case 'info':
            default:
                return 'ℹ';
        }
    };

    /**
     * Get notification priority color
     */
    const getPriorityClass = (priority) => {
        return `priority-${priority || 'medium'}`;
    };

    /**
     * Format timestamp
     */
    const formatTimestamp = (timestamp) => {
        const date = new Date(timestamp);
        const now = new Date();
        const diffMs = now - date;
        const diffMins = Math.floor(diffMs / 60000);
        const diffHours = Math.floor(diffMs / 3600000);
        const diffDays = Math.floor(diffMs / 86400000);

        if (diffMins < 1) return 'Just now';
        if (diffMins < 60) return `${diffMins}m ago`;
        if (diffHours < 24) return `${diffHours}h ago`;
        if (diffDays < 7) return `${diffDays}d ago`;
        return date.toLocaleDateString();
    };

    /**
     * Handle notification click
     */
    const handleNotificationClick = (notification) => {
        if (notification.status !== 'read') {
            markAsRead(notification.payload.notification_id);
        }

        // If there's an action URL, open it
        if (notification.payload.action_url) {
            window.open(notification.payload.action_url, '_blank');
        }
    };

    const filteredNotifications = getFilteredNotifications();

    return (
        <div className="notification-center">
            {/* Bell Icon Button */}
            <button 
                className="notification-bell" 
                onClick={toggleCenter}
                aria-label="Notifications"
            >
                <span className="bell-icon">🔔</span>
                {unreadCount > 0 && (
                    <span className="notification-badge">{unreadCount}</span>
                )}
            </button>

            {/* Notification Panel */}
            {isOpen && (
                <div className="notification-panel">
                    {/* Header */}
                    <div className="notification-header">
                        <h3>Notifications</h3>
                        <button 
                            className="close-button" 
                            onClick={toggleCenter}
                            aria-label="Close"
                        >
                            ✕
                        </button>
                    </div>

                    {/* Actions */}
                    <div className="notification-actions">
                        <div className="filter-buttons">
                            <button
                                className={filter === 'all' ? 'active' : ''}
                                onClick={() => setFilter('all')}
                            >
                                All ({notifications.length})
                            </button>
                            <button
                                className={filter === 'unread' ? 'active' : ''}
                                onClick={() => setFilter('unread')}
                            >
                                Unread ({unreadCount})
                            </button>
                            <button
                                className={filter === 'read' ? 'active' : ''}
                                onClick={() => setFilter('read')}
                            >
                                Read ({notifications.length - unreadCount})
                            </button>
                        </div>
                        {unreadCount > 0 && (
                            <button 
                                className="mark-all-read-button"
                                onClick={markAllAsRead}
                            >
                                Mark all as read
                            </button>
                        )}
                    </div>

                    {/* Notification List */}
                    <div className="notification-list">
                        {loading && (
                            <div className="notification-loading">Loading...</div>
                        )}

                        {!loading && filteredNotifications.length === 0 && (
                            <div className="notification-empty">
                                <p>No {filter !== 'all' ? filter : ''} notifications</p>
                            </div>
                        )}

                        {!loading && filteredNotifications.map((notification) => (
                            <div
                                key={notification.payload.notification_id}
                                className={`notification-item ${
                                    notification.status !== 'read' ? 'unread' : 'read'
                                } ${getPriorityClass(notification.payload.priority)}`}
                                onClick={() => handleNotificationClick(notification)}
                            >
                                <div className="notification-icon">
                                    {getNotificationIcon(notification.payload.notification_type)}
                                </div>
                                <div className="notification-content">
                                    <div className="notification-title">
                                        {notification.payload.title}
                                    </div>
                                    <div className="notification-message">
                                        {notification.payload.message}
                                    </div>
                                    <div className="notification-meta">
                                        <span className="notification-time">
                                            {formatTimestamp(notification.payload.timestamp)}
                                        </span>
                                        <span className="notification-source">
                                            {notification.payload.source_service}
                                        </span>
                                    </div>
                                </div>
                                <button
                                    className="notification-delete"
                                    onClick={(e) => {
                                        e.stopPropagation();
                                        deleteNotification(notification.payload.notification_id);
                                    }}
                                    aria-label="Delete notification"
                                >
                                    🗑
                                </button>
                            </div>
                        ))}
                    </div>
                </div>
            )}
        </div>
    );
};

export default NotificationCenter;
