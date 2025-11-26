import { useState, useEffect, useCallback } from 'react';

/**
 * Custom React hook for managing notifications.
 * Handles notification state, API calls, and real-time updates via WebSocket.
 * 
 * @param {string} userId - The current user's ID
 * @param {Object} websocketData - WebSocket message data
 * @returns {Object} Notification state and management functions
 */
const useNotifications = (userId, websocketData = null) => {
    const [notifications, setNotifications] = useState([]);
    const [unreadCount, setUnreadCount] = useState(0);
    const [loading, setLoading] = useState(false);
    const [error, setError] = useState(null);

    const API_BASE_URL = 'http://localhost:8000/api/notifications';

    /**
     * Fetch notifications from the API
     */
    const fetchNotifications = useCallback(async () => {
        if (!userId) return;

        setLoading(true);
        setError(null);

        try {
            const response = await fetch(`${API_BASE_URL}/user/${userId}?page=1&page_size=50`);
            
            if (!response.ok) {
                throw new Error('Failed to fetch notifications');
            }

            const data = await response.json();
            setNotifications(data.notifications || []);
            setUnreadCount(data.unread_count || 0);
        } catch (err) {
            console.error('Error fetching notifications:', err);
            setError(err.message);
        } finally {
            setLoading(false);
        }
    }, [userId]);

    /**
     * Fetch unread count
     */
    const fetchUnreadCount = useCallback(async () => {
        if (!userId) return;

        try {
            const response = await fetch(`${API_BASE_URL}/user/${userId}/unread-count`);
            
            if (!response.ok) {
                throw new Error('Failed to fetch unread count');
            }

            const data = await response.json();
            setUnreadCount(data.unread_count || 0);
        } catch (err) {
            console.error('Error fetching unread count:', err);
        }
    }, [userId]);

    /**
     * Mark a notification as read
     */
    const markAsRead = useCallback(async (notificationId) => {
        if (!userId || !notificationId) return;

        try {
            const response = await fetch(
                `${API_BASE_URL}/user/${userId}/${notificationId}/read`,
                { method: 'PUT' }
            );

            if (!response.ok) {
                throw new Error('Failed to mark notification as read');
            }

            // Update local state
            setNotifications(prev =>
                prev.map(notif =>
                    notif.payload.notification_id === notificationId
                        ? { ...notif, status: 'read', read_at: new Date().toISOString() }
                        : notif
                )
            );

            // Decrement unread count
            setUnreadCount(prev => Math.max(0, prev - 1));
        } catch (err) {
            console.error('Error marking notification as read:', err);
            setError(err.message);
        }
    }, [userId]);

    /**
     * Mark all notifications as read
     */
    const markAllAsRead = useCallback(async () => {
        if (!userId) return;

        try {
            const response = await fetch(
                `${API_BASE_URL}/user/${userId}/read-all`,
                { method: 'PUT' }
            );

            if (!response.ok) {
                throw new Error('Failed to mark all as read');
            }

            // Update local state
            setNotifications(prev =>
                prev.map(notif => ({
                    ...notif,
                    status: 'read',
                    read_at: new Date().toISOString()
                }))
            );

            setUnreadCount(0);
        } catch (err) {
            console.error('Error marking all as read:', err);
            setError(err.message);
        }
    }, [userId]);

    /**
     * Delete a notification
     */
    const deleteNotification = useCallback(async (notificationId) => {
        if (!userId || !notificationId) return;

        try {
            const response = await fetch(
                `${API_BASE_URL}/user/${userId}/${notificationId}`,
                { method: 'DELETE' }
            );

            if (!response.ok) {
                throw new Error('Failed to delete notification');
            }

            // Remove from local state
            setNotifications(prev =>
                prev.filter(notif => notif.payload.notification_id !== notificationId)
            );

            // Update unread count if it was unread
            const wasUnread = notifications.find(
                n => n.payload.notification_id === notificationId && n.status !== 'read'
            );
            if (wasUnread) {
                setUnreadCount(prev => Math.max(0, prev - 1));
            }
        } catch (err) {
            console.error('Error deleting notification:', err);
            setError(err.message);
        }
    }, [userId, notifications]);

    /**
     * Send a test notification (for development)
     */
    const sendTestNotification = useCallback(async () => {
        if (!userId) return;

        try {
            const response = await fetch(`${API_BASE_URL}/test/send-sample`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ user_id: userId })
            });

            if (!response.ok) {
                throw new Error('Failed to send test notification');
            }

            console.log('Test notification sent successfully');
        } catch (err) {
            console.error('Error sending test notification:', err);
            setError(err.message);
        }
    }, [userId]);

    /**
     * Handle real-time notification from WebSocket
     */
    useEffect(() => {
        if (!websocketData) return;

        // Check if it's a notification message
        if (websocketData.type === 'notification' && websocketData.data) {
            const notification = websocketData.data;
            
            // Add to notifications list
            setNotifications(prev => {
                // Check for duplicates
                if (prev.some(n => n.payload.notification_id === notification.payload.notification_id)) {
                    return prev;
                }
                return [notification, ...prev];
            });

            // Increment unread count
            if (notification.status !== 'read') {
                setUnreadCount(prev => prev + 1);
            }

            console.log('Received real-time notification:', notification);
        }
    }, [websocketData]);

    /**
     * Initial fetch on mount
     */
    useEffect(() => {
        if (userId) {
            fetchNotifications();
            fetchUnreadCount();
        }
    }, [userId, fetchNotifications, fetchUnreadCount]);

    return {
        notifications,
        unreadCount,
        loading,
        error,
        fetchNotifications,
        fetchUnreadCount,
        markAsRead,
        markAllAsRead,
        deleteNotification,
        sendTestNotification
    };
};

export default useNotifications;
