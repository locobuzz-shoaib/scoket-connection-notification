import { useState, useEffect, useRef } from 'react'
import useWebSocket from './hooks/useWebSocket'
import useNotifications from './hooks/useNotifications'
import ChatInterface from './components/ChatInterface'
import ConnectionStatus from './components/ConnectionStatus'
import NotificationCenter from './components/NotificationCenter'
import ToastNotification, { useToast } from './components/ToastNotification'
import './App.css'

/**
 * Main Application Component.
 * Initializes the WebSocket connection, manages user identity, and renders the main layout.
 * 
 * @returns {JSX.Element} The rendered application.
 */
function App() {
    /** @type {[string, Function]} State for the current user's unique ID */
    const [userId, setUserId] = useState('')

    /** @type {[string, Function]} State for the current user's display name */
    const [username, setUsername] = useState('')

    // Initialize user identity on mount
    useEffect(() => {
        // Generate a random user ID if not exists (persisted in localStorage)
        const storedUserId = localStorage.getItem('chat_user_id') || crypto.randomUUID()
        if (!localStorage.getItem('chat_user_id')) {
            localStorage.setItem('chat_user_id', storedUserId)
        }
        setUserId(storedUserId)

        // Generate a default username
        const defaultUsername = 'User' + Math.floor(Math.random() * 1000)
        setUsername(defaultUsername)
    }, [])

    // Initialize WebSocket connection to the backend
    // Note: URL is hardcoded for local development; consider using environment variables for production
    const { messages, sendMessage, connectionStatus, error } = useWebSocket('ws://localhost:8000/ws')

    // Initialize toast notifications
    const { toasts, removeToast, showNotification } = useToast()

    // Initialize notifications system
    const {
        notifications,
        unreadCount,
        loading: notifLoading,
        error: notifError,
        markAsRead,
        markAllAsRead,
        deleteNotification,
        sendTestNotification
    } = useNotifications(userId, messages[messages.length - 1])

    // Track shown notification IDs to prevent duplicates
    const shownNotificationIds = useRef(new Set())

    // Show toast for new notifications (only once per notification)
    useEffect(() => {
        const lastMessage = messages[messages.length - 1]
        if (lastMessage && lastMessage.type === 'notification' && lastMessage.data) {
            const notifId = lastMessage.data.payload?.notification_id
            if (notifId && !shownNotificationIds.current.has(notifId)) {
                shownNotificationIds.current.add(notifId)
                showNotification(lastMessage.data)
            }
        }
    }, [messages]) // Remove showNotification from deps to prevent re-triggers

    return (
        <div className="app-container">
            {/* Header Section */}
            <div className="app-header">
                {/* Username configuration section */}
                <div className="username-input-section">
                    <label htmlFor="username">Username: </label>
                    <input
                        id="username"
                        className="username-input"
                        type="text"
                        value={username}
                        onChange={(e) => setUsername(e.target.value)}
                        placeholder="Enter username"
                    />
                </div>

                {/* Notification Center */}
                <div className="notification-center-wrapper">
                    <NotificationCenter
                        notifications={notifications}
                        unreadCount={unreadCount}
                        markAsRead={markAsRead}
                        markAllAsRead={markAllAsRead}
                        deleteNotification={deleteNotification}
                        loading={notifLoading}
                    />
                </div>
            </div>

            {/* Connection status indicator */}
            <ConnectionStatus status={connectionStatus} error={error} />

            {/* Development: Test Notification Button */}
            {process.env.NODE_ENV === 'development' && (
                <div style={{ padding: '10px', textAlign: 'center' }}>
                    <button 
                        onClick={sendTestNotification}
                        style={{
                            padding: '8px 16px',
                            background: '#1da1f2',
                            color: 'white',
                            border: 'none',
                            borderRadius: '4px',
                            cursor: 'pointer'
                        }}
                    >
                        Send Test Notification
                    </button>
                </div>
            )}

            {/* Main chat interface */}
            <ChatInterface
                messages={messages.filter(m => m.type !== 'notification')}
                sendMessage={sendMessage}
                userId={userId}
                username={username}
                connectionStatus={connectionStatus}
            />

            {/* Toast Notifications */}
            <ToastNotification toasts={toasts} removeToast={removeToast} />
        </div>
    )
}

export default App
