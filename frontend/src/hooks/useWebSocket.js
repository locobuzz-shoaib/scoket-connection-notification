import { useState, useEffect, useRef, useCallback } from 'react';

/**
 * Custom React hook for WebSocket connection management.
 * Handles connection lifecycle, automatic reconnection with exponential backoff,
 * and message sending/receiving.
 * 
 * @param {string} url - The WebSocket server URL to connect to.
 * @returns {Object} An object containing:
 *   - messages: Array of received messages.
 *   - sendMessage: Function to send a message to the server.
 *   - connectionStatus: Current connection status ('connecting', 'connected', 'disconnected', 'error').
 *   - error: Error message string or null.
 *   - clearError: Function to clear the current error state.
 */
const useWebSocket = (url) => {
    /** @type {[Array, Function]} State for storing received chat messages */
    const [messages, setMessages] = useState([]);

    /** @type {[string, Function]} State for current connection status */
    const [connectionStatus, setConnectionStatus] = useState('connecting'); // connecting, connected, disconnected, error

    /** @type {[string|null, Function]} State for holding error messages */
    const [error, setError] = useState(null);

    const wsRef = useRef(null);
    const reconnectTimeoutRef = useRef(null);
    const reconnectAttemptsRef = useRef(0);
    const mountedRef = useRef(true);

    /**
     * Establishes the WebSocket connection and sets up event handlers.
     * Implements exponential backoff for reconnection attempts.
     */
    const connect = useCallback(() => {
        if (!mountedRef.current) return;
        
        try {
            const ws = new WebSocket(url);
            wsRef.current = ws;

            setConnectionStatus('connecting');

            /**
             * Handler for WebSocket open event.
             * Resets reconnection attempts and updates status.
             */
            ws.onopen = () => {
                if (!mountedRef.current) return;
                console.log('WebSocket Connected');
                setConnectionStatus('connected');
                setError(null);
                reconnectAttemptsRef.current = 0;
            };

            /**
             * Handler for WebSocket message event.
             * Parses incoming JSON messages and updates state.
             * @param {MessageEvent} event - The WebSocket message event.
             */
            ws.onmessage = (event) => {
                if (!mountedRef.current) return;
                try {
                    const message = JSON.parse(event.data);

                    // Handle different message types
                    switch (message.type) {
                        case 'connection':
                            // Connection welcome message - just log it
                            console.log('WebSocket connected:', message.connection_id);
                            break;
                        case 'ack':
                            // Message acknowledgment - just log it
                            console.log('Message acknowledged:', message.message_id);
                            break;
                        case 'notification':
                            // Notification message - add to messages for useNotifications to handle
                            setMessages((prevMessages) => {
                                // Check for duplicate notifications
                                const notifId = message.data?.payload?.notification_id;
                                if (notifId && prevMessages.some(m => 
                                    m.type === 'notification' && 
                                    m.data?.payload?.notification_id === notifId
                                )) {
                                    return prevMessages;
                                }
                                return [...prevMessages, message];
                            });
                            break;
                        case 'error':
                            // Error message from server
                            console.error('Server error:', message.error, message.details);
                            setError(message.error || 'Server error');
                            break;
                        default:
                            // Chat message - validate and add to messages
                            if (message && message.content) {
                                setMessages((prevMessages) => {
                                    // Check if message already exists to prevent duplicates
                                    if (prevMessages.some(msg => msg.message_id === message.message_id)) {
                                        return prevMessages;
                                    }
                                    return [...prevMessages, message];
                                });
                            }
                            break;
                    }
                } catch (e) {
                    console.error('Error parsing message:', e);
                }
            };

            /**
             * Handler for WebSocket error event.
             * Updates status and error state.
             * @param {Event} event - The WebSocket error event.
             */
            ws.onerror = (event) => {
                if (!mountedRef.current) return;
                console.error('WebSocket Error:', event);
                setConnectionStatus('error');
                setError('Connection error occurred');
            };

            /**
             * Handler for WebSocket close event.
             * Initiates exponential backoff reconnection logic.
             */
            ws.onclose = () => {
                if (!mountedRef.current) return;
                console.log('WebSocket Disconnected');
                setConnectionStatus('disconnected');

                // Exponential backoff reconnection
                const timeout = Math.min(1000 * Math.pow(2, reconnectAttemptsRef.current), 30000);
                reconnectAttemptsRef.current += 1;

                reconnectTimeoutRef.current = setTimeout(() => {
                    if (mountedRef.current) {
                        console.log(`Attempting to reconnect... (Attempt ${reconnectAttemptsRef.current})`);
                        connect();
                    }
                }, timeout);
            };

        } catch (e) {
            console.error('Connection creation error:', e);
            setConnectionStatus('error');
            setError(e.message);
        }
    }, [url]);

    useEffect(() => {
        mountedRef.current = true;
        connect();

        return () => {
            mountedRef.current = false;
            if (reconnectTimeoutRef.current) {
                clearTimeout(reconnectTimeoutRef.current);
            }
            if (wsRef.current) {
                wsRef.current.close();
            }
        };
    }, [connect]);

    /**
     * Sends a message to the WebSocket server.
     * 
     * @param {Object} messageData - The message object to send.
     * @param {string} messageData.user_id - The ID of the user sending the message.
     * @param {string} messageData.username - The username of the sender.
     * @param {string} messageData.content - The message content.
     * @param {string} [messageData.message_type] - The type of message (default: 'chat').
     * @throws {Error} If required fields are missing.
     */
    const sendMessage = useCallback((messageData) => {
        if (connectionStatus !== 'connected' || !wsRef.current) {
            setError('Not connected to server');
            return;
        }

        try {
            // Validate required fields
            if (!messageData.user_id || !messageData.username || !messageData.content) {
                throw new Error('Missing required message fields');
            }

            wsRef.current.send(JSON.stringify(messageData));
        } catch (e) {
            console.error('Send error:', e);
            setError('Failed to send message: ' + e.message);
        }
    }, [connectionStatus]);

    const clearError = useCallback(() => {
        setError(null);
    }, []);

    return { messages, sendMessage, connectionStatus, error, clearError };
};

export default useWebSocket;
