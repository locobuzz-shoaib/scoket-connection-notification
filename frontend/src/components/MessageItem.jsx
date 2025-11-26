import React from 'react';
import './MessageItem.css';

/**
 * Component to display a single chat message.
 * Renders differently based on whether the message is from the current user or another user.
 * 
 * @param {Object} props - Component props.
 * @param {Object} props.message - The message object.
 * @param {string} props.message.message_id - Unique ID of the message.
 * @param {string} props.message.user_id - ID of the sender.
 * @param {string} props.message.username - Username of the sender.
 * @param {string} props.message.content - Message content.
 * @param {string} props.message.timestamp - ISO timestamp of the message.
 * @param {string} [props.message.message_type] - Type of message (e.g., 'chat', 'system').
 * @param {boolean} props.isOwnMessage - True if the message was sent by the current user.
 * @returns {JSX.Element} The rendered message item.
 */
const MessageItem = ({ message, isOwnMessage }) => {
    const formatTime = (timestamp) => {
        if (!timestamp) return '';
        const date = new Date(timestamp);
        if (isNaN(date.getTime())) return '';
        return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
    };

    const isSystemMessage = message.message_type === 'system' || message.message_type === 'notification';

    if (isSystemMessage) {
        return (
            <div className="message-item system">
                <span className="system-content">{message.content}</span>
            </div>
        );
    }

    return (
        <div className={`message-item ${isOwnMessage ? 'own' : 'other'}`}>
            <div className={`message-bubble ${isOwnMessage ? 'own' : 'other'}`}>
                {!isOwnMessage && (
                    <div className="message-username">{message.username}</div>
                )}
                <div className="message-content">{message.content}</div>
                <div className="message-timestamp">{formatTime(message.timestamp)}</div>
            </div>
        </div>
    );
};

export default MessageItem;
