import React, { useState } from 'react';
import MessageList from './MessageList';
import MessageInput from './MessageInput';
import './ChatInterface.css';

/**
 * Main chat interface component.
 * Orchestrates the display of messages and the input area for sending new messages.
 * 
 * @param {Object} props - Component props.
 * @param {Array} props.messages - Array of message objects received from the WebSocket.
 * @param {Function} props.sendMessage - Function to send a message via WebSocket.
 * @param {string} props.userId - The unique identifier of the current user.
 * @param {string} props.username - The display name of the current user.
 * @param {string} props.connectionStatus - Current WebSocket connection status.
 * @returns {JSX.Element} The rendered chat interface.
 */
const ChatInterface = ({ messages, sendMessage, userId, username, connectionStatus }) => {

    const handleSendMessage = (content) => {
        sendMessage({
            user_id: userId,
            username: username,
            content: content,
            message_type: 'chat'
        });
    };

    return (
        <div className="chat-interface">
            <div className="chat-header">
                WebSocket Kafka Chat
            </div>

            {/* Scrollable message list area */}
            <MessageList
                messages={messages}
                currentUserId={userId}
            />

            {/* Fixed input area at the bottom */}
            <MessageInput
                onSendMessage={handleSendMessage}
                disabled={!userId || !username || connectionStatus !== 'connected'}
            />
        </div>
    );
};

export default ChatInterface;
