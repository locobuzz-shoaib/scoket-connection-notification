import React, { useRef, useEffect } from 'react';
import MessageItem from './MessageItem';
import './MessageList.css';

/**
 * Component to display a scrollable list of chat messages.
 * Automatically scrolls to the bottom when new messages arrive.
 * 
 * @param {Object} props - Component props.
 * @param {Array} props.messages - Array of message objects to display.
 * @param {string} props.currentUserId - The ID of the current user, used to identify own messages.
 * @returns {JSX.Element} The rendered message list.
 */
const MessageList = ({ messages, currentUserId }) => {
    const messagesEndRef = useRef(null);

    const scrollToBottom = () => {
        messagesEndRef.current?.scrollIntoView({ behavior: 'smooth' });
    };

    // Auto-scroll to bottom when messages change
    useEffect(() => {
        scrollToBottom();
    }, [messages]);

    return (
        <div className="message-list">
            {messages.length === 0 ? (
                <div className="message-list-empty">
                    No messages yet. Start chatting!
                </div>
            ) : (
                messages.map((message) => (
                    <MessageItem
                        key={message.message_id}
                        message={message}
                        isOwnMessage={message.user_id === currentUserId}
                    />
                ))
            )}
            {/* Invisible element to scroll to */}
            <div ref={messagesEndRef} />
        </div>
    );
};

export default MessageList;
