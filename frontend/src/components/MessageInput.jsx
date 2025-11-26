import React, { useState } from 'react';
import './MessageInput.css';

/**
 * Component for message input.
 * Provides a textarea for typing messages with validation and send functionality.
 * 
 * @param {Object} props - Component props.
 * @param {Function} props.onSendMessage - Callback function called when a message is sent. Receives the message content string.
 * @param {boolean} props.disabled - Whether the input and send button should be disabled.
 * @returns {JSX.Element} The rendered message input form.
 */
const MessageInput = ({ onSendMessage, disabled }) => {
    /** @type {[string, Function]} State for the current input value */
    const [inputValue, setInputValue] = useState('');

    /**
     * Handles form submission.
     * Validates input length and calls onSendMessage.
     * @param {Event} e - Form submission event.
     */
    const handleSubmit = (e) => {
        e.preventDefault();

        const trimmedValue = inputValue.trim();
        if (!trimmedValue) return;

        // Validate message length (must match backend constraints)
        if (trimmedValue.length > 5000) {
            alert('Message is too long (max 5000 characters)');
            return;
        }

        onSendMessage(trimmedValue);
        setInputValue('');
    };

    /**
     * Handles key press events in the textarea.
     * Submits on Enter (without Shift), allows new lines with Shift+Enter.
     * @param {KeyboardEvent} e - Keyboard event.
     */
    const handleKeyPress = (e) => {
        if (e.key === 'Enter' && !e.shiftKey) {
            e.preventDefault();
            handleSubmit(e);
        }
    };

    return (
        <form className="message-input-form" onSubmit={handleSubmit}>
            <textarea
                className="message-input-textarea"
                value={inputValue}
                onChange={(e) => setInputValue(e.target.value)}
                onKeyDown={handleKeyPress}
                placeholder="Type a message..."
                disabled={disabled}
                rows={1}
            />
            <button
                type="submit"
                className="send-button"
                disabled={disabled || !inputValue.trim()}
            >
                Send
            </button>
        </form>
    );
};

export default MessageInput;
