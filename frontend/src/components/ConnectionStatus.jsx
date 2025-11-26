import React from 'react';
import './ConnectionStatus.css';

/**
 * Component to display the current WebSocket connection status.
 * Renders a color-coded badge and optional error message.
 * 
 * @param {Object} props - Component props.
 * @param {string} props.status - The current connection status ('connecting', 'connected', 'disconnected', 'error').
 * @param {string|null} props.error - Optional error message to display.
 * @returns {JSX.Element} The rendered connection status indicator.
 */
const ConnectionStatus = ({ status, error }) => {
    const getStatusText = () => {
        switch (status) {
            case 'connecting': return 'Connecting...';
            case 'connected': return 'Connected';
            case 'disconnected': return 'Disconnected';
            case 'error': return 'Connection Error';
            default: return 'Unknown Status';
        }
    };

    return (
        <div className="connection-status">
            {/* Status badge with dynamic class based on status */}
            <div className={`status-badge status-${status}`}>
                <span className="status-icon">
                    {status === 'connecting' && '⚡'}
                    {status === 'connected' && '✓'}
                    {status === 'disconnected' && '⚠'}
                    {status === 'error' && '✕'}
                </span>
                {getStatusText()}
            </div>
            {/* Display error message if present */}
            {error && <div className="error-message">{error}</div>}
        </div>
    );
};

export default ConnectionStatus;
