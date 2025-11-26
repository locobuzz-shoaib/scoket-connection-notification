import React, { useEffect, useState } from 'react';
import './ToastNotification.css';

/**
 * ToastNotification Component
 * 
 * Displays temporary toast notifications for real-time alerts.
 * 
 * @param {Object} props
 * @param {Array} props.toasts - Array of toast notification objects
 * @param {Function} props.removeToast - Function to remove a toast
 */
const ToastNotification = ({ toasts = [], removeToast }) => {
    /**
     * Get toast icon based on type
     */
    const getToastIcon = (type) => {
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
     * Get toast class based on type
     */
    const getToastClass = (type) => {
        return `toast-${type || 'info'}`;
    };

    return (
        <div className="toast-container">
            {toasts.map((toast) => (
                <Toast
                    key={toast.id}
                    toast={toast}
                    icon={getToastIcon(toast.type)}
                    className={getToastClass(toast.type)}
                    onClose={() => removeToast(toast.id)}
                />
            ))}
        </div>
    );
};

/**
 * Individual Toast Component
 */
const Toast = ({ toast, icon, className, onClose }) => {
    const [isExiting, setIsExiting] = useState(false);

    useEffect(() => {
        // Auto-dismiss after duration
        const timer = setTimeout(() => {
            handleClose();
        }, toast.duration || 5000);

        return () => clearTimeout(timer);
    }, [toast.duration]);

    const handleClose = () => {
        setIsExiting(true);
        setTimeout(() => {
            onClose();
        }, 300); // Match animation duration
    };

    return (
        <div className={`toast ${className} ${isExiting ? 'toast-exit' : 'toast-enter'}`}>
            <div className="toast-icon">
                {icon}
            </div>
            <div className="toast-content">
                <div className="toast-title">
                    {toast.title}
                </div>
                {toast.message && (
                    <div className="toast-message">
                        {toast.message}
                    </div>
                )}
            </div>
            <button
                className="toast-close"
                onClick={handleClose}
                aria-label="Close notification"
            >
                ✕
            </button>
        </div>
    );
};

/**
 * Hook to manage toast notifications
 */
export const useToast = () => {
    const [toasts, setToasts] = useState([]);

    const addToast = (toast) => {
        const id = Date.now() + Math.random();
        const newToast = {
            id,
            ...toast,
            duration: toast.duration || 5000
        };
        setToasts(prev => [...prev, newToast]);
    };

    const removeToast = (id) => {
        setToasts(prev => prev.filter(toast => toast.id !== id));
    };

    const showNotification = (notification) => {
        addToast({
            title: notification.payload?.title || notification.title || 'Notification',
            message: notification.payload?.message || notification.message || '',
            type: notification.payload?.notification_type || notification.type || 'info',
            duration: notification.payload?.priority === 'urgent' ? 10000 : 5000
        });
    };

    return {
        toasts,
        addToast,
        removeToast,
        showNotification
    };
};

export default ToastNotification;
