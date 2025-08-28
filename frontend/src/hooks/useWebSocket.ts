import { useState, useEffect, useRef, useCallback } from 'react';
import type { ConnectionStats } from '../types/sensor';

interface UseWebSocketProps {
  url: string;
  reconnectInterval?: number;
  maxReconnectAttempts?: number;
  debug?: boolean;
}

interface UseWebSocketReturn {
  isConnected: boolean;
  lastMessage: string | null;
  connectionStats: ConnectionStats;
  sendMessage: (message: string) => boolean;
  disconnect: () => void;
  reconnect: () => void;
}

export const useWebSocket = (
  url: string,
  options: Omit<UseWebSocketProps, 'url'> = {}
): UseWebSocketReturn => {
  const {
    reconnectInterval = 3000,
    maxReconnectAttempts = 10,
    debug = false
  } = options;

  // State
  const [isConnected, setIsConnected] = useState(false);
  const [lastMessage, setLastMessage] = useState<string | null>(null);
  const [connectionStats, setConnectionStats] = useState<ConnectionStats>({
    isConnected: false,
    reconnectAttempts: 0,
    lastConnectedTime: null,
    totalMessagesReceived: 0,
    connectionErrors: 0
  });

  // Refs
  const wsRef = useRef<WebSocket | null>(null);
  const reconnectTimeoutRef = useRef<number | null>(null);
  const reconnectAttemptsRef = useRef(0);
  const shouldReconnectRef = useRef(true);

  // Refs to avoid circular deps between connect <-> attemptReconnect
  const connectRef = useRef<() => void>(() => {});
  const attemptReconnectRef = useRef<() => void>(() => {});

  // Debug logging
  const log = useCallback((message: string, ...args: unknown[]) => {
    if (debug) {
      // eslint-disable-next-line no-console
      console.log(`[WebSocket] ${message}`, ...args);
    }
  }, [debug]);

  // Update connection stats (accept object or function)
  const updateConnectionStats = useCallback(
    (
      updates:
        | Partial<ConnectionStats>
        | ((prev: ConnectionStats) => Partial<ConnectionStats>)
    ) => {
      setConnectionStats(prev => {
        const resolved =
          typeof updates === 'function' ? updates(prev) : updates;
        return { ...prev, ...resolved };
      });
    },
    []
  );

  // Send message function
  const sendMessage = useCallback(
    (message: string) => {
      if (wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
        wsRef.current.send(message);
        log('Message sent:', message);
        return true;
      } else {
        log('Cannot send message - WebSocket not connected');
        return false;
      }
    },
    [log]
  );

  // Attempt reconnection
  const attemptReconnect = useCallback(() => {
    if (reconnectAttemptsRef.current >= maxReconnectAttempts) {
      log(`Max reconnect attempts (${maxReconnectAttempts}) reached`);
      return;
    }

    if (reconnectTimeoutRef.current) {
      clearTimeout(reconnectTimeoutRef.current);
    }

    const attempt = reconnectAttemptsRef.current + 1;
    log(
      `Attempting reconnect ${attempt}/${maxReconnectAttempts} in ${reconnectInterval}ms`
    );

    updateConnectionStats(prev => ({
      ...prev,
      reconnectAttempts: attempt
    }));

    reconnectTimeoutRef.current = window.setTimeout(() => {
      reconnectAttemptsRef.current = attempt;
      // call latest connect implementation via ref
      connectRef.current();
    }, reconnectInterval);
  }, [maxReconnectAttempts, reconnectInterval, updateConnectionStats, log]);

  // Connect function
  const connect = useCallback(() => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      log('Already connected');
      return;
    }

    try {
      log('Attempting to connect to:', url);

      const ws = new WebSocket(url);
      wsRef.current = ws;

      ws.onopen = () => {
        log('Connected successfully');
        setIsConnected(true);
        reconnectAttemptsRef.current = 0;

        updateConnectionStats({
          isConnected: true,
          lastConnectedTime: new Date(),
          reconnectAttempts: 0
        });

        // Clear any pending reconnect timeout
        if (reconnectTimeoutRef.current) {
          clearTimeout(reconnectTimeoutRef.current);
          reconnectTimeoutRef.current = null;
        }

        // Send initial ping to server
        sendMessage(
          JSON.stringify({
            type: 'ping',
            timestamp: new Date().toISOString()
          })
        );
      };

      ws.onmessage = event => {
        log('Message received:', event.data);
        setLastMessage(event.data);

        updateConnectionStats(prev => ({
          ...prev,
          totalMessagesReceived: prev.totalMessagesReceived + 1
        }));
      };

      ws.onclose = event => {
        log('Connection closed:', event.code, event.reason);
        setIsConnected(false);
        wsRef.current = null;

        updateConnectionStats({
          isConnected: false
        });

        // Attempt reconnection if not manually closed
        if (shouldReconnectRef.current && event.code !== 1000) {
          attemptReconnectRef.current();
        }
      };

      ws.onerror = () => {
        log('Connection error');

        updateConnectionStats(prev => ({
          ...prev,
          connectionErrors: prev.connectionErrors + 1
        }));
      };
    } catch (error) {
      log('Error creating WebSocket connection:', error);
      updateConnectionStats(prev => ({
        ...prev,
        connectionErrors: prev.connectionErrors + 1
      }));

      if (shouldReconnectRef.current) {
        attemptReconnectRef.current();
      }
    }
  }, [url, log, sendMessage, updateConnectionStats]);

  // Keep refs in sync with latest callbacks
  useEffect(() => {
    connectRef.current = connect;
    attemptReconnectRef.current = attemptReconnect;
  }, [connect, attemptReconnect]);

  // Manual reconnect function
  const reconnect = useCallback(() => {
    log('Manual reconnect requested');
    reconnectAttemptsRef.current = 0;
    shouldReconnectRef.current = true;

    if (wsRef.current) {
      wsRef.current.close();
    }

    // Clear any pending reconnect timeout
    if (reconnectTimeoutRef.current) {
      clearTimeout(reconnectTimeoutRef.current);
      reconnectTimeoutRef.current = null;
    }

    connectRef.current();
  }, [log]);

  // Disconnect function
  const disconnect = useCallback(() => {
    log('Manual disconnect requested');
    shouldReconnectRef.current = false;

    if (reconnectTimeoutRef.current) {
      clearTimeout(reconnectTimeoutRef.current);
      reconnectTimeoutRef.current = null;
    }

    // if (wsRef.current) {
    //   wsRef.current.close(1000, 'Manual disconnect');
    // }
  }, [log]);

  // Initial connection and cleanup
  useEffect(() => {
    shouldReconnectRef.current = true;
    connectRef.current();

    // Cleanup function
    return () => {
      log('Cleaning up WebSocket connection');
      shouldReconnectRef.current = false;

      if (reconnectTimeoutRef.current) {
        clearTimeout(reconnectTimeoutRef.current);
        reconnectTimeoutRef.current = null;
      }

      // if (wsRef.current) {
      //   wsRef.current.close(1000, 'Component unmounted');
      // }
    };
    // intentionally minimal deps (connectRef is stable)
  }, [log]);

  // Periodic ping to keep connection alive
  useEffect(() => {
    if (!isConnected) return;

    const pingInterval = window.setInterval(() => {
      if (isConnected && wsRef.current?.readyState === WebSocket.OPEN) {
        sendMessage(
          JSON.stringify({
            type: 'ping',
            timestamp: new Date().toISOString()
          })
        );
      }
    }, 30000); // Ping every 30 seconds

    return () => clearInterval(pingInterval);
  }, [isConnected, sendMessage]);

  // Handle browser visibility changes
  useEffect(() => {
    const handleVisibilityChange = () => {
      if (document.hidden) {
        log('Page became hidden');
      } else {
        log('Page became visible');
        // Reconnect if connection was lost while page was hidden
        if (!isConnected && shouldReconnectRef.current) {
          reconnect();
        }
      }
    };

    document.addEventListener('visibilitychange', handleVisibilityChange);
    return () =>
      document.removeEventListener('visibilitychange', handleVisibilityChange);
  }, [isConnected, reconnect, log]);

  // Handle online/offline events
  useEffect(() => {
    const handleOnline = () => {
      log('Network came online');
      if (!isConnected && shouldReconnectRef.current) {
        reconnect();
      }
    };

    const handleOffline = () => {
      log('Network went offline');
    };

    window.addEventListener('online', handleOnline);
    window.addEventListener('offline', handleOffline);

    return () => {
      window.removeEventListener('online', handleOnline);
      window.removeEventListener('offline', handleOffline);
    };
  }, [isConnected, reconnect, log]);

  return {
    isConnected,
    lastMessage,
    connectionStats,
    sendMessage,
    disconnect,
    reconnect
  };
};
