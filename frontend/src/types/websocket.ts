import type { ConnectionStats } from '../types/sensor';

interface WebSocketConfig {
  url: string;
  reconnectInterval?: number;
  maxReconnectAttempts?: number;
  debug?: boolean;
  pingInterval?: number;
}

interface WebSocketEventHandlers {
  onConnect?: () => void;
  onDisconnect?: (code: number, reason: string) => void;
  onMessage?: (message: string) => void;
  onError?: (error: Event) => void;
  onReconnectAttempt?: (attempt: number, maxAttempts: number) => void;
  onMaxReconnectAttemptsReached?: () => void;
}

export class WebSocketClient {
  private ws: WebSocket | null = null;
  private config: Required<WebSocketConfig>;
  private handlers: WebSocketEventHandlers = {};
  private reconnectTimeoutId: number | null = null;
  private pingIntervalId: number | null = null;
  private shouldReconnect = true;
  private reconnectAttempts = 0;
  
  private stats: ConnectionStats = {
    isConnected: false,
    reconnectAttempts: 0,
    lastConnectedTime: null,
    totalMessagesReceived: 0,
    connectionErrors: 0
  };

  constructor(config: WebSocketConfig, handlers: WebSocketEventHandlers = {}) {
    this.config = {
      reconnectInterval: 3000,
      maxReconnectAttempts: 10,
      debug: false,
      pingInterval: 30000,
      ...config
    };
    this.handlers = handlers;
    
    this.setupBrowserEventListeners();
  }

  /**
   * Connect to the WebSocket server
   */
  public connect(): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.log('Already connected');
      return;
    }

    try {
      this.log('Attempting to connect to:', this.config.url);
      
      this.ws = new WebSocket(this.config.url);
      this.setupWebSocketHandlers();
    } catch (error) {
      this.log('Error creating WebSocket connection:', error);
      this.updateStats({ connectionErrors: this.stats.connectionErrors + 1 });
      
      if (this.shouldReconnect) {
        this.attemptReconnect();
      }
    }
  }

  /**
   * Disconnect from the WebSocket server
   */
  public disconnect(): void {
    this.log('Manual disconnect requested');
    this.shouldReconnect = false;
    
    this.clearReconnectTimeout();
    this.clearPingInterval();
    
    if (this.ws) {
      this.ws.close(1000, 'Manual disconnect');
    }
  }

  /**
   * Manually reconnect to the WebSocket server
   */
  public reconnect(): void {
    this.log('Manual reconnect requested');
    this.reconnectAttempts = 0;
    this.shouldReconnect = true;
    
    if (this.ws) {
      this.ws.close();
    }
    
    this.clearReconnectTimeout();
    this.connect();
  }

  /**
   * Send a message to the WebSocket server
   */
  public send(message: string): boolean {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(message);
      this.log('Message sent:', message);
      return true;
    } else {
      this.log('Cannot send message - WebSocket not connected');
      return false;
    }
  }

  /**
   * Send a JSON message to the WebSocket server
   */
  public sendJSON(data: unknown): boolean {
    return this.send(JSON.stringify(data));
  }

  /**
   * Get current connection status
   */
  public isConnected(): boolean {
    return this.ws?.readyState === WebSocket.OPEN;
  }

  /**
   * Get connection statistics
   */
  public getStats(): ConnectionStats {
    return { ...this.stats };
  }

  /**
   * Get WebSocket ready state
   */
  public getReadyState(): number | null {
    return this.ws?.readyState ?? null;
  }

  /**
   * Update event handlers
   */
  public setHandlers(handlers: Partial<WebSocketEventHandlers>): void {
    this.handlers = { ...this.handlers, ...handlers };
  }

  /**
   * Remove specific event handlers
   */
  public removeHandlers(handlerNames: (keyof WebSocketEventHandlers)[]): void {
    handlerNames.forEach(name => {
      delete this.handlers[name];
    });
  }

  /**
   * Destroy the WebSocket client and clean up resources
   */
  public destroy(): void {
    this.log('Destroying WebSocket client');
    this.shouldReconnect = false;
    
    this.clearReconnectTimeout();
    this.clearPingInterval();
    this.removeBrowserEventListeners();
    
    if (this.ws) {
      this.ws.close(1000, 'Client destroyed');
      this.ws = null;
    }
    
    this.handlers = {};
  }

  private setupWebSocketHandlers(): void {
    if (!this.ws) return;

    this.ws.onopen = () => {
      this.log('Connected successfully');
      this.reconnectAttempts = 0;
      
      this.updateStats({
        isConnected: true,
        lastConnectedTime: new Date(),
        reconnectAttempts: 0
      });
      
      this.clearReconnectTimeout();
      this.startPingInterval();
      
      // Send initial ping
      this.sendJSON({
        type: 'ping',
        timestamp: new Date().toISOString()
      });
      
      this.handlers.onConnect?.();
    };

    this.ws.onmessage = (event) => {
      this.log('Message received:', event.data);
      
      this.updateStats({
        totalMessagesReceived: this.stats.totalMessagesReceived + 1
      });
      
      this.handlers.onMessage?.(event.data);
    };

    this.ws.onclose = (event) => {
      this.log('Connection closed:', event.code, event.reason);
      
      this.updateStats({ isConnected: false });
      this.clearPingInterval();
      this.ws = null;
      
      this.handlers.onDisconnect?.(event.code, event.reason);
      
      // Attempt reconnection if not manually closed
      if (this.shouldReconnect && event.code !== 1000) {
        this.attemptReconnect();
      }
    };

    this.ws.onerror = (error) => {
      this.log('Connection error:', error);
      
      this.updateStats({
        connectionErrors: this.stats.connectionErrors + 1
      });
      
      this.handlers.onError?.(error);
    };
  }

  private attemptReconnect(): void {
    if (this.reconnectAttempts >= this.config.maxReconnectAttempts) {
      this.log(`Max reconnect attempts (${this.config.maxReconnectAttempts}) reached`);
      this.handlers.onMaxReconnectAttemptsReached?.();
      return;
    }

    this.clearReconnectTimeout();
    
    const attempt = this.reconnectAttempts + 1;
    this.log(
      `Attempting reconnect ${attempt}/${this.config.maxReconnectAttempts} in ${this.config.reconnectInterval}ms`
    );
    
    this.updateStats({ reconnectAttempts: attempt });
    this.handlers.onReconnectAttempt?.(attempt, this.config.maxReconnectAttempts);
    
    this.reconnectTimeoutId = window.setTimeout(() => {
      this.reconnectAttempts = attempt;
      this.connect();
    }, this.config.reconnectInterval);
  }

  private startPingInterval(): void {
    this.clearPingInterval();
    
    this.pingIntervalId = window.setInterval(() => {
      if (this.isConnected()) {
        this.sendJSON({
          type: 'ping',
          timestamp: new Date().toISOString()
        });
      }
    }, this.config.pingInterval);
  }

  private clearPingInterval(): void {
    if (this.pingIntervalId) {
      clearInterval(this.pingIntervalId);
      this.pingIntervalId = null;
    }
  }

  private clearReconnectTimeout(): void {
    if (this.reconnectTimeoutId) {
      clearTimeout(this.reconnectTimeoutId);
      this.reconnectTimeoutId = null;
    }
  }

  private updateStats(updates: Partial<ConnectionStats>): void {
    this.stats = { ...this.stats, ...updates };
  }

  private handleVisibilityChange = (): void => {
    if (document.hidden) {
      this.log('Page became hidden');
    } else {
      this.log('Page became visible');
      // Reconnect if connection was lost while page was hidden
      if (!this.isConnected() && this.shouldReconnect) {
        this.reconnect();
      }
    }
  };

  private handleOnline = (): void => {
    this.log('Network came online');
    if (!this.isConnected() && this.shouldReconnect) {
      this.reconnect();
    }
  };

  private handleOffline = (): void => {
    this.log('Network went offline');
  };

  private setupBrowserEventListeners(): void {
    document.addEventListener('visibilitychange', this.handleVisibilityChange);
    window.addEventListener('online', this.handleOnline);
    window.addEventListener('offline', this.handleOffline);
  }

  private removeBrowserEventListeners(): void {
    document.removeEventListener('visibilitychange', this.handleVisibilityChange);
    window.removeEventListener('online', this.handleOnline);
    window.removeEventListener('offline', this.handleOffline);
  }

  private log(message: string, ...args: unknown[]): void {
    if (this.config.debug) {
      // eslint-disable-next-line no-console
      console.log(`[WebSocketClient] ${message}`, ...args);
    }
  }
}

// Utility function to create a WebSocket client with common configurations
export const createWebSocketClient = (
  url: string,
  options: Omit<WebSocketConfig, 'url'> = {},
  handlers: WebSocketEventHandlers = {}
): WebSocketClient => {
  return new WebSocketClient({ url, ...options }, handlers);
};

// Export types for consumers
export type { WebSocketConfig, WebSocketEventHandlers };