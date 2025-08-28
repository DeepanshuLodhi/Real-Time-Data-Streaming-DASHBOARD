// src/types/sensor.ts

export interface SensorData {
  sensor_id: string;
  value: number;
  unit: string;
  location: string;
  alert_level: 'NORMAL' | 'WARNING' | 'CRITICAL';
  timestamp: string;
  measurement_type: 'temperature' | 'pressure' | 'flow_rate';
  status?: string;
  is_burst?: boolean;
  latency_ms?: number;
  received_timestamp?: string;
  sensor_type?: string;
  // Additional fields from producer
  operator?: string;
  shift?: string;
  equipment_id?: string;
  steel_grade?: string;
  production_line?: string;
}

export type SensorType = 'temperature' | 'pressure' | 'flow_rate';
export type AlertLevel = 'NORMAL' | 'WARNING' | 'CRITICAL';

export interface WebSocketMessage {
  type: string;
  data?: any;
  timestamp?: string;
  stats_summary?: {
    total_messages: number;
    websocket_messages_sent: number;
    current_rate: number;
  };
  consumer_info?: {
    kafka_connected: boolean;
    topics: string[];
    target_rate: number;
  };
  server_status?: {
    consumer_connected: boolean;
    api_version: string;
    uptime: string;
  };
}

export interface DashboardStats {
  totalMessages: number;
  messagesPerSecond: number;
  alertCounts: {
    NORMAL: number;
    WARNING: number;
    CRITICAL: number;
  };
  sensorCounts: {
    temperature: number;
    pressure: number;
    flow_rate: number;
  };
  anomalyCount: number;
  burstCount: number;
  startTime: Date;
  lastUpdateTime: Date | null;
}

export interface ConnectionStats {
  isConnected: boolean;
  reconnectAttempts: number;
  lastConnectedTime: Date | null;
  totalMessagesReceived: number;
  connectionErrors: number;
}

// Alert Panel Types
export interface AlertData {
  sensor: SensorData;
  severity: 'WARNING' | 'CRITICAL';
  timestamp: Date;
  acknowledged: boolean;
}

export interface AlertPanelProps {
  sensorData: {
    temperature: SensorData[];
    pressure: SensorData[];
    flow_rate: SensorData[];
  };
  alertCounts: {
    NORMAL: number;
    WARNING: number;
    CRITICAL: number;
  };
}