// import React, { useState, useEffect, useRef, useCallback } from 'react';
// import { useWebSocket } from '../hooks/useWebSocket';
// import type { SensorData, WebSocketMessage, DashboardStats } from '../types/sensor';
// import SensorChart from './SensorChart';
// import AlertPanel from './AlertPanel';
// import './Dashboard.css';

// const Dashboard: React.FC = () => {
//   // WebSocket connection
//   const { 
//     isConnected, 
//     lastMessage
//   } = useWebSocket('ws://localhost:8000/ws/dashboard');

//   // Real-time sensor data state
//   const [sensorData, setSensorData] = useState<{
//     temperature: SensorData[];
//     pressure: SensorData[];
//     flow_rate: SensorData[];
//   }>({
//     temperature: [],
//     pressure: [],
//     flow_rate: []
//   });

//   // Dashboard statistics
//   const [dashboardStats, setDashboardStats] = useState<DashboardStats>({
//     totalMessages: 0,
//     messagesPerSecond: 0,
//     alertCounts: {
//       NORMAL: 0,
//       WARNING: 0,
//       CRITICAL: 0
//     },
//     sensorCounts: {
//       temperature: 0,
//       pressure: 0,
//       flow_rate: 0
//     },
//     anomalyCount: 0,
//     burstCount: 0,
//     startTime: new Date(),
//     lastUpdateTime: null
//   });

//   // Performance tracking
//   const messageCountRef = useRef(0);
//   const lastStatsUpdate = useRef(Date.now());
//   const messageTimestamps = useRef<number[]>([]);

//   // Consumer connection status
//   const [consumerConnected, setConsumerConnected] = useState(false);

//   // Handle incoming WebSocket messages
//   const handleWebSocketMessage = useCallback((message: WebSocketMessage) => {
//     switch (message.type) {
//       case 'sensor_data':
//         if (message.data) {
//           handleSensorData(message.data);
//           updatePerformanceStats();
//         }
//         break;

//       case 'dashboard_welcome':
//         console.log('Dashboard connected:', message);
//         break;

//       case 'connection_status':
//         if (message.consumer_info) {
//           setConsumerConnected(message.consumer_info.kafka_connected);
//         }
//         break;

//       case 'heartbeat':
//         // Handle heartbeat from backend
//         console.log('Heartbeat received:', message.stats_summary);
//         break;

//       case 'server_stats':
//         // Handle server statistics
//         break;

//       default:
//         console.log('Unknown message type:', message.type);
//     }
//   }, []);

//   useEffect(() => {
//     if (lastMessage) {
//       try {
//         const message: WebSocketMessage = JSON.parse(lastMessage);
//         handleWebSocketMessage(message);
//       } catch (error) {
//         console.error('Error parsing WebSocket message:', error);
//       }
//     }
//   }, [lastMessage, handleWebSocketMessage]);

//   const handleSensorData = (data: SensorData) => {
//     const measurementType = data.measurement_type;
    
//     // Update sensor data (keep last 50 readings per type for charts)
//     setSensorData(prev => ({
//       ...prev,
//       [measurementType]: [
//         ...prev[measurementType].slice(-49), // Keep last 49
//         data // Add new one
//       ]
//     }));

//     // Update dashboard statistics
//     setDashboardStats(prev => {
//       const newStats = {
//         ...prev,
//         totalMessages: prev.totalMessages + 1,
//         lastUpdateTime: new Date(),
//         sensorCounts: {
//           ...prev.sensorCounts,
//           [measurementType]: prev.sensorCounts[measurementType] + 1
//         },
//         alertCounts: {
//           ...prev.alertCounts,
//           [data.alert_level]: prev.alertCounts[data.alert_level] + 1
//         }
//       };

//       // Track special events
//       if (data.status === 'ANOMALY') {
//         newStats.anomalyCount = prev.anomalyCount + 1;
//       }
//       if (data.is_burst) {
//         newStats.burstCount = prev.burstCount + 1;
//       }

//       return newStats;
//     });
//   };

//   const updatePerformanceStats = () => {
//     const now = Date.now();
//     messageCountRef.current += 1;
//     messageTimestamps.current.push(now);

//     // Keep only last 60 seconds of timestamps
//     const sixtySecondsAgo = now - 60000;
//     messageTimestamps.current = messageTimestamps.current.filter(
//       timestamp => timestamp > sixtySecondsAgo
//     );

//     // Update messages per second every 5 seconds
//     if (now - lastStatsUpdate.current > 5000) {
//       const messagesInLastMinute = messageTimestamps.current.length;
//       const messagesPerSecond = messagesInLastMinute / 60;

//       setDashboardStats(prev => ({
//         ...prev,
//         messagesPerSecond: Math.round(messagesPerSecond * 10) / 10
//       }));

//       lastStatsUpdate.current = now;
//     }
//   };

//   // Format timestamp for display
//   const formatTime = (date: Date | string | null): string => {
//     if (!date) return 'Never';
//     const d = typeof date === 'string' ? new Date(date) : date;
//     return d.toLocaleTimeString();
//   };

//   // Calculate runtime
//   const getRuntime = (): string => {
//     const now = new Date();
//     const diff = now.getTime() - dashboardStats.startTime.getTime();
//     const hours = Math.floor(diff / 3600000);
//     const minutes = Math.floor((diff % 3600000) / 60000);
//     const seconds = Math.floor((diff % 60000) / 1000);
//     return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}`;
//   };

//   // Get latest sensor values for each type
//   const getLatestSensorValue = (type: keyof typeof sensorData) => {
//     const data = sensorData[type];
//     return data.length > 0 ? data[data.length - 1] : null;
//   };

//   // Connection status indicator
//   const ConnectionStatus: React.FC = () => (
//     <div className={`connection-status ${isConnected ? 'connected' : 'disconnected'}`}>
//       <div className="status-indicator">
//         <span className={`status-dot ${isConnected ? 'green' : 'red'}`}></span>
//         <span className="status-text">
//           {isConnected ? 'Connected' : 'Disconnected'}
//         </span>
//       </div>
//       <div className="connection-details">
//         <span>WebSocket: {isConnected ? '🟢' : '🔴'}</span>
//         <span>Consumer: {consumerConnected ? '🟢' : '🔴'}</span>
//         <span>Rate: {dashboardStats.messagesPerSecond}/sec</span>
//       </div>
//     </div>
//   );

//   // Performance metrics component
//   const PerformanceMetrics: React.FC = () => (
//     <div className="performance-metrics">
//       <h3>📊 Performance Metrics</h3>
//       <div className="metrics-grid">
//         <div className="metric">
//           <span className="metric-label">Runtime</span>
//           <span className="metric-value">{getRuntime()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Total Messages</span>
//           <span className="metric-value">{dashboardStats.totalMessages.toLocaleString()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Messages/Sec</span>
//           <span className="metric-value">{dashboardStats.messagesPerSecond}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Last Update</span>
//           <span className="metric-value">{formatTime(dashboardStats.lastUpdateTime)}</span>
//         </div>
//       </div>
//     </div>
//   );

//   // Sensor summary component
//   const SensorSummary: React.FC = () => (
//     <div className="sensor-summary">
//       <h3>🏭 Sensor Summary</h3>
//       <div className="summary-grid">
//         {Object.entries(dashboardStats.sensorCounts).map(([type, count]) => {
//           const latest = getLatestSensorValue(type as keyof typeof sensorData);
//           return (
//             <div key={type} className="sensor-summary-card">
//               <div className="sensor-type">{type.toUpperCase()}</div>
//               <div className="sensor-count">{count.toLocaleString()}</div>
//               {latest && (
//                 <div className="sensor-latest">
//                   <span className={`alert-badge ${latest.alert_level.toLowerCase()}`}>
//                     {latest.alert_level}
//                   </span>
//                   <span className="sensor-value">
//                     {latest.value} {latest.unit}
//                   </span>
//                 </div>
//               )}
//             </div>
//           );
//         })}
//       </div>
//     </div>
//   );

//   // Alert summary component
//   const AlertSummary: React.FC = () => (
//     <div className="alert-summary">
//       <h3>🚨 Alert Summary</h3>
//       <div className="alert-counts">
//         {Object.entries(dashboardStats.alertCounts).map(([level, count]) => (
//           <div key={level} className={`alert-count ${level.toLowerCase()}`}>
//             <span className="alert-level">{level}</span>
//             <span className="alert-number">{count.toLocaleString()}</span>
//           </div>
//         ))}
//       </div>
//       <div className="special-events">
//         <div className="event">
//           <span className="event-icon">⚠️</span>
//           <span className="event-label">Anomalies</span>
//           <span className="event-count">{dashboardStats.anomalyCount}</span>
//         </div>
//         <div className="event">
//           <span className="event-icon">🔥</span>
//           <span className="event-label">Burst Events</span>
//           <span className="event-count">{dashboardStats.burstCount}</span>
//         </div>
//       </div>
//     </div>
//   );

//   return (
//     <div className="dashboard">
//       {/* Header */}
//       <div className="dashboard-header">
//         <div className="header-title">
//           <h1>🏭 Steel Plant Monitoring Dashboard</h1>
//           <p>Real-time sensor data from Laptop 1 Kafka Producer</p>
//         </div>
//         <ConnectionStatus />
//       </div>

//       {/* Status Cards */}
//       <div className="status-cards">
//         <PerformanceMetrics />
//         <SensorSummary />
//         <AlertSummary />
//       </div>

//       {/* Alert Panel */}
//       <AlertPanel 
//         sensorData={sensorData}
//         alertCounts={dashboardStats.alertCounts}
//       />

//       {/* Charts Section */}
//       <div className="charts-section">
//         <div className="charts-header">
//           <h2>📈 Real-time Sensor Data</h2>
//           <div className="charts-info">
//             <span>Displaying last 50 readings per sensor type</span>
//             <span className={`data-status ${isConnected ? 'live' : 'offline'}`}>
//               {isConnected ? '🔴 LIVE' : '⚫ OFFLINE'}
//             </span>
//           </div>
//         </div>

//         <div className="charts-grid">
//           {/* Temperature Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="🌡️ Temperature Sensors"
//               data={sensorData.temperature}
//               color="#ff6b6b"
//               unit="°C"
//               type="temperature"
//             />
//           </div>

//           {/* Pressure Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="⚡ Pressure Sensors"
//               data={sensorData.pressure}
//               color="#4ecdc4"
//               unit="Bar"
//               type="pressure"
//             />
//           </div>

//           {/* Flow Rate Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="💧 Flow Rate Sensors"
//               data={sensorData.flow_rate}
//               color="#45b7d1"
//               unit="L/min"
//               type="flow_rate"
//             />
//           </div>
//         </div>
//       </div>

//       {/* Footer */}
//       <div className="dashboard-footer">
//         <div className="footer-info">
//           <span>Laptop 2 Dashboard • Kafka Consumer • FastAPI WebSocket</span>
//           <span>Connected to: ws://localhost:8000/ws/dashboard</span>
//         </div>
//       </div>
//     </div>
//   );
// };

// export default Dashboard;

// import React, { useState, useEffect, useRef, useCallback } from 'react';
// import { useWebSocket } from '../hooks/useWebSocket';
// import type { SensorData, WebSocketMessage, DashboardStats, SensorType, AlertLevel } from '../types/sensor';
// import SensorChart from './SensorChart';
// import AlertPanel from './AlertPanel';
// import './Dashboard.css';

// const Dashboard: React.FC = () => {
//   // WebSocket connection with debug enabled
//   const { 
//     isConnected, 
//     lastMessage
//   } = useWebSocket('ws://localhost:8000/ws/dashboard', {
//     debug: true
//   });

//   // Real-time sensor data state
//   const [sensorData, setSensorData] = useState<{
//     temperature: SensorData[];
//     pressure: SensorData[];
//     flow_rate: SensorData[];
//   }>({
//     temperature: [],
//     pressure: [],
//     flow_rate: []
//   });

//   // Dashboard statistics
//   const [dashboardStats, setDashboardStats] = useState<DashboardStats>({
//     totalMessages: 0,
//     messagesPerSecond: 0,
//     alertCounts: {
//       NORMAL: 0,
//       WARNING: 0,
//       CRITICAL: 0
//     },
//     sensorCounts: {
//       temperature: 0,
//       pressure: 0,
//       flow_rate: 0
//     },
//     anomalyCount: 0,
//     burstCount: 0,
//     startTime: new Date(),
//     lastUpdateTime: null
//   });

//   // Debug state
//   const [debugMessages, setDebugMessages] = useState<any[]>([]);

//   // Performance tracking
//   const messageCountRef = useRef(0);
//   const lastStatsUpdate = useRef(Date.now());
//   const messageTimestamps = useRef<number[]>([]);

//   // Consumer connection status
//   const [consumerConnected, setConsumerConnected] = useState(false);

//   // Handle incoming WebSocket messages
//   const handleWebSocketMessage = useCallback((message: WebSocketMessage) => {
//     // Log ALL incoming messages for debugging
//     console.log('[Dashboard] Received message:', message);
    
//     // Add to debug messages (keep last 10)
//     setDebugMessages(prev => [
//       { timestamp: new Date().toLocaleTimeString(), message },
//       ...prev.slice(0, 9)
//     ]);

//     switch (message.type) {
//       case 'sensor_data':
//         console.log('[Dashboard] SENSOR DATA RECEIVED!', message.data);
//         if (message.data) {
//           handleSensorData(message.data);
//           updatePerformanceStats();
//         }
//         break;

//       case 'dashboard_welcome':
//         console.log('[Dashboard] Welcome message:', message);
//         if (message.server_status) {
//           setConsumerConnected(message.server_status.consumer_connected);
//         }
//         break;

//       case 'connection_status':
//         console.log('[Dashboard] Connection status:', message);
//         if (message.consumer_info) {
//           setConsumerConnected(message.consumer_info.kafka_connected);
//         }
//         break;

//       case 'heartbeat':
//         console.log('[Dashboard] Heartbeat:', message);
//         if (message.stats_summary) {
//           setConsumerConnected(true);
//           console.log('[Dashboard] Consumer stats:', message.stats_summary);
//         }
//         break;

//       case 'server_stats':
//         console.log('[Dashboard] Server stats:', message);
//         break;

//       case 'pong':
//         // Just acknowledge pong, don't log as unknown
//         break;

//       default:
//         console.log('[Dashboard] Unknown message type:', message.type, message);
//     }
//   }, []);

//   useEffect(() => {
//     if (lastMessage) {
//       try {
//         const message: WebSocketMessage = JSON.parse(lastMessage);
//         handleWebSocketMessage(message);
//       } catch (error) {
//         console.error('[Dashboard] Error parsing WebSocket message:', error, lastMessage);
//       }
//     }
//   }, [lastMessage, handleWebSocketMessage]);

//   const handleSensorData = (data: any) => {
//     console.log('[Dashboard] Processing sensor data:', data);
    
//     // Get measurement type from the data (consumer.py adds this field)
//     const measurementType = data.measurement_type as SensorType;
    
//     if (!measurementType || !['temperature', 'pressure', 'flow_rate'].includes(measurementType)) {
//       console.warn('[Dashboard] Invalid measurement type:', measurementType, data);
//       return;
//     }

//     // Create sensor data item matching the structure from consumer.py
//     const sensorDataItem: SensorData = {
//       sensor_id: data.sensor_id || 'unknown',
//       value: typeof data.value === 'number' ? data.value : parseFloat(data.value) || 0,
//       unit: data.unit || '',
//       location: data.location || 'Unknown Location',
//       alert_level: (data.alert_level as AlertLevel) || 'NORMAL',
//       timestamp: data.timestamp || new Date().toISOString(),
//       measurement_type: measurementType,
//       status: data.status,
//       is_burst: data.is_burst || false,
//       latency_ms: data.latency_ms,
//       received_timestamp: data.received_timestamp,
//       sensor_type: data.sensor_type,
//       // Include additional fields from producer
//       operator: data.operator,
//       shift: data.shift,
//       equipment_id: data.equipment_id,
//       steel_grade: data.steel_grade,
//       production_line: data.production_line
//     };
    
//     console.log('[Dashboard] Created sensor data item:', sensorDataItem);
    
//     // Update sensor data (keep last 50 readings per type for charts)
//     setSensorData(prev => {
//       const newData = {
//         ...prev,
//         [measurementType]: [
//           ...prev[measurementType].slice(-49), // Keep last 49
//           sensorDataItem // Add new one
//         ]
//       };
//       console.log('[Dashboard] Updated sensor data:', newData);
//       return newData;
//     });

//     // Update dashboard statistics
//     setDashboardStats(prev => {
//       const newStats = {
//         ...prev,
//         totalMessages: prev.totalMessages + 1,
//         lastUpdateTime: new Date(),
//         sensorCounts: {
//           ...prev.sensorCounts,
//           [measurementType]: prev.sensorCounts[measurementType] + 1
//         },
//         alertCounts: {
//           ...prev.alertCounts,
//           [sensorDataItem.alert_level]: prev.alertCounts[sensorDataItem.alert_level] + 1
//         }
//       };

//       // Track special events
//       if (sensorDataItem.status === 'ANOMALY') {
//         newStats.anomalyCount = prev.anomalyCount + 1;
//       }
//       if (sensorDataItem.is_burst) {
//         newStats.burstCount = prev.burstCount + 1;
//       }

//       console.log('[Dashboard] Updated stats:', newStats);
//       return newStats;
//     });
//   };

//   const updatePerformanceStats = () => {
//     const now = Date.now();
//     messageCountRef.current += 1;
//     messageTimestamps.current.push(now);

//     // Keep only last 60 seconds of timestamps
//     const sixtySecondsAgo = now - 60000;
//     messageTimestamps.current = messageTimestamps.current.filter(
//       timestamp => timestamp > sixtySecondsAgo
//     );

//     // Update messages per second every 5 seconds
//     if (now - lastStatsUpdate.current > 5000) {
//       const messagesInLastMinute = messageTimestamps.current.length;
//       const messagesPerSecond = messagesInLastMinute / 60;

//       setDashboardStats(prev => ({
//         ...prev,
//         messagesPerSecond: Math.round(messagesPerSecond * 10) / 10
//       }));

//       lastStatsUpdate.current = now;
//     }
//   };

//   // Format timestamp for display
//   const formatTime = (date: Date | string | null): string => {
//     if (!date) return 'Never';
//     const d = typeof date === 'string' ? new Date(date) : date;
//     return d.toLocaleTimeString();
//   };

//   // Calculate runtime
//   const getRuntime = (): string => {
//     const now = new Date();
//     const diff = now.getTime() - dashboardStats.startTime.getTime();
//     const hours = Math.floor(diff / 3600000);
//     const minutes = Math.floor((diff % 3600000) / 60000);
//     const seconds = Math.floor((diff % 60000) / 1000);
//     return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}`;
//   };

//   // Get latest sensor values for each type
//   const getLatestSensorValue = (type: SensorType) => {
//     const data = sensorData[type];
//     return data.length > 0 ? data[data.length - 1] : null;
//   };

//   // Connection status indicator
//   const ConnectionStatus: React.FC = () => (
//     <div className={`connection-status ${isConnected ? 'connected' : 'disconnected'}`}>
//       <div className="status-indicator">
//         <span className={`status-dot ${isConnected ? 'green' : 'red'}`}></span>
//         <span className="status-text">
//           {isConnected ? 'Connected' : 'Disconnected'}
//         </span>
//       </div>
//       <div className="connection-details">
//         <span>WebSocket: {isConnected ? 'Connected' : 'Disconnected'}</span>
//         <span>Consumer: {consumerConnected ? 'Connected' : 'Disconnected'}</span>
//         <span>Rate: {dashboardStats.messagesPerSecond}/sec</span>
//       </div>
//     </div>
//   );

//   // Debug panel
//   const DebugPanel: React.FC = () => (
//     <div style={{ 
//       position: 'fixed',
//       top: '10px',
//       right: '10px',
//       width: '300px',
//       height: '400px',
//       backgroundColor: '#1a1a1a',
//       color: '#fff',
//       padding: '10px',
//       fontSize: '11px',
//       fontFamily: 'monospace',
//       border: '1px solid #333',
//       borderRadius: '5px',
//       overflow: 'auto',
//       zIndex: 9999
//     }}>
//       <h4 style={{ margin: '0 0 10px 0', color: '#4CAF50' }}>Debug Panel</h4>
//       <div><strong>Connected:</strong> {isConnected ? 'Yes' : 'No'}</div>
//       <div><strong>Consumer:</strong> {consumerConnected ? 'Yes' : 'No'}</div>
//       <div><strong>Messages:</strong> {dashboardStats.totalMessages}</div>
//       <div><strong>Sensor Data:</strong></div>
//       <div style={{ marginLeft: '10px' }}>
//         <div>Temperature: {sensorData.temperature.length}</div>
//         <div>Pressure: {sensorData.pressure.length}</div>
//         <div>Flow Rate: {sensorData.flow_rate.length}</div>
//       </div>
//       <hr style={{ margin: '10px 0', border: '1px solid #333' }} />
//       <div><strong>Recent Messages:</strong></div>
//       {debugMessages.length === 0 ? (
//         <div style={{ color: '#666' }}>No messages yet</div>
//       ) : (
//         debugMessages.map((msg, idx) => (
//           <div key={idx} style={{ 
//             marginBottom: '5px', 
//             padding: '3px',
//             backgroundColor: msg.message.type === 'sensor_data' ? '#0a4d0a' : '#333',
//             borderRadius: '3px'
//           }}>
//             <div style={{ fontWeight: 'bold' }}>{msg.timestamp} - {msg.message.type}</div>
//             {msg.message.type === 'sensor_data' && (
//               <div style={{ fontSize: '10px' }}>
//                 {msg.message.data?.measurement_type}: {msg.message.data?.value} {msg.message.data?.unit}
//               </div>
//             )}
//           </div>
//         ))
//       )}
//     </div>
//   );

//   // Performance metrics component
//   const PerformanceMetrics: React.FC = () => (
//     <div className="performance-metrics">
//       <h3>Performance Metrics</h3>
//       <div className="metrics-grid">
//         <div className="metric">
//           <span className="metric-label">Runtime</span>
//           <span className="metric-value">{getRuntime()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Total Messages</span>
//           <span className="metric-value">{dashboardStats.totalMessages.toLocaleString()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Messages/Sec</span>
//           <span className="metric-value">{dashboardStats.messagesPerSecond}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Last Update</span>
//           <span className="metric-value">{formatTime(dashboardStats.lastUpdateTime)}</span>
//         </div>
//       </div>
//     </div>
//   );

//   // Sensor summary component
//   const SensorSummary: React.FC = () => (
//     <div className="sensor-summary">
//       <h3>Sensor Summary</h3>
//       <div className="summary-grid">
//         {(Object.entries(dashboardStats.sensorCounts) as [SensorType, number][]).map(([type, count]) => {
//           const latest = getLatestSensorValue(type);
//           return (
//             <div key={type} className="sensor-summary-card">
//               <div className="sensor-type">{type.toUpperCase()}</div>
//               <div className="sensor-count">{count.toLocaleString()}</div>
//               {latest && (
//                 <div className="sensor-latest">
//                   <span className={`alert-badge ${latest.alert_level.toLowerCase()}`}>
//                     {latest.alert_level}
//                   </span>
//                   <span className="sensor-value">
//                     {latest.value} {latest.unit}
//                   </span>
//                 </div>
//               )}
//             </div>
//           );
//         })}
//       </div>
//     </div>
//   );

//   // Alert summary component
//   const AlertSummary: React.FC = () => (
//     <div className="alert-summary">
//       <h3>Alert Summary</h3>
//       <div className="alert-counts">
//         {(Object.entries(dashboardStats.alertCounts) as [AlertLevel, number][]).map(([level, count]) => (
//           <div key={level} className={`alert-count ${level.toLowerCase()}`}>
//             <span className="alert-level">{level}</span>
//             <span className="alert-number">{count.toLocaleString()}</span>
//           </div>
//         ))}
//       </div>
//       <div className="special-events">
//         <div className="event">
//           <span className="event-icon">Warning</span>
//           <span className="event-label">Anomalies</span>
//           <span className="event-count">{dashboardStats.anomalyCount}</span>
//         </div>
//         <div className="event">
//           <span className="event-icon">Burst</span>
//           <span className="event-label">Burst Events</span>
//           <span className="event-count">{dashboardStats.burstCount}</span>
//         </div>
//       </div>
//     </div>
//   );

//   return (
//     <div className="dashboard">
//       <DebugPanel />
      
//       {/* Header */}
//       <div className="dashboard-header">
//         <div className="header-title">
//           <h1>Steel Plant Monitoring Dashboard</h1>
//           <p>Real-time sensor data from Laptop 1 Kafka Producer</p>
//         </div>
//         <ConnectionStatus />
//       </div>

//       {/* Status Cards */}
//       <div className="status-cards">
//         <PerformanceMetrics />
//         <SensorSummary />
//         <AlertSummary />
//       </div>

//       {/* Alert Panel */}
//       <AlertPanel 
//         sensorData={sensorData}
//         alertCounts={dashboardStats.alertCounts}
//       />

//       {/* Charts Section */}
//       <div className="charts-section">
//         <div className="charts-header">
//           <h2>Real-time Sensor Data</h2>
//           <div className="charts-info">
//             <span>Displaying last 50 readings per sensor type</span>
//             <span className={`data-status ${isConnected ? 'live' : 'offline'}`}>
//               {isConnected ? 'LIVE' : 'OFFLINE'}
//             </span>
//           </div>
//         </div>

//         <div className="charts-grid">
//           {/* Temperature Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Temperature Sensors"
//               data={sensorData.temperature}
//               color="#ff6b6b"
//               unit="°C"
//               type="temperature"
//             />
//           </div>

//           {/* Pressure Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Pressure Sensors"
//               data={sensorData.pressure}
//               color="#4ecdc4"
//               unit="Bar"
//               type="pressure"
//             />
//           </div>

//           {/* Flow Rate Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Flow Rate Sensors"
//               data={sensorData.flow_rate}
//               color="#45b7d1"
//               unit="L/min"
//               type="flow_rate"
//             />
//           </div>
//         </div>
//       </div>

//       {/* Footer */}
//       <div className="dashboard-footer">
//         <div className="footer-info">
//           <span>Laptop 2 Dashboard • Kafka Consumer • FastAPI WebSocket</span>
//           <span>Connected to: ws://localhost:8000/ws/dashboard</span>
//         </div>
//       </div>
//     </div>
//   );
// };

// export default Dashboard;

// import React, { useState, useEffect, useRef, useCallback } from 'react';
// import { useWebSocket } from '../hooks/useWebSocket';
// import type { SensorData, WebSocketMessage, DashboardStats, SensorType, AlertLevel } from '../types/sensor';
// import SensorChart from './SensorChart';
// import AlertPanel from './AlertPanel';
// import './Dashboard.css';

// // Define interface for incoming sensor data to fix eslint any type error
// interface IncomingSensorData {
//   sensor_id: string;
//   value: number;
//   unit: string;
//   location: string;
//   alert_level: AlertLevel;
//   timestamp: string;
//   measurement_type: SensorType;
//   status?: string;
//   is_burst?: boolean;
//   latency_ms?: number;
//   received_timestamp?: string;
//   sensor_type?: string;
//   operator?: string;
//   shift?: string;
//   equipment_id?: string;
//   steel_grade?: string;
//   production_line?: string;
// }

// const Dashboard: React.FC = () => {
//   // WebSocket connection
//   const { 
//     isConnected, 
//     lastMessage
//   } = useWebSocket('ws://localhost:8000/ws/dashboard');

//   // Real-time sensor data state
//   const [sensorData, setSensorData] = useState<{
//     temperature: SensorData[];
//     pressure: SensorData[];
//     flow_rate: SensorData[];
//   }>({
//     temperature: [],
//     pressure: [],
//     flow_rate: []
//   });

//   // Dashboard statistics
//   const [dashboardStats, setDashboardStats] = useState<DashboardStats>({
//     totalMessages: 0,
//     messagesPerSecond: 0,
//     alertCounts: {
//       NORMAL: 0,
//       WARNING: 0,
//       CRITICAL: 0
//     },
//     sensorCounts: {
//       temperature: 0,
//       pressure: 0,
//       flow_rate: 0
//     },
//     anomalyCount: 0,
//     burstCount: 0,
//     startTime: new Date(),
//     lastUpdateTime: null
//   });

//   // Performance tracking
//   const messageCountRef = useRef(0);
//   const lastStatsUpdate = useRef(Date.now());
//   const messageTimestamps = useRef<number[]>([]);

//   // Consumer connection status
//   const [consumerConnected, setConsumerConnected] = useState(false);

//   // Handle incoming WebSocket messages
//   const handleWebSocketMessage = useCallback((message: WebSocketMessage) => {
//     switch (message.type) {
//       case 'sensor_data':
//         if (message.data) {
//           handleSensorData(message.data);
//           updatePerformanceStats();
//         }
//         break;

//       case 'dashboard_welcome':
//         if (message.server_status) {
//           setConsumerConnected(message.server_status.consumer_connected);
//         }
//         break;

//       case 'connection_status':
//         if (message.consumer_info) {
//           setConsumerConnected(message.consumer_info.kafka_connected);
//         }
//         break;

//       case 'heartbeat':
//         if (message.stats_summary) {
//           setConsumerConnected(true);
//         }
//         break;

//       case 'server_stats':
//         break;

//       case 'pong':
//         // Just acknowledge pong, don't log as unknown
//         break;

//       default:
//         console.log('Unknown message type:', message.type);
//     }
//   }, []);

//   useEffect(() => {
//     if (lastMessage) {
//       try {
//         const message: WebSocketMessage = JSON.parse(lastMessage);
//         handleWebSocketMessage(message);
//       } catch (error) {
//         console.error('Error parsing WebSocket message:', error);
//       }
//     }
//   }, [lastMessage, handleWebSocketMessage]);

//   const handleSensorData = (data: IncomingSensorData) => {
//     // Get measurement type from the data (consumer.py adds this field)
//     const measurementType = data.measurement_type;
    
//     if (!measurementType || !['temperature', 'pressure', 'flow_rate'].includes(measurementType)) {
//       console.warn('Invalid measurement type:', measurementType);
//       return;
//     }

//     // Create sensor data item matching the structure from consumer.py
//     const sensorDataItem: SensorData = {
//       sensor_id: data.sensor_id || 'unknown',
//       value: typeof data.value === 'number' ? data.value : parseFloat(data.value) || 0,
//       unit: data.unit || '',
//       location: data.location || 'Unknown Location',
//       alert_level: data.alert_level || 'NORMAL',
//       timestamp: data.timestamp || new Date().toISOString(),
//       measurement_type: measurementType,
//       status: data.status,
//       is_burst: data.is_burst || false,
//       latency_ms: data.latency_ms,
//       received_timestamp: data.received_timestamp,
//       sensor_type: data.sensor_type,
//       // Include additional fields from producer
//       operator: data.operator,
//       shift: data.shift,
//       equipment_id: data.equipment_id,
//       steel_grade: data.steel_grade,
//       production_line: data.production_line
//     };
    
//     // Update sensor data (keep last 50 readings per type for charts)
//     setSensorData(prev => ({
//       ...prev,
//       [measurementType]: [
//         ...prev[measurementType].slice(-49), // Keep last 49
//         sensorDataItem // Add new one
//       ]
//     }));

//     // Update dashboard statistics
//     setDashboardStats(prev => {
//       const newStats = {
//         ...prev,
//         totalMessages: prev.totalMessages + 1,
//         lastUpdateTime: new Date(),
//         sensorCounts: {
//           ...prev.sensorCounts,
//           [measurementType]: prev.sensorCounts[measurementType] + 1
//         },
//         alertCounts: {
//           ...prev.alertCounts,
//           [sensorDataItem.alert_level]: prev.alertCounts[sensorDataItem.alert_level] + 1
//         }
//       };

//       // Track special events
//       if (sensorDataItem.status === 'ANOMALY') {
//         newStats.anomalyCount = prev.anomalyCount + 1;
//       }
//       if (sensorDataItem.is_burst) {
//         newStats.burstCount = prev.burstCount + 1;
//       }

//       return newStats;
//     });
//   };

//   const updatePerformanceStats = () => {
//     const now = Date.now();
//     messageCountRef.current += 1;
//     messageTimestamps.current.push(now);

//     // Keep only last 60 seconds of timestamps
//     const sixtySecondsAgo = now - 60000;
//     messageTimestamps.current = messageTimestamps.current.filter(
//       timestamp => timestamp > sixtySecondsAgo
//     );

//     // Update messages per second every 5 seconds
//     if (now - lastStatsUpdate.current > 5000) {
//       const messagesInLastMinute = messageTimestamps.current.length;
//       const messagesPerSecond = messagesInLastMinute / 60;

//       setDashboardStats(prev => ({
//         ...prev,
//         messagesPerSecond: Math.round(messagesPerSecond * 10) / 10
//       }));

//       lastStatsUpdate.current = now;
//     }
//   };

//   // Format timestamp for display
//   const formatTime = (date: Date | string | null): string => {
//     if (!date) return 'Never';
//     const d = typeof date === 'string' ? new Date(date) : date;
//     return d.toLocaleTimeString();
//   };

//   // Calculate runtime
//   const getRuntime = (): string => {
//     const now = new Date();
//     const diff = now.getTime() - dashboardStats.startTime.getTime();
//     const hours = Math.floor(diff / 3600000);
//     const minutes = Math.floor((diff % 3600000) / 60000);
//     const seconds = Math.floor((diff % 60000) / 1000);
//     return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}`;
//   };

//   // Get latest sensor values for each type
//   const getLatestSensorValue = (type: SensorType) => {
//     const data = sensorData[type];
//     return data.length > 0 ? data[data.length - 1] : null;
//   };

//   // Connection status indicator
//   const ConnectionStatus: React.FC = () => (
//     <div className={`connection-status ${isConnected ? 'connected' : 'disconnected'}`}>
//       <div className="status-indicator">
//         <span className={`status-dot ${isConnected ? 'green' : 'red'}`}></span>
//         <span className="status-text">
//           {isConnected ? 'Connected' : 'Disconnected'}
//         </span>
//       </div>
//       <div className="connection-details">
//         <span>WebSocket: {isConnected ? 'Connected' : 'Disconnected'}</span>
//         <span>Consumer: {consumerConnected ? 'Connected' : 'Disconnected'}</span>
//         <span>Rate: {dashboardStats.messagesPerSecond}/sec</span>
//       </div>
//     </div>
//   );

//   // Performance metrics component
//   const PerformanceMetrics: React.FC = () => (
//     <div className="performance-metrics">
//       <h3>Performance Metrics</h3>
//       <div className="metrics-grid">
//         <div className="metric">
//           <span className="metric-label">Runtime</span>
//           <span className="metric-value">{getRuntime()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Total Messages</span>
//           <span className="metric-value">{dashboardStats.totalMessages.toLocaleString()}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Messages/Sec</span>
//           <span className="metric-value">{dashboardStats.messagesPerSecond}</span>
//         </div>
//         <div className="metric">
//           <span className="metric-label">Last Update</span>
//           <span className="metric-value">{formatTime(dashboardStats.lastUpdateTime)}</span>
//         </div>
//       </div>
//     </div>
//   );

//   // Sensor summary component
//   const SensorSummary: React.FC = () => (
//     <div className="sensor-summary">
//       <h3>Sensor Summary</h3>
//       <div className="summary-grid">
//         {(Object.entries(dashboardStats.sensorCounts) as [SensorType, number][]).map(([type, count]) => {
//           const latest = getLatestSensorValue(type);
//           return (
//             <div key={type} className="sensor-summary-card">
//               <div className="sensor-type">{type.toUpperCase()}</div>
//               <div className="sensor-count">{count.toLocaleString()}</div>
//               {latest && (
//                 <div className="sensor-latest">
//                   <span className={`alert-badge ${latest.alert_level.toLowerCase()}`}>
//                     {latest.alert_level}
//                   </span>
//                   <span className="sensor-value">
//                     {latest.value} {latest.unit}
//                   </span>
//                 </div>
//               )}
//             </div>
//           );
//         })}
//       </div>
//     </div>
//   );

//   // Alert summary component
//   const AlertSummary: React.FC = () => (
//     <div className="alert-summary">
//       <h3>Alert Summary</h3>
//       <div className="alert-counts">
//         {(Object.entries(dashboardStats.alertCounts) as [AlertLevel, number][]).map(([level, count]) => (
//           <div key={level} className={`alert-count ${level.toLowerCase()}`}>
//             <span className="alert-level">{level}</span>
//             <span className="alert-number">{count.toLocaleString()}</span>
//           </div>
//         ))}
//       </div>
//       <div className="special-events">
//         <div className="event">
//           <span className="event-icon">Warning</span>
//           <span className="event-label">Anomalies</span>
//           <span className="event-count">{dashboardStats.anomalyCount}</span>
//         </div>
//         <div className="event">
//           <span className="event-icon">Burst</span>
//           <span className="event-label">Burst Events</span>
//           <span className="event-count">{dashboardStats.burstCount}</span>
//         </div>
//       </div>
//     </div>
//   );

//   return (
//     <div className="dashboard">
//       {/* Header */}
//       <div className="dashboard-header">
//         <div className="header-title">
//           <h1>Steel Plant Monitoring Dashboard</h1>
//           <p>Real-time sensor data from Laptop 1 Kafka Producer</p>
//         </div>
//         <ConnectionStatus />
//       </div>

//       {/* Status Cards */}
//       <div className="status-cards">
//         <PerformanceMetrics />
//         <SensorSummary />
//         <AlertSummary />
//       </div>

//       {/* Alert Panel */}
//       <AlertPanel 
//         sensorData={sensorData}
//         alertCounts={dashboardStats.alertCounts}
//       />

//       {/* Charts Section */}
//       <div className="charts-section">
//         <div className="charts-header">
//           <h2>Real-time Sensor Data</h2>
//           <div className="charts-info">
//             <span>Displaying last 50 readings per sensor type</span>
//             <span className={`data-status ${isConnected ? 'live' : 'offline'}`}>
//               {isConnected ? 'LIVE' : 'OFFLINE'}
//             </span>
//           </div>
//         </div>

//         <div className="charts-grid">
//           {/* Temperature Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Temperature Sensors"
//               data={sensorData.temperature}
//               color="#ff6b6b"
//               unit="°C"
//               type="temperature"
//             />
//           </div>

//           {/* Pressure Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Pressure Sensors"
//               data={sensorData.pressure}
//               color="#4ecdc4"
//               unit="Bar"
//               type="pressure"
//             />
//           </div>

//           {/* Flow Rate Chart */}
//           <div className="chart-container">
//             <SensorChart
//               title="Flow Rate Sensors"
//               data={sensorData.flow_rate}
//               color="#45b7d1"
//               unit="L/min"
//               type="flow_rate"
//             />
//           </div>
//         </div>
//       </div>

//       {/* Footer */}
//       <div className="dashboard-footer">
//         <div className="footer-info">
//           <span>Laptop 2 Dashboard • Kafka Consumer • FastAPI WebSocket</span>
//           <span>Connected to: ws://localhost:8000/ws/dashboard</span>
//         </div>
//       </div>
//     </div>
//   );
// };

// export default Dashboard;


import React, { useState, useEffect, useRef, useCallback } from 'react';
import { useWebSocket } from '../hooks/useWebSocket';
import type { SensorData, WebSocketMessage, DashboardStats, SensorType, AlertLevel } from '../types/sensor';
import SensorChart from './SensorChart';
import AlertPanel from './AlertPanel';
import './Dashboard.css';

// Define interface for incoming sensor data to fix eslint any type error
interface IncomingSensorData {
  sensor_id: string;
  value: number;
  unit: string;
  location: string;
  alert_level: AlertLevel;
  timestamp: string;
  measurement_type: SensorType;
  status?: string;
  is_burst?: boolean;
  latency_ms?: number;
  received_timestamp?: string;
  sensor_type?: string;
  operator?: string;
  shift?: string;
  equipment_id?: string;
  steel_grade?: string;
  production_line?: string;
}

const Dashboard: React.FC = () => {
  // WebSocket connection
  const { 
    isConnected, 
    lastMessage
  } = useWebSocket('ws://localhost:8000/ws/dashboard');

  // Real-time sensor data state
  const [sensorData, setSensorData] = useState<{
    temperature: SensorData[];
    pressure: SensorData[];
    flow_rate: SensorData[];
  }>({
    temperature: [],
    pressure: [],
    flow_rate: []
  });

  // Dashboard statistics
  const [dashboardStats, setDashboardStats] = useState<DashboardStats>({
    totalMessages: 0,
    messagesPerSecond: 0,
    alertCounts: {
      NORMAL: 0,
      WARNING: 0,
      CRITICAL: 0
    },
    sensorCounts: {
      temperature: 0,
      pressure: 0,
      flow_rate: 0
    },
    anomalyCount: 0,
    burstCount: 0,
    startTime: new Date(),
    lastUpdateTime: null
  });

  // Performance tracking
  const messageCountRef = useRef(0);
  const lastStatsUpdate = useRef(Date.now());
  const messageTimestamps = useRef<number[]>([]);

  // Consumer connection status
  const [consumerConnected, setConsumerConnected] = useState(false);

  // Handle incoming WebSocket messages
  const handleWebSocketMessage = useCallback((message: WebSocketMessage) => {
    switch (message.type) {
      case 'sensor_data':
        if (message.data) {
          handleSensorData(message.data);
          updatePerformanceStats();
        }
        break;

      case 'dashboard_welcome':
        if (message.server_status) {
          setConsumerConnected(message.server_status.consumer_connected);
        }
        break;

      case 'connection_status':
        if (message.consumer_info) {
          setConsumerConnected(message.consumer_info.kafka_connected);
        }
        break;

      case 'heartbeat':
        if (message.stats_summary) {
          setConsumerConnected(true);
        }
        break;

      case 'server_stats':
        break;

      case 'pong':
        // Just acknowledge pong, don't log as unknown
        break;

      default:
        console.log('Unknown message type:', message.type);
    }
  }, []);

  useEffect(() => {
    if (lastMessage) {
      try {
        const message: WebSocketMessage = JSON.parse(lastMessage);
        handleWebSocketMessage(message);
      } catch (error) {
        console.error('Error parsing WebSocket message:', error);
      }
    }
  }, [lastMessage, handleWebSocketMessage]);

  const handleSensorData = (data: IncomingSensorData) => {
    // Get measurement type from the data (consumer.py adds this field)
    const measurementType = data.measurement_type;
    
    if (!measurementType || !['temperature', 'pressure', 'flow_rate'].includes(measurementType)) {
      console.warn('Invalid measurement type:', measurementType);
      return;
    }

    // Create sensor data item matching the structure from consumer.py
    const sensorDataItem: SensorData = {
      sensor_id: data.sensor_id || 'unknown',
      value: typeof data.value === 'number' ? data.value : parseFloat(data.value) || 0,
      unit: data.unit || '',
      location: data.location || 'Unknown Location',
      alert_level: data.alert_level || 'NORMAL',
      timestamp: data.timestamp || new Date().toISOString(),
      measurement_type: measurementType,
      status: data.status,
      is_burst: data.is_burst || false,
      latency_ms: data.latency_ms,
      received_timestamp: data.received_timestamp,
      sensor_type: data.sensor_type,
      // Include additional fields from producer
      operator: data.operator,
      shift: data.shift,
      equipment_id: data.equipment_id,
      steel_grade: data.steel_grade,
      production_line: data.production_line
    };
    
    // Update sensor data (keep last 50 readings per type for charts)
    setSensorData(prev => ({
      ...prev,
      [measurementType]: [
        ...prev[measurementType].slice(-49), // Keep last 49
        sensorDataItem // Add new one
      ]
    }));

    // Update dashboard statistics
    setDashboardStats(prev => {
      const newStats = {
        ...prev,
        totalMessages: prev.totalMessages + 1,
        lastUpdateTime: new Date(),
        sensorCounts: {
          ...prev.sensorCounts,
          [measurementType]: prev.sensorCounts[measurementType] + 1
        },
        alertCounts: {
          ...prev.alertCounts,
          [sensorDataItem.alert_level]: prev.alertCounts[sensorDataItem.alert_level] + 1
        }
      };

      // Track special events
      if (sensorDataItem.status === 'ANOMALY') {
        newStats.anomalyCount = prev.anomalyCount + 1;
      }
      if (sensorDataItem.is_burst) {
        newStats.burstCount = prev.burstCount + 1;
      }

      return newStats;
    });
  };

  const updatePerformanceStats = () => {
    const now = Date.now();
    messageCountRef.current += 1;
    messageTimestamps.current.push(now);

    // Keep only last 60 seconds of timestamps
    const sixtySecondsAgo = now - 60000;
    messageTimestamps.current = messageTimestamps.current.filter(
      timestamp => timestamp > sixtySecondsAgo
    );

    // Update messages per second every 5 seconds
    if (now - lastStatsUpdate.current > 5000) {
      const messagesInLastMinute = messageTimestamps.current.length;
      const messagesPerSecond = messagesInLastMinute / 60;

      setDashboardStats(prev => ({
        ...prev,
        messagesPerSecond: Math.round(messagesPerSecond * 10) / 10
      }));

      lastStatsUpdate.current = now;
    }
  };

  // Format timestamp for display
  const formatTime = (date: Date | string | null): string => {
    if (!date) return 'Never';
    const d = typeof date === 'string' ? new Date(date) : date;
    return d.toLocaleTimeString();
  };

  // Calculate runtime
  const getRuntime = (): string => {
    const now = new Date();
    const diff = now.getTime() - dashboardStats.startTime.getTime();
    const hours = Math.floor(diff / 3600000);
    const minutes = Math.floor((diff % 3600000) / 60000);
    const seconds = Math.floor((diff % 60000) / 1000);
    return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}`;
  };

  // Get latest sensor values for each type
  const getLatestSensorValue = (type: SensorType) => {
    const data = sensorData[type];
    return data.length > 0 ? data[data.length - 1] : null;
  };

  // Connection status indicator
  const ConnectionStatus: React.FC = () => (
    <div className={`connection-status ${isConnected ? 'connected' : 'disconnected'}`}>
      <div className="status-indicator">
        <span className={`status-dot ${isConnected ? 'green' : 'red'}`}></span>
        <span className="status-text">
          {isConnected ? 'Connected' : 'Disconnected'}
        </span>
      </div>
      <div className="connection-details">
        <span>WebSocket: {isConnected ? 'Connected' : 'Disconnected'}</span>
        <span>Consumer: {consumerConnected ? 'Connected' : 'Disconnected'}</span>
        <span>Rate: {dashboardStats.messagesPerSecond}/sec</span>
      </div>
    </div>
  );

  // Performance metrics component
  const PerformanceMetrics: React.FC = () => (
    <div className="performance-metrics">
      <h3>Performance Metrics</h3>
      <div className="metrics-grid">
        <div className="metric">
          <span className="metric-label">Runtime</span>
          <span className="metric-value">{getRuntime()}</span>
        </div>
        <div className="metric">
          <span className="metric-label">Total Messages</span>
          <span className="metric-value">{dashboardStats.totalMessages.toLocaleString()}</span>
        </div>
        <div className="metric">
          <span className="metric-label">Messages/Sec</span>
          <span className="metric-value">{dashboardStats.messagesPerSecond}</span>
        </div>
        <div className="metric">
          <span className="metric-label">Last Update</span>
          <span className="metric-value">{formatTime(dashboardStats.lastUpdateTime)}</span>
        </div>
      </div>
    </div>
  );

  // Sensor summary component
  const SensorSummary: React.FC = () => (
    <div className="sensor-summary">
      <h3>Sensor Summary</h3>
      <div className="summary-grid">
        {(Object.entries(dashboardStats.sensorCounts) as [SensorType, number][]).map(([type, count]) => {
          const latest = getLatestSensorValue(type);
          return (
            <div key={type} className="sensor-summary-card">
              <div className="sensor-type">{type.toUpperCase()}</div>
              <div className="sensor-count">{count.toLocaleString()}</div>
              {latest && (
                <div className="sensor-latest">
                  <span className={`alert-badge ${latest.alert_level.toLowerCase()}`}>
                    {latest.alert_level}
                  </span>
                  <span className="sensor-value">
                    {latest.value} {latest.unit}
                  </span>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );

  // Alert summary component
  const AlertSummary: React.FC = () => (
    <div className="alert-summary">
      <h3>Alert Summary</h3>
      <div className="alert-counts">
        {(Object.entries(dashboardStats.alertCounts) as [AlertLevel, number][]).map(([level, count]) => (
          <div key={level} className={`alert-count ${level.toLowerCase()}`}>
            <span className="alert-level">{level}</span>
            <span className="alert-number">{count.toLocaleString()}</span>
          </div>
        ))}
      </div>
    </div>
  );

  return (
    <div className="dashboard">
      {/* Header */}
      <div className="dashboard-header">
        <div className="header-title">
          <h1>Steel Plant Monitoring Dashboard</h1>
          <p>Real-time sensor data from Laptop 1 Kafka Producer</p>
        </div>
        <ConnectionStatus />
      </div>

      {/* Status Cards */}
      <div className="status-cards">
        <PerformanceMetrics />
        <SensorSummary />
        <AlertSummary />
      </div>

      {/* Alert Panel */}
      <AlertPanel 
        sensorData={sensorData}
        alertCounts={dashboardStats.alertCounts}
      />

      {/* Charts Section */}
      <div className="charts-section">
        <div className="charts-header">
          <h2>Real-time Sensor Data</h2>
          <div className="charts-info">
            <span>Displaying last 50 readings per sensor type</span>
            <span className={`data-status ${isConnected ? 'live' : 'offline'}`}>
              {isConnected ? 'LIVE' : 'OFFLINE'}
            </span>
          </div>
        </div>

        <div className="charts-grid">
          {/* Temperature Chart */}
          <div className="chart-container">
            <SensorChart
              title="Temperature Sensors"
              data={sensorData.temperature}
              color="#ff6b6b"
              unit="°C"
              type="temperature"
            />
          </div>

          {/* Pressure Chart */}
          <div className="chart-container">
            <SensorChart
              title="Pressure Sensors"
              data={sensorData.pressure}
              color="#4ecdc4"
              unit="Bar"
              type="pressure"
            />
          </div>

          {/* Flow Rate Chart */}
          <div className="chart-container">
            <SensorChart
              title="Flow Rate Sensors"
              data={sensorData.flow_rate}
              color="#45b7d1"
              unit="L/min"
              type="flow_rate"
            />
          </div>
        </div>
      </div>

      {/* Footer */}
      <div className="dashboard-footer">
        <div className="footer-info">
          <span>Laptop 2 Dashboard • Kafka Consumer • FastAPI WebSocket</span>
          <span>Connected to: ws://localhost:8000/ws/dashboard</span>
        </div>
      </div>
    </div>
  );
};

export default Dashboard;