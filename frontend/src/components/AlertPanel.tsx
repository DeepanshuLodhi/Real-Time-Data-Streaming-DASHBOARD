import React, { useState, useEffect, useMemo } from 'react';

// Define types locally if import is failing
interface SensorData {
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
  operator?: string;
  shift?: string;
  equipment_id?: string;
  steel_grade?: string;
  production_line?: string;
}

interface AlertData {
  sensor: SensorData;
  severity: 'WARNING' | 'CRITICAL';
  timestamp: Date;
  acknowledged: boolean;
}

interface AlertPanelProps {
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

const AlertPanel: React.FC<AlertPanelProps> = ({ sensorData, alertCounts }) => {
  const [activeAlerts, setActiveAlerts] = useState<AlertData[]>([]);
  const [showOnlyCritical, setShowOnlyCritical] = useState(false);
  const [alertHistory, setAlertHistory] = useState<AlertData[]>([]);

  // Process sensor data to extract active alerts
  const processAlerts = useMemo(() => {
    const alerts: AlertData[] = [];

    // Process all sensor types with proper typing
    Object.entries(sensorData).forEach(([, sensors]) => {
      (sensors as SensorData[]).forEach((sensor: SensorData) => {
        if (sensor.alert_level === 'WARNING' || sensor.alert_level === 'CRITICAL') {
          const alert: AlertData = {
            sensor,
            severity: sensor.alert_level,
            timestamp: new Date(sensor.timestamp),
            acknowledged: false
          };
          alerts.push(alert);
        }
      });
    });

    // Sort by severity (Critical first) then by timestamp (newest first)
    alerts.sort((a, b) => {
      if (a.severity !== b.severity) {
        return a.severity === 'CRITICAL' ? -1 : 1;
      }
      return b.timestamp.getTime() - a.timestamp.getTime();
    });

    return alerts;
  }, [sensorData]);

  // Update active alerts
  useEffect(() => {
    setActiveAlerts(processAlerts);
    
    // Add new alerts to history (keep last 100)
    const newAlerts = processAlerts.filter(alert => 
      !alertHistory.some(histAlert => 
        histAlert.sensor.sensor_id === alert.sensor.sensor_id &&
        histAlert.timestamp.getTime() === alert.timestamp.getTime()
      )
    );

    if (newAlerts.length > 0) {
      setAlertHistory(prev => [...newAlerts, ...prev].slice(0, 100));
    }
  }, [processAlerts, alertHistory]);

  // Filter alerts based on user preference
  const filteredAlerts = useMemo(() => {
    return showOnlyCritical 
      ? activeAlerts.filter(alert => alert.severity === 'CRITICAL')
      : activeAlerts;
  }, [activeAlerts, showOnlyCritical]);

  // Get alert icon
  const getAlertIcon = (severity: string): string => {
    switch (severity) {
      case 'CRITICAL': return 'CRITICAL';
      case 'WARNING': return 'WARNING';
      default: return 'INFO';
    }
  };

  // Get time ago string
  const getTimeAgo = (date: Date): string => {
    const now = new Date();
    const diffMs = now.getTime() - date.getTime();
    const diffSecs = Math.floor(diffMs / 1000);
    const diffMins = Math.floor(diffSecs / 60);
    const diffHours = Math.floor(diffMins / 60);

    if (diffSecs < 60) return `${diffSecs}s ago`;
    if (diffMins < 60) return `${diffMins}m ago`;
    if (diffHours < 24) return `${diffHours}h ago`;
    return date.toLocaleDateString();
  };

  // Acknowledge alert
  const acknowledgeAlert = (alertIndex: number) => {
    setActiveAlerts(prev => 
      prev.map((alert, index) => 
        index === alertIndex 
          ? { ...alert, acknowledged: true }
          : alert
      )
    );
  };

  // Get sensor location short name
  const getLocationShort = (location: string): string => {
    return location.replace(/_/g, ' ').substring(0, 20);
  };

  // Get most critical alert level
  const getMostCriticalLevel = (): 'NORMAL' | 'WARNING' | 'CRITICAL' => {
    if (activeAlerts.some(alert => alert.severity === 'CRITICAL')) return 'CRITICAL';
    if (activeAlerts.some(alert => alert.severity === 'WARNING')) return 'WARNING';
    return 'NORMAL';
  };

  const criticalLevel = getMostCriticalLevel();

  return (
    <div className="alert-panel">
      {/* Alert Panel Header */}
      <div className="alert-header">
        <div className="alert-title">
          <h2>Alert Center</h2>
          <div className="alert-summary">
            <span className={`overall-status ${criticalLevel.toLowerCase()}`}>
              {getAlertIcon(criticalLevel)} {criticalLevel}
            </span>
            <span className="alert-count">
              {activeAlerts.length} Active Alert{activeAlerts.length !== 1 ? 's' : ''}
            </span>
          </div>
        </div>

        <div className="alert-controls">
          <button 
            className={`filter-btn ${showOnlyCritical ? 'active' : ''}`}
            onClick={() => setShowOnlyCritical(!showOnlyCritical)}
            style={{
              padding: '8px 16px',
              backgroundColor: showOnlyCritical ? '#ff4444' : '#666',
              color: 'white',
              border: 'none',
              borderRadius: '4px',
              cursor: 'pointer'
            }}
          >
            {showOnlyCritical ? 'Show All' : 'Critical Only'}
          </button>
        </div>
      </div>

      {/* Alert Counts */}
      <div className="alert-counts" style={{ display: 'flex', gap: '16px', margin: '16px 0' }}>
        <div className="count-item critical" style={{ 
          display: 'flex', 
          alignItems: 'center', 
          gap: '8px',
          padding: '8px 16px',
          backgroundColor: '#ffebee',
          borderRadius: '8px'
        }}>
          <span className="count-icon" style={{ color: '#f44336' }}>CRIT</span>
          <span className="count-label">Critical</span>
          <span className="count-number" style={{ fontWeight: 'bold' }}>{alertCounts.CRITICAL}</span>
        </div>
        <div className="count-item warning" style={{ 
          display: 'flex', 
          alignItems: 'center', 
          gap: '8px',
          padding: '8px 16px',
          backgroundColor: '#fff3e0',
          borderRadius: '8px'
        }}>
          <span className="count-icon" style={{ color: '#ff9800' }}>WARN</span>
          <span className="count-label">Warning</span>
          <span className="count-number" style={{ fontWeight: 'bold' }}>{alertCounts.WARNING}</span>
        </div>
        <div className="count-item normal" style={{ 
          display: 'flex', 
          alignItems: 'center', 
          gap: '8px',
          padding: '8px 16px',
          backgroundColor: '#e8f5e8',
          borderRadius: '8px'
        }}>
          <span className="count-icon" style={{ color: '#4caf50' }}>NORM</span>
          <span className="count-label">Normal</span>
          <span className="count-number" style={{ fontWeight: 'bold' }}>{alertCounts.NORMAL}</span>
        </div>
      </div>

      {/* Active Alerts List */}
      <div className="alerts-container" style={{ maxHeight: '400px', overflowY: 'auto' }}>
        {filteredAlerts.length === 0 ? (
          <div className="no-alerts" style={{ 
            textAlign: 'center', 
            padding: '40px',
            backgroundColor: '#f5f5f5',
            borderRadius: '8px'
          }}>
            <div className="no-alerts-message">
              <span className="no-alerts-icon" style={{ fontSize: '48px' }}>✅</span>
              <h3>No Active Alerts</h3>
              <p>All systems are operating normally</p>
            </div>
          </div>
        ) : (
          <div className="alerts-list">
            {filteredAlerts.map((alert, index) => (
              <div 
                key={`${alert.sensor.sensor_id}-${alert.timestamp.getTime()}`}
                className={`alert-item ${alert.severity.toLowerCase()} ${alert.acknowledged ? 'acknowledged' : ''}`}
                style={{
                  border: `2px solid ${alert.severity === 'CRITICAL' ? '#f44336' : '#ff9800'}`,
                  borderRadius: '8px',
                  padding: '16px',
                  margin: '8px 0',
                  backgroundColor: alert.acknowledged ? '#f5f5f5' : 'white'
                }}
              >
                <div className="alert-main" style={{ display: 'flex', alignItems: 'flex-start', gap: '12px' }}>
                  <div className="alert-icon" style={{ 
                    minWidth: '60px',
                    textAlign: 'center',
                    fontWeight: 'bold',
                    color: alert.severity === 'CRITICAL' ? '#f44336' : '#ff9800'
                  }}>
                    {getAlertIcon(alert.severity)}
                  </div>
                  
                  <div className="alert-content" style={{ flex: 1 }}>
                    <div className="alert-title-line" style={{ 
                      display: 'flex', 
                      justifyContent: 'space-between', 
                      alignItems: 'center',
                      marginBottom: '8px'
                    }}>
                      <span className="alert-sensor-type" style={{ fontWeight: 'bold' }}>
                        {(alert.sensor.sensor_type || alert.sensor.measurement_type || 'unknown').replace(/_/g, ' ')}
                      </span>
                      <span className="alert-severity" style={{ 
                        color: alert.severity === 'CRITICAL' ? '#f44336' : '#ff9800',
                        fontWeight: 'bold'
                      }}>
                        {alert.severity}
                      </span>
                      <span className="alert-time" style={{ color: '#666', fontSize: '0.9em' }}>
                        {getTimeAgo(alert.timestamp)}
                      </span>
                    </div>
                    
                    <div className="alert-details" style={{ 
                      display: 'grid', 
                      gridTemplateColumns: 'repeat(auto-fit, minmax(200px, 1fr))',
                      gap: '8px',
                      marginBottom: '8px'
                    }}>
                      <span className="alert-location">
                        Location: {getLocationShort(alert.sensor.location)}
                      </span>
                      <span className="alert-value">
                        Value: {alert.sensor.value} {alert.sensor.unit}
                      </span>
                      {alert.sensor.operator && (
                        <span className="alert-operator">
                          Operator: {alert.sensor.operator.replace(/_/g, ' ')}
                        </span>
                      )}
                    </div>

                    <div className="alert-metadata" style={{ 
                      fontSize: '0.9em', 
                      color: '#666',
                      display: 'flex',
                      flexWrap: 'wrap',
                      gap: '12px'
                    }}>
                      <span className="sensor-id">ID: {alert.sensor.sensor_id}</span>
                      {alert.sensor.production_line && (
                        <span className="production-line">Line: {alert.sensor.production_line}</span>
                      )}
                      {alert.sensor.steel_grade && (
                        <span className="steel-grade">Grade: {alert.sensor.steel_grade}</span>
                      )}
                      {alert.sensor.is_burst && (
                        <span className="burst-indicator" style={{ color: '#f44336' }}>BURST</span>
                      )}
                      {alert.sensor.status === 'ANOMALY' && (
                        <span className="anomaly-indicator" style={{ color: '#ff9800' }}>ANOMALY</span>
                      )}
                    </div>
                  </div>

                  <div className="alert-actions">
                    {!alert.acknowledged && (
                      <button 
                        className="acknowledge-btn"
                        onClick={() => acknowledgeAlert(index)}
                        title="Acknowledge Alert"
                        style={{
                          padding: '6px 12px',
                          backgroundColor: '#4caf50',
                          color: 'white',
                          border: 'none',
                          borderRadius: '4px',
                          cursor: 'pointer'
                        }}
                      >
                        ACK
                      </button>
                    )}
                    {alert.acknowledged && (
                      <span className="acknowledged-badge" title="Acknowledged" style={{ 
                        color: '#4caf50',
                        fontWeight: 'bold'
                      }}>
                        ACKED
                      </span>
                    )}
                  </div>
                </div>

                {alert.sensor.latency_ms && (
                  <div className="alert-latency" style={{ 
                    marginTop: '8px',
                    fontSize: '0.8em',
                    color: '#666'
                  }}>
                    Network latency: {alert.sensor.latency_ms.toFixed(1)}ms
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
      </div>

      {/* Alert Statistics */}
      <div className="alert-stats" style={{ marginTop: '20px' }}>
        <div className="stats-header">
          <h3>Alert Statistics</h3>
        </div>
        <div className="stats-grid" style={{ 
          display: 'grid', 
          gridTemplateColumns: 'repeat(auto-fit, minmax(120px, 1fr))',
          gap: '12px',
          marginTop: '12px'
        }}>
          <div className="stat-item" style={{ 
            textAlign: 'center',
            padding: '12px',
            backgroundColor: '#f5f5f5',
            borderRadius: '8px'
          }}>
            <span className="stat-label" style={{ display: 'block', fontSize: '0.9em', color: '#666' }}>
              Active Alerts
            </span>
            <span className="stat-value" style={{ display: 'block', fontSize: '1.5em', fontWeight: 'bold' }}>
              {activeAlerts.length}
            </span>
          </div>
          <div className="stat-item" style={{ 
            textAlign: 'center',
            padding: '12px',
            backgroundColor: '#f5f5f5',
            borderRadius: '8px'
          }}>
            <span className="stat-label" style={{ display: 'block', fontSize: '0.9em', color: '#666' }}>
              Acknowledged
            </span>
            <span className="stat-value" style={{ display: 'block', fontSize: '1.5em', fontWeight: 'bold' }}>
              {activeAlerts.filter(a => a.acknowledged).length}
            </span>
          </div>
          <div className="stat-item" style={{ 
            textAlign: 'center',
            padding: '12px',
            backgroundColor: '#f5f5f5',
            borderRadius: '8px'
          }}>
            <span className="stat-label" style={{ display: 'block', fontSize: '0.9em', color: '#666' }}>
              Unacknowledged
            </span>
            <span className="stat-value" style={{ display: 'block', fontSize: '1.5em', fontWeight: 'bold' }}>
              {activeAlerts.filter(a => !a.acknowledged).length}
            </span>
          </div>
          <div className="stat-item" style={{ 
            textAlign: 'center',
            padding: '12px',
            backgroundColor: '#f5f5f5',
            borderRadius: '8px'
          }}>
            <span className="stat-label" style={{ display: 'block', fontSize: '0.9em', color: '#666' }}>
              History Count
            </span>
            <span className="stat-value" style={{ display: 'block', fontSize: '1.5em', fontWeight: 'bold' }}>
              {alertHistory.length}
            </span>
          </div>
        </div>
      </div>
    </div>
  );
};

export default AlertPanel;