import React from 'react';
import type { SensorChartProps } from '../types/sensor';

const SensorChart: React.FC<SensorChartProps> = ({
  title,
  data,
  color,
  unit,
  type,
  height = 300
}) => {
  // Get latest sensor reading
  const latestReading = data.length > 0 ? data[data.length - 1] : null;

  // Calculate statistics
  const stats = React.useMemo(() => {
    if (data.length === 0) return null;

    const values = data.map(d => d.value);
    const min = Math.min(...values);
    const max = Math.max(...values);
    const avg = values.reduce((sum, val) => sum + val, 0) / values.length;
    
    const criticalCount = data.filter(d => d.alert_level === 'CRITICAL').length;
    const warningCount = data.filter(d => d.alert_level === 'WARNING').length;
    const anomalyCount = data.filter(d => d.status === 'ANOMALY').length;

    return {
      min: min.toFixed(2),
      max: max.toFixed(2),
      avg: avg.toFixed(2),
      criticalCount,
      warningCount,
      anomalyCount,
      dataPoints: data.length
    };
  }, [data]);

  return (
    <div className="sensor-chart">
      {/* Chart Header */}
      <div className="chart-header">
        <div className="chart-title">
          <h3>{title}</h3>
          {latestReading && (
            <div className="latest-reading">
              <span className={`latest-value ${latestReading.alert_level.toLowerCase()}`}>
                {latestReading.value.toFixed(2)} {unit}
              </span>
              <span className="latest-time">
                {new Date(latestReading.timestamp).toLocaleTimeString()}
              </span>
            </div>
          )}
        </div>
        
        <div className="chart-status">
          <div className="status-indicators">
            {data.length === 0 ? (
              <span className="no-data">No Data</span>
            ) : (
              <>
                <span className={`status-dot ${latestReading?.alert_level.toLowerCase()}`}></span>
                <span className="data-count">{data.length} points</span>
              </>
            )}
          </div>
        </div>
      </div>

      {/* Chart Container - Simple visualization */}
      <div className="chart-container" style={{ height: `${height}px` }}>
        {data.length > 0 ? (
          <div className="simple-chart">
            <div className="chart-area">
              {/* Simple line chart representation */}
              <svg width="100%" height="80%" viewBox="0 0 500 200" className="chart-svg">
                <defs>
                  <linearGradient id={`gradient-${type}`} x1="0%" y1="0%" x2="0%" y2="100%">
                    <stop offset="0%" stopColor={color} stopOpacity={0.3} />
                    <stop offset="100%" stopColor={color} stopOpacity={0.1} />
                  </linearGradient>
                </defs>
                
                {/* Generate simple path from data */}
                {data.length > 1 && (() => {
                  const values = data.map(d => d.value);
                  const minVal = Math.min(...values);
                  const maxVal = Math.max(...values);
                  const range = maxVal - minVal || 1;
                  
                  const points = data.map((d, i) => {
                    const x = (i / (data.length - 1)) * 480 + 10;
                    const y = 180 - ((d.value - minVal) / range) * 160;
                    return `${x},${y}`;
                  }).join(' ');
                  
                  const pathData = `M ${points.split(' ').map(p => p).join(' L ')}`;
                  
                  return (
                    <>
                      {/* Fill area */}
                      <path
                        d={`${pathData} L 490,180 L 10,180 Z`}
                        fill={`url(#gradient-${type})`}
                      />
                      {/* Line */}
                      <path
                        d={pathData}
                        stroke={color}
                        strokeWidth="2"
                        fill="none"
                      />
                      {/* Data points */}
                      {data.map((d, i) => {
                        const x = (i / (data.length - 1)) * 480 + 10;
                        const y = 180 - ((d.value - minVal) / range) * 160;
                        const pointColor = d.alert_level === 'CRITICAL' ? '#ff4444' : 
                                         d.alert_level === 'WARNING' ? '#ffaa00' : color;
                        return (
                          <circle
                            key={i}
                            cx={x}
                            cy={y}
                            r={d.alert_level !== 'NORMAL' ? 4 : 2}
                            fill={pointColor}
                            stroke="#fff"
                            strokeWidth="1"
                          />
                        );
                      })}
                    </>
                  );
                })()}
                
                {/* Y-axis labels */}
                <text x="5" y="20" fontSize="10" fill="#666">
                  {stats ? `${stats.max} ${unit}` : ''}
                </text>
                <text x="5" y="190" fontSize="10" fill="#666">
                  {stats ? `${stats.min} ${unit}` : ''}
                </text>
              </svg>
              
              {/* Time labels */}
              <div className="time-labels">
                {data.length > 0 && (
                  <>
                    <span className="time-start">
                      {new Date(data[0].timestamp).toLocaleTimeString()}
                    </span>
                    <span className="time-end">
                      {new Date(data[data.length - 1].timestamp).toLocaleTimeString()}
                    </span>
                  </>
                )}
              </div>
            </div>
          </div>
        ) : (
          <div className="chart-no-data">
            <div className="no-data-message">
              <h4>No Data Available</h4>
              <p>Waiting for sensor data from {type} sensors...</p>
              <div className="loading-spinner"></div>
            </div>
          </div>
        )}
      </div>

      {/* Chart Statistics */}
      {stats && (
        <div className="chart-stats">
          <div className="stats-grid">
            <div className="stat-item">
              <span className="stat-label">Min</span>
              <span className="stat-value">{stats.min} {unit}</span>
            </div>
            <div className="stat-item">
              <span className="stat-label">Avg</span>
              <span className="stat-value">{stats.avg} {unit}</span>
            </div>
            <div className="stat-item">
              <span className="stat-label">Max</span>
              <span className="stat-value">{stats.max} {unit}</span>
            </div>
            <div className="stat-item">
              <span className="stat-label">Points</span>
              <span className="stat-value">{stats.dataPoints}</span>
            </div>
          </div>
          
          {(stats.criticalCount > 0 || stats.warningCount > 0 || stats.anomalyCount > 0) && (
            <div className="alert-stats">
              {stats.criticalCount > 0 && (
                <span className="alert-stat critical">
                  🔴 {stats.criticalCount} Critical
                </span>
              )}
              {stats.warningCount > 0 && (
                <span className="alert-stat warning">
                  🟡 {stats.warningCount} Warning
                </span>
              )}
              {stats.anomalyCount > 0 && (
                <span className="alert-stat anomaly">
                  ⚠️ {stats.anomalyCount} Anomalies
                </span>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
};

export default SensorChart;