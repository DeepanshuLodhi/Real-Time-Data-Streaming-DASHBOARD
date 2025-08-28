"""
Config. Laptop 2 Consumer 
"""

# Kafka server
LAPTOP_1_IP = "172.25.168.41"

# Base Kafka Configuration
KAFKA_BASE_CONFIG = {
    'bootstrap.servers': f'{LAPTOP_1_IP}:9092',
    'client.id': 'steel-plant-consumer-laptop2',
}

CONSUMER_CONFIG = {
    'bootstrap.servers': f'{LAPTOP_1_IP}:9092',
    'client.id': 'steel-plant-consumer-laptop2-production',
    'group.id': 'steel-plant-monitoring-laptop2-production',  # Unique group for Laptop 2
    'auto.offset.reset': 'latest',      # Start from latest messages
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000,    # Commit every 5 seconds
    # Network and session settings
    'session.timeout.ms': 30000,        # 30 seconds session timeout
    'heartbeat.interval.ms': 3000,      # 3 seconds heartbeat
    'metadata.max.age.ms': 30000,       # Refresh metadata every 30 seconds
    'socket.timeout.ms': 10000,         # 10 seconds socket timeout
    'connections.max.idle.ms': 300000,  # 5 minutes connection idle
    'socket.keepalive.enable': True,    # Enable TCP keepalive
    # High-throughput consumer settings
    'fetch.min.bytes': 1024,            # Larger fetch sizes for throughput
    'fetch.wait.max.ms': 10,            # Allow small batching for efficiency
    'max.poll.interval.ms': 300000,     # 5 minutes max poll interval
    'fetch.max.bytes': 52428800,        # 50MB max fetch size
    'max.partition.fetch.bytes': 1048576, # 1MB per partition
    # Connection stability
    'reconnect.backoff.ms': 100,        # Quick reconnection attempts
    'reconnect.backoff.max.ms': 32000,  # Max reconnection backoff
}

# Three Sensor Topics Configuration - SAME AS LAPTOP 1
SENSOR_TOPICS = {
    'temperature': 'steel-plant-temperature-sensors',
    'pressure': 'steel-plant-pressure-sensors', 
    'flow_rate': 'steel-plant-flow-sensors'
}

# NEW: WebSocket Configuration for Dashboard Streaming
WEBSOCKET_CONFIG = {
    'backend_host': 'localhost',        # FastAPI backend host
    'backend_port': 8000,               # FastAPI backend port
    'websocket_endpoint': '/ws',        # WebSocket endpoint path
    'reconnect_attempts': 5,            # Max reconnection attempts
    'reconnect_delay': 3,               # Seconds between reconnection attempts
    'heartbeat_interval': 30,           # Send heartbeat every 30 seconds
    'max_queue_size': 1000,             # Max queued messages for streaming
    'stream_sample_rate': 1.0,          # Stream 100% of messages to web dashboard
    'enable_streaming': True,           # Enable/disable WebSocket streaming
    'stream_all_data': True,            # Stream every message to dashboard
    'batch_size': 1,                    # Send messages individually for real-time
    'batch_interval': 0.0,              # Send immediately
    'real_time_mode': True,             # Enable immediate streaming
    'console_sample_rate': 0.02,        # Keep console at 2% to avoid spam
}

# PRODUCTION STEEL PLANT AREAS - SAME AS LAPTOP 1
STEEL_PLANT_LOCATIONS = [
    # Blast Furnaces
    'BLAST_FURNACE_1_TOP', 'BLAST_FURNACE_1_MIDDLE', 'BLAST_FURNACE_1_BOTTOM',
    'BLAST_FURNACE_2_TOP', 'BLAST_FURNACE_2_MIDDLE', 'BLAST_FURNACE_2_BOTTOM',
    'BLAST_FURNACE_3_TOP', 'BLAST_FURNACE_3_MIDDLE', 'BLAST_FURNACE_3_BOTTOM',
    # Steel Making
    'STEEL_MAKING_SHOP_1_FURNACE_1', 'STEEL_MAKING_SHOP_1_FURNACE_2', 'STEEL_MAKING_SHOP_1_FURNACE_3',
    'STEEL_MAKING_SHOP_2_FURNACE_1', 'STEEL_MAKING_SHOP_2_FURNACE_2', 'STEEL_MAKING_SHOP_2_FURNACE_3',
    'LADLE_STATION_1', 'LADLE_STATION_2', 'LADLE_STATION_3', 'LADLE_STATION_4',
    # Rolling Mills
    'HOT_ROLLING_MILL_STAND_1', 'HOT_ROLLING_MILL_STAND_2', 'HOT_ROLLING_MILL_STAND_3',
    'HOT_ROLLING_MILL_STAND_4', 'HOT_ROLLING_MILL_STAND_5', 'HOT_ROLLING_MILL_STAND_6',
    'COLD_ROLLING_MILL_STAND_1', 'COLD_ROLLING_MILL_STAND_2', 'COLD_ROLLING_MILL_STAND_3',
    'COLD_ROLLING_MILL_STAND_4', 'COLD_ROLLING_MILL_STAND_5',
]

# Consumer Display Settings
CONSUMER_DISPLAY_CONFIG = {
    'dashboard_update_interval': 0,         # 0 = Update dashboard immediately (real-time streaming)
    'max_stored_readings': 1000,           # Keep last 1000 readings per sensor type
    'enable_real_time_display': True,      # Show messages as they arrive
    'show_detailed_alerts': True,          # Show detailed alert information
    'enable_statistics_tracking': True,    # Track and display statistics
    'poll_timeout_ms': 100,                # Poll every 100ms for high throughput
    'sample_display_rate': 0.02,           # Display only 2% of messages in console
    'enable_performance_dashboard': True,   # Enable performance dashboard
    'memory_optimization': True,           # Enable memory optimizations for high volume
    'console_stats_interval': 15,          # Console stats every 15 seconds (separate from web dashboard)
}

# PRODUCTION PERFORMANCE TARGETS - SAME AS LAPTOP 1
PERFORMANCE_TARGETS = {
    'target_message_rate_per_sec': 300,    # TARGET: 300 msgs/sec
    'burst_message_rate_per_sec': 900,     # BURST: 900 msgs/sec during peaks
    'data_rate_kb_per_sec_min': 150,       # Minimum: 150 KB/sec
    'data_rate_kb_per_sec_max': 450,       # Maximum: 450 KB/sec
    'message_size_bytes_avg': 512,         # Average message size
    'max_processing_time_ms': 5,           # Max processing time per message
    'target_uptime_percent': 99.9,         # Target system uptime
    'max_latency_ms': 100,                 # Maximum acceptable latency
    'target_latency_ms': 50                # Target latency
}

# PRODUCTION ALERT THRESHOLDS - SAME AS LAPTOP 1
ALERT_THRESHOLDS = {
    'temperature': {
        'critical_high': 1750,  # Celsius
        'warning_high': 1650,   # Celsius
        'warning_low': 10,      # Celsius
        'critical_low': -10     # Celsius
    },
    'pressure': {
        'critical_high': 240.0, # Bar
        'warning_high': 220.0,  # Bar
        'warning_low': 0.5,     # Bar
        'critical_low': 0.1     # Bar
    },
    'flow_rate': {
        'critical_high': 48000, # L/min
        'warning_high': 45000,  # L/min
        'warning_low': 10,      # L/min
        'critical_low': 1       # L/min
    }
}

# Steel Plant Context - SAME AS LAPTOP 1
STEEL_GRADES = [
    '304L', '316L', '410', '430', '201', '316Ti', '321', '347', '904L', '2205',
    'A36', 'A572', 'A588', 'A992', 'Q235', 'Q345', 'S355', 'S275', 'ST37', 'ST52'
]

SHIFT_TYPES = ['DAY_SHIFT', 'NIGHT_SHIFT', 'MAINTENANCE_SHIFT', 'EMERGENCY_SHIFT']

OPERATOR_NAMES = [
    'John_Smith', 'Maria_Rodriguez', 'Ahmed_Hassan', 'Li_Wei', 'Sarah_Johnson',
    'David_Brown', 'Anna_Kowalski', 'Carlos_Silva', 'Priya_Patel', 'Hans_Mueller',
    'Yuki_Tanaka', 'Isabella_Rossi', 'Mohamed_Al_Rashid', 'Elena_Volkov', 'Raj_Kumar',
    'Sophie_Dubois', 'Chen_Ming', 'Roberto_Santos', 'Fatima_Al_Zahra', 'Viktor_Petrov'
]