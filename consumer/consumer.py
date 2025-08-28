
"""
Kafka Consumer for Steel Plant - Laptop 2
Connects to Laptop 1's Kafka server to consume sensor data
Handles 300-1000 messages per second from 3 sensor topics
Now includes WebSocket streaming for real-time web dashboard
"""
import json
import threading
import time
import random
import asyncio
import websockets
from datetime import datetime, timedelta
from collections import defaultdict, deque
from confluent_kafka import Consumer, KafkaError
from colorama import init, Fore, Style
from config import (
    CONSUMER_CONFIG, SENSOR_TOPICS, PERFORMANCE_TARGETS, 
    WEBSOCKET_CONFIG, CONSUMER_DISPLAY_CONFIG
)

# Initialize colorama for Windows terminal colors
init()

class SteelPlantConsumer:
    def __init__(self):
        self.consumer = None
        self.running = True
        self.connected = False
        
        # WebSocket connection for streaming to dashboard
        self.websocket = None
        self.websocket_connected = False
        self.websocket_thread = None
        self.message_queue = None
        self._websocket_loop = None
        self._pending_messages = []
        
        # Statistics tracking (no data storage, just stats)
        self.stats = {
            'total_messages': 0,
            'messages_per_topic': defaultdict(int),
            'alert_counts': defaultdict(int),
            'start_time': datetime.now(),
            'last_message_time': None,
            'anomaly_count': 0,
            'burst_count': 0,
            'latency_measurements': deque(maxlen=100),  # Keep small sample for latency stats only
            'websocket_messages_sent': 0,
            'websocket_errors': 0,
            'performance_counters': {
                'messages_last_minute': deque(maxlen=60),  # Per-second counters
                'peak_rate': 0,
                'avg_rate': 0
            }
        }
        
        # Current active sensors (just for counting, not storing history)
        self.active_sensors = {
            'temperature': set(),
            'pressure': set(),
            'flow_rate': set()
        }
        
        # Initialize consumer
        self._connect_to_kafka()
        
        # Initialize WebSocket streaming if enabled
        if WEBSOCKET_CONFIG['enable_streaming']:
            self._start_websocket_client()
    
    def _connect_to_kafka(self):
        """Connect to Kafka with proper error handling"""
        print(f'{Fore.YELLOW}Connecting to Laptop 1 Kafka server for steel plant monitoring...{Style.RESET_ALL}')
        
        try:
            # Create consumer
            self.consumer = Consumer(CONSUMER_CONFIG)
            
            # Subscribe to all sensor topics
            topics_list = list(SENSOR_TOPICS.values())
            self.consumer.subscribe(topics_list)
            
            self.connected = True
            print(f'{Fore.GREEN}Successfully connected to Laptop 1 Kafka server!{Style.RESET_ALL}')
            print(f'{Fore.CYAN}Subscribed to topics: {topics_list}{Style.RESET_ALL}')
            print(f'{Fore.MAGENTA}Ready to monitor {PERFORMANCE_TARGETS["target_message_rate_per_sec"]} msgs/sec from Laptop 1{Style.RESET_ALL}')
            
        except Exception as e:
            print(f'{Fore.RED}Failed to connect to Laptop 1 Kafka: {str(e)}{Style.RESET_ALL}')
            print(f'{Fore.YELLOW}Troubleshooting:{Style.RESET_ALL}')
            print(f'   1. Make sure Kafka is running on Laptop 1 (172.25.168.41)')
            print(f'   2. Check network connection between laptops')
            print(f'   3. Verify firewall settings on both laptops')
            self.connected = False
    
    def _start_websocket_client(self):
        """Start WebSocket client for streaming to dashboard"""
        def run_websocket():
            asyncio.run(self._websocket_manager())
        
        self.websocket_thread = threading.Thread(target=run_websocket, daemon=True)
        self.websocket_thread.start()
        print(f'{Fore.CYAN}WebSocket streaming enabled for dashboard{Style.RESET_ALL}')
    
    async def _websocket_manager(self):
        """Manage WebSocket connection with auto-reconnection"""
        # Store the event loop for cross-thread communication
        self._websocket_loop = asyncio.get_event_loop()
        self._pending_messages = []
        
        websocket_url = f"ws://{WEBSOCKET_CONFIG['backend_host']}:{WEBSOCKET_CONFIG['backend_port']}{WEBSOCKET_CONFIG['websocket_endpoint']}"
        
        while self.running:
            try:
                print(f'{Fore.YELLOW}Connecting to dashboard WebSocket: {websocket_url}{Style.RESET_ALL}')
                
                async with websockets.connect(websocket_url) as websocket:
                    self.websocket = websocket
                    self.websocket_connected = True
                    # Initialize the queue here where we have the event loop
                    self.message_queue = asyncio.Queue(maxsize=WEBSOCKET_CONFIG['max_queue_size'])
                    print(f'{Fore.GREEN}Connected to dashboard WebSocket!{Style.RESET_ALL}')
                    
                    # Send connection status
                    await self._send_websocket_message({
                        'type': 'connection_status',
                        'status': 'connected',
                        'timestamp': datetime.now().isoformat(),
                        'consumer_info': {
                            'kafka_connected': self.connected,
                            'topics': list(SENSOR_TOPICS.values()),
                            'target_rate': PERFORMANCE_TARGETS['target_message_rate_per_sec']
                        }
                    })
                    
                    # Handle messages and keep connection alive
                    await self._websocket_message_handler()
                    
            except websockets.exceptions.ConnectionClosed:
                print(f'{Fore.YELLOW}WebSocket connection closed, attempting to reconnect...{Style.RESET_ALL}')
                self.websocket_connected = False
                self.websocket = None
                self.message_queue = None
                
            except Exception as e:
                print(f'{Fore.RED}WebSocket connection error: {e}{Style.RESET_ALL}')
                self.websocket_connected = False
                self.websocket = None
                self.message_queue = None
                self.stats['websocket_errors'] += 1
                
            # Wait before reconnecting
            if self.running:
                await asyncio.sleep(WEBSOCKET_CONFIG['reconnect_delay'])
    
    async def _websocket_message_handler(self):
        """Handle WebSocket messages and heartbeat"""
        heartbeat_task = asyncio.create_task(self._websocket_heartbeat())
        
        try:
            while self.running and self.websocket_connected:
                # Process queued messages
                try:
                    # Get message from queue with timeout
                    message = await asyncio.wait_for(
                        self.message_queue.get(), 
                        timeout=1.0
                    )
                    await self._send_websocket_message(message)
                    
                except asyncio.TimeoutError:
                    # No messages in queue, continue
                    continue
                    
        finally:
            heartbeat_task.cancel()
    
    async def _websocket_heartbeat(self):
        """Send periodic heartbeat to keep connection alive"""
        while self.running and self.websocket_connected:
            try:
                await asyncio.sleep(WEBSOCKET_CONFIG['heartbeat_interval'])
                if self.websocket_connected:
                    await self._send_websocket_message({
                        'type': 'heartbeat',
                        'timestamp': datetime.now().isoformat(),
                        'stats_summary': {
                            'total_messages': self.stats['total_messages'],
                            'websocket_messages_sent': self.stats['websocket_messages_sent'],
                            'current_rate': len([t for t in self.stats['performance_counters']['messages_last_minute'] 
                                               if t > datetime.now() - timedelta(seconds=60)]) / 60
                        }
                    })
            except Exception as e:
                print(f'{Fore.RED}Heartbeat error: {e}{Style.RESET_ALL}')
                break
    
    async def _send_websocket_message(self, message):
        """Send message via WebSocket"""
        try:
            if self.websocket and self.websocket_connected:
                await self.websocket.send(json.dumps(message))
                self.stats['websocket_messages_sent'] += 1
                if message.get('type') == 'sensor_data':
                    print(f'{Fore.GREEN}[DEBUG] Successfully sent sensor data: {message["data"].get("measurement_type")}{Style.RESET_ALL}')
        except Exception as e:
            print(f'{Fore.RED}WebSocket send error: {e}{Style.RESET_ALL}')
            self.websocket_connected = False
            self.stats['websocket_errors'] += 1
    
    async def _process_pending_messages(self):
        """Process pending messages in the WebSocket event loop"""
        if hasattr(self, '_pending_messages') and self._pending_messages:
            messages_to_process = self._pending_messages.copy()
            self._pending_messages.clear()
            
            for message in messages_to_process:
                try:
                    if self.message_queue and self.message_queue.qsize() < WEBSOCKET_CONFIG['max_queue_size']:
                        await self.message_queue.put(message)
                        print(f'{Fore.BLUE}[DEBUG] Successfully queued message: {message["type"]}{Style.RESET_ALL}')
                except Exception as e:
                    print(f'{Fore.RED}[DEBUG] Failed to queue message: {e}{Style.RESET_ALL}')
    
    def _queue_for_websocket(self, sensor_data):
        """Queue sensor data for WebSocket streaming"""
        print(f'{Fore.CYAN}[DEBUG] Queue attempt - streaming enabled: {WEBSOCKET_CONFIG["enable_streaming"]}, connected: {self.websocket_connected}{Style.RESET_ALL}')
        
        if not WEBSOCKET_CONFIG['enable_streaming'] or not self.websocket_connected:
            print(f'{Fore.YELLOW}[DEBUG] Not streaming - enable: {WEBSOCKET_CONFIG["enable_streaming"]}, connected: {self.websocket_connected}{Style.RESET_ALL}')
            return
            
        # Apply streaming rules
        should_stream = False
        
        if WEBSOCKET_CONFIG['stream_all_data']:
            should_stream = True
        else:
            # Use sample rate
            if random.random() < WEBSOCKET_CONFIG['stream_sample_rate']:
                should_stream = True
        
        print(f'{Fore.CYAN}[DEBUG] Should stream: {should_stream}{Style.RESET_ALL}')
        
        if should_stream:
            message = {
                'type': 'sensor_data',
                'data': sensor_data,
                'timestamp': datetime.now().isoformat()
            }
            
            print(f'{Fore.GREEN}[DEBUG] Created message: {message["type"]} - {sensor_data.get("measurement_type")} - {sensor_data.get("value")}{Style.RESET_ALL}')
            
            # Add to pending messages queue
            try:
                if not hasattr(self, '_pending_messages'):
                    self._pending_messages = []
                
                self._pending_messages.append(message)
                print(f'{Fore.GREEN}[DEBUG] Added to pending messages queue. Queue size: {len(self._pending_messages)}{Style.RESET_ALL}')
                
                # Try to process pending messages if we have the event loop
                if hasattr(self, '_websocket_loop') and self._websocket_loop and not self._websocket_loop.is_closed():
                    asyncio.run_coroutine_threadsafe(
                        self._process_pending_messages(), 
                        self._websocket_loop
                    )
                else:
                    print(f'{Fore.YELLOW}[DEBUG] No websocket loop available{Style.RESET_ALL}')
                    
            except Exception as e:
                print(f'{Fore.RED}[DEBUG] Queue error: {e}{Style.RESET_ALL}')
    
    def process_message(self, message):
        """Process incoming sensor message"""
        try:
            # Parse JSON message
            sensor_data = json.loads(message.value().decode('utf-8'))
            topic = message.topic()
            
            # Calculate latency (Laptop 1 -> Laptop 2)
            received_time = datetime.now()
            try:
                sent_time = datetime.fromisoformat(sensor_data['timestamp'])
                latency_ms = (received_time - sent_time).total_seconds() * 1000
            except:
                latency_ms = 0  # Fallback if timestamp parsing fails
            
            # Store latency measurement (sampled for performance stats only)
            if len(self.stats['latency_measurements']) < 100 or self.stats['total_messages'] % 10 == 0:
                self.stats['latency_measurements'].append(latency_ms)
            
            sensor_data['latency_ms'] = round(latency_ms, 1)
            sensor_data['received_timestamp'] = received_time.isoformat()
            
            # Determine sensor type from topic
            sensor_type = None
            for key, topic_name in SENSOR_TOPICS.items():
                if topic == topic_name:
                    sensor_type = key
                    break
            
            if not sensor_type:
                return
            
            # CRITICAL FIX: Add measurement_type field for Dashboard
            sensor_data['measurement_type'] = sensor_type
            sensor_data['sensor_type'] = sensor_type  # Keep for backward compatibility
            
            # Track active sensors (for counting only, no data storage)
            sensor_id = sensor_data['sensor_id']
            self.active_sensors[sensor_type].add(sensor_id)
            
            # Cleanup old sensor IDs periodically (keep memory usage low)
            if len(self.active_sensors[sensor_type]) > 1000:
                # Keep only the most recent 800 sensor IDs
                sensor_list = list(self.active_sensors[sensor_type])
                self.active_sensors[sensor_type] = set(sensor_list[-800:])
            
            # Update statistics
            self.stats['total_messages'] += 1
            self.stats['messages_per_topic'][sensor_type] += 1
            self.stats['alert_counts'][sensor_data.get('alert_level', 'UNKNOWN')] += 1
            self.stats['last_message_time'] = received_time
            
            # Track special events
            if sensor_data.get('status') == 'ANOMALY':
                self.stats['anomaly_count'] += 1
                
            if sensor_data.get('is_burst', False):
                self.stats['burst_count'] += 1
            
            # Update performance counters
            self._update_performance_counters()
            
            # CRITICAL: Queue for WebSocket streaming (100% of data if stream_all_data is True)
            # This is where ALL data goes to the dashboard in real-time
            self._queue_for_websocket(sensor_data)
            
            # Display message in console (sampled to avoid console spam)
            if random.random() < WEBSOCKET_CONFIG['console_sample_rate']:
                self._display_sensor_message(sensor_type, sensor_data)
            
        except json.JSONDecodeError as e:
            print(f'{Fore.RED}JSON decode error: {e}{Style.RESET_ALL}')
        except Exception as e:
            print(f'{Fore.RED}Error processing message: {e}{Style.RESET_ALL}')
    
    def _update_performance_counters(self):
        """Update performance counters for real-time monitoring"""
        current_time = datetime.now()
        
        # Add to per-second counter
        self.stats['performance_counters']['messages_last_minute'].append(current_time)
        
        # Calculate current rate (messages in last 60 seconds)
        cutoff_time = current_time - timedelta(seconds=60)
        recent_messages = [t for t in self.stats['performance_counters']['messages_last_minute'] if t > cutoff_time]
        current_rate = len(recent_messages)
        
        # Update peak rate
        if current_rate > self.stats['performance_counters']['peak_rate']:
            self.stats['performance_counters']['peak_rate'] = current_rate
        
        # Calculate average rate
        total_time = (current_time - self.stats['start_time']).total_seconds()
        self.stats['performance_counters']['avg_rate'] = self.stats['total_messages'] / max(total_time, 1)
    
    def _display_sensor_message(self, sensor_type, data):
        """Display formatted sensor message (sampled)"""
        # Color coding based on alert level
        alert_colors = {
            'NORMAL': Fore.GREEN,
            'WARNING': Fore.YELLOW,
            'CRITICAL': Fore.RED
        }
        
        # Sensor type colors
        type_colors = {
            'temperature': Fore.BLUE,
            'pressure': Fore.MAGENTA,
            'flow_rate': Fore.CYAN
        }
        
        alert_level = data.get('alert_level', 'NORMAL')
        alert_color = alert_colors.get(alert_level, Fore.WHITE)
        type_color = type_colors.get(sensor_type, Fore.WHITE)
        
        # Format timestamp
        try:
            timestamp = datetime.fromisoformat(data['timestamp'])
            time_str = timestamp.strftime('%H:%M:%S.%f')[:-3]  # Include milliseconds
        except:
            time_str = datetime.now().strftime('%H:%M:%S.%f')[:-3]
        
        # Create status indicators
        status_indicator = "CRITICAL" if alert_level == "CRITICAL" else "WARNING" if alert_level == "WARNING" else "NORMAL"
        burst_indicator = "BURST" if data.get('is_burst', False) else ""
        anomaly_indicator = "ANOMALY" if data.get('status') == 'ANOMALY' else ""
        websocket_indicator = "STREAMING" if self.websocket_connected else "OFFLINE"
        
        # Latency color coding
        latency = data.get('latency_ms', 0)
        latency_color = Fore.GREEN if latency < 50 else Fore.YELLOW if latency < 100 else Fore.RED
        
        print(f'{alert_color}{status_indicator} [{time_str}] {type_color}{sensor_type.upper():<12}{Style.RESET_ALL} | '
              f'{alert_color}{data["value"]:<8} {data["unit"]:<8}{Style.RESET_ALL} | '
              f'{Fore.WHITE}{data["location"][:20]:<20}{Style.RESET_ALL} | '
              f'{alert_color}{anomaly_indicator}{burst_indicator}{alert_level:<8}{Style.RESET_ALL} | '
              f'{latency_color}{latency:.1f}ms{Style.RESET_ALL} {websocket_indicator}')
    
    def start_dashboard_thread(self):
        """Start dashboard display in separate thread"""
        def dashboard_worker():
            while self.running:
                time.sleep(CONSUMER_DISPLAY_CONFIG['console_stats_interval'])
                if self.running:
                    self._display_dashboard()
        
        dashboard_thread = threading.Thread(target=dashboard_worker, daemon=True)
        dashboard_thread.start()
    
    def _display_dashboard(self):
        """Display steel plant monitoring dashboard"""
        print(f'\n{Fore.CYAN}{"="*110}{Style.RESET_ALL}')
        print(f'{Fore.CYAN}LAPTOP 2 - STEEL PLANT MONITORING DASHBOARD (FROM LAPTOP 1){Style.RESET_ALL}')
        print(f'{Fore.CYAN}{"="*110}{Style.RESET_ALL}')
        
        # Runtime and basic stats
        runtime = datetime.now() - self.stats['start_time']
        total_messages = self.stats['total_messages']
        
        print(f'{Fore.WHITE}Runtime: {runtime} | Last Update: {self.stats["last_message_time"].strftime("%H:%M:%S") if self.stats["last_message_time"] else "N/A"}{Style.RESET_ALL}')
        print(f'{Fore.WHITE}Total Messages Processed: {total_messages:,}{Style.RESET_ALL}')
        
        # WebSocket status
        websocket_status = f'{Fore.GREEN}Connected' if self.websocket_connected else f'{Fore.RED}Disconnected'
        print(f'{Fore.WHITE}WebSocket Dashboard: {websocket_status}{Style.RESET_ALL} | Sent: {self.stats["websocket_messages_sent"]:,} | Errors: {self.stats["websocket_errors"]}')
        
        # Performance metrics
        current_rate = len([t for t in self.stats['performance_counters']['messages_last_minute'] 
                           if t > datetime.now() - timedelta(seconds=60)])
        avg_rate = self.stats['performance_counters']['avg_rate']
        peak_rate = self.stats['performance_counters']['peak_rate']
        
        print(f'\n{Fore.MAGENTA}CONSUMPTION PERFORMANCE:{Style.RESET_ALL}')
        print(f'   Current Rate: {current_rate} msgs/min ({current_rate/60:.1f} msgs/sec)')
        print(f'   Average Rate: {avg_rate:.1f} msgs/sec')
        print(f'   Peak Rate: {peak_rate} msgs/min ({peak_rate/60:.1f} msgs/sec)')
        print(f'   WebSocket Stream: {"100% (All Data)" if WEBSOCKET_CONFIG["stream_all_data"] else f"{WEBSOCKET_CONFIG["stream_sample_rate"]*100:.0f}% Sample"}')
        
        # Performance vs targets
        target_rate = PERFORMANCE_TARGETS['target_message_rate_per_sec']
        current_rate_sec = current_rate / 60
        performance_pct = (current_rate_sec / target_rate * 100) if target_rate > 0 else 0
        
        if performance_pct >= 80:
            perf_color = Fore.GREEN
            perf_status = "EXCELLENT"
        elif performance_pct >= 60:
            perf_color = Fore.YELLOW
            perf_status = "GOOD"
        else:
            perf_color = Fore.RED
            perf_status = "LOW TRAFFIC"
            
        print(f'   Target: {target_rate} msgs/sec')
        print(f'   {perf_color}Performance: {performance_pct:.1f}% - {perf_status}{Style.RESET_ALL}')
        
        # Latency statistics (Laptop 1 -> Laptop 2)
        if self.stats['latency_measurements']:
            latencies = list(self.stats['latency_measurements'])
            avg_latency = sum(latencies) / len(latencies)
            min_latency = min(latencies)
            max_latency = max(latencies)
            
            print(f'\n{Fore.MAGENTA}NETWORK LATENCY (Laptop 1 → Laptop 2):{Style.RESET_ALL}')
            print(f'   Average: {avg_latency:.1f}ms | Min: {min_latency:.1f}ms | Max: {max_latency:.1f}ms')
            print(f'   Target: <{PERFORMANCE_TARGETS["target_latency_ms"]}ms | Samples: {len(latencies)}')
        
        # Topic breakdown
        print(f'\n{Fore.YELLOW}MESSAGES BY SENSOR TYPE:{Style.RESET_ALL}')
        for sensor_type, count in self.stats['messages_per_topic'].items():
            percentage = (count / total_messages * 100) if total_messages > 0 else 0
            rate = count / max(runtime.total_seconds(), 1)
            print(f'   {sensor_type.title()}: {count:,} ({percentage:.1f}%) - {rate:.1f} msgs/sec')
        
        # Alert summary
        print(f'\n{Fore.YELLOW}ALERT SUMMARY:{Style.RESET_ALL}')
        total_alerts = sum(self.stats['alert_counts'].values())
        for alert_level, count in self.stats['alert_counts'].items():
            percentage = (count / total_alerts * 100) if total_alerts > 0 else 0
            color = Fore.RED if alert_level == 'CRITICAL' else Fore.YELLOW if alert_level == 'WARNING' else Fore.GREEN
            print(f'   {color}{alert_level}: {count:,} ({percentage:.1f}%){Style.RESET_ALL}')
        
        # Special events
        print(f'\n{Fore.YELLOW}SPECIAL EVENTS:{Style.RESET_ALL}')
        print(f'   Anomalies Detected: {self.stats["anomaly_count"]:,}')
        print(f'   Burst Events: {self.stats["burst_count"]:,}')
        
        # Active sensors summary
        print(f'\n{Fore.YELLOW}ACTIVE SENSORS:{Style.RESET_ALL}')
        for sensor_type, sensor_ids in self.active_sensors.items():
            active_count = len(sensor_ids)
            print(f'   {sensor_type.title()}: {active_count} unique sensors detected')
        
        print(f'{Fore.CYAN}{"="*110}{Style.RESET_ALL}\n')
    
    def start_consuming(self):
        """Start the main consuming loop"""
        if not self.connected:
            print(f'{Fore.RED}Cannot start consuming - not connected to Laptop 1 Kafka{Style.RESET_ALL}')
            return
        
        print(f'{Fore.GREEN}Steel Plant Monitor Started on Laptop 2!{Style.RESET_ALL}')
        print(f'{Fore.MAGENTA}Monitoring from Laptop 1: {PERFORMANCE_TARGETS["target_message_rate_per_sec"]} msgs/sec target{Style.RESET_ALL}')
        print(f'{Fore.CYAN}Connected to Laptop 1 Kafka server (172.25.168.41){Style.RESET_ALL}')
        print(f'{Fore.CYAN}WebSocket Dashboard: {"Enabled (100% Stream)" if WEBSOCKET_CONFIG["stream_all_data"] else f"Enabled ({WEBSOCKET_CONFIG["stream_sample_rate"]*100:.0f}% Sample)"}{Style.RESET_ALL}')
        print(f'{Fore.YELLOW}Press Ctrl+C to stop monitoring{Style.RESET_ALL}')
        print(f'{Fore.YELLOW}Console stats every {CONSUMER_DISPLAY_CONFIG["console_stats_interval"]} seconds{Style.RESET_ALL}')
        print(f'{Fore.YELLOW}Console displaying {WEBSOCKET_CONFIG["console_sample_rate"]*100:.0f}% sample of messages{Style.RESET_ALL}')
        print("-" * 110)
        
        # Print header for sensor data
        print(f'{Fore.WHITE}STATUS   TIME         SENSOR TYPE   VALUE     UNIT      LOCATION              ALERT     LATENCY   STREAM{Style.RESET_ALL}')
        print("-" * 110)
        
        # Start dashboard thread
        self.start_dashboard_thread()
        
        try:
            while self.running:
                # Poll for messages
                msg = self.consumer.poll(timeout=0.1)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(f'{Fore.RED}Consumer error: {msg.error()}{Style.RESET_ALL}')
                        continue
                
                # Process valid message
                self.process_message(msg)
                
        except KeyboardInterrupt:
            print(f'\n{Fore.YELLOW}Steel plant monitoring stopped by user{Style.RESET_ALL}')
        except Exception as e:
            print(f'{Fore.RED}Error during consumption: {e}{Style.RESET_ALL}')
            import traceback
            traceback.print_exc()
        finally:
            self.stop()
    
    def stop(self):
        """Stop the consumer gracefully"""
        self.running = False
        
        # Close WebSocket connection
        if self.websocket_connected:
            self.websocket_connected = False
            print(f'{Fore.YELLOW}Closing WebSocket connection...{Style.RESET_ALL}')
        
        if self.consumer and self.connected:
            try:
                print(f'{Fore.YELLOW}Closing connection to Laptop 1...{Style.RESET_ALL}')
                self.consumer.close()
                
                # Display final report
                print(f'\n{Fore.GREEN}FINAL MONITORING REPORT:{Style.RESET_ALL}')
                self._display_dashboard()
                
                # Additional final statistics
                runtime = datetime.now() - self.stats['start_time']
                total_messages = self.stats['total_messages']
                avg_rate = total_messages / max(runtime.total_seconds(), 1)
                
                print(f'{Fore.GREEN}FINAL STATISTICS:{Style.RESET_ALL}')
                print(f'   Total Runtime: {runtime}')
                print(f'   Total Messages: {total_messages:,}')
                print(f'   Average Rate: {avg_rate:.2f} msgs/sec')
                print(f'   Peak Rate: {self.stats["performance_counters"]["peak_rate"]/60:.2f} msgs/sec')
                print(f'   WebSocket Messages Sent: {self.stats["websocket_messages_sent"]:,}')
                print(f'   WebSocket Errors: {self.stats["websocket_errors"]}')
                
                # Data volume estimate
                avg_msg_size = 415
                total_data_mb = (total_messages * avg_msg_size) / (1024 * 1024)
                print(f'   Estimated Data Processed: {total_data_mb:.1f} MB')
                
                print(f'{Fore.GREEN}Laptop 2 monitoring stopped successfully{Style.RESET_ALL}')
                
            except Exception as e:
                print(f'{Fore.RED}Error during shutdown: {e}{Style.RESET_ALL}')
        
        self.connected = False

def main():
    """Main function to start the steel plant consumer on Laptop 2"""
    print(f'{Fore.MAGENTA}Steel Plant Consumer Starting on Laptop 2...{Style.RESET_ALL}')
    print(f'{Fore.MAGENTA}Connecting to Laptop 1 Kafka server (172.25.168.41){Style.RESET_ALL}')
    print(f'{Fore.MAGENTA}Ready to monitor steel plant sensor data{Style.RESET_ALL}')
    print(f'{Fore.MAGENTA}WebSocket streaming enabled for web dashboard{Style.RESET_ALL}')
    
    try:
        # Create and start consumer
        consumer = SteelPlantConsumer()
        consumer.start_consuming()
        
    except KeyboardInterrupt:
        print(f'\n{Fore.YELLOW}Application interrupted{Style.RESET_ALL}')
    except Exception as e:
        print(f'{Fore.RED}Application error: {e}{Style.RESET_ALL}')
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()