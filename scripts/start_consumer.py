#!/usr/bin/env python3
"""
Consumer Startup Script for Steel Plant Dashboard
Starts the Kafka consumer on Laptop 2 with WebSocket streaming
Connects to Laptop 1 Kafka and streams data to local backend
"""
import os
import sys
import subprocess
import signal
import time
import socket
import requests
from pathlib import Path
from colorama import init, Fore, Style

# Initialize colorama for colored output
init()

def print_banner():
    """Print startup banner"""
    print(f"\n{Fore.CYAN}{'='*80}{Style.RESET_ALL}")
    print(f"{Fore.CYAN}🏭 STEEL PLANT DASHBOARD - KAFKA CONSUMER{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*80}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📡 Connects to Laptop 1 Kafka: 172.22.44.41:9092{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}🌐 Streams to Backend: ws://localhost:8000/ws{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📊 Real-time Dashboard Data: 300-900 msgs/sec{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*80}{Style.RESET_ALL}\n")

def check_dependencies():
    """Check if required packages are installed"""
    print(f"{Fore.YELLOW}🔍 Checking consumer dependencies...{Style.RESET_ALL}")
    
    required_packages = ["confluent_kafka", "colorama", "websockets"]
    missing_packages = []
    
    for package in required_packages:
        try:
            if package == "confluent_kafka":
                from confluent_kafka import Consumer
            else:
                __import__(package)
            print(f"{Fore.GREEN}✅ {package} - OK{Style.RESET_ALL}")
        except ImportError:
            print(f"{Fore.RED}❌ {package} - MISSING{Style.RESET_ALL}")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n{Fore.RED}❌ Missing dependencies: {', '.join(missing_packages)}{Style.RESET_ALL}")
        print(f"{Fore.YELLOW}💡 Install with: pip install -r consumer/requirements.txt{Style.RESET_ALL}")
        return False
    
    print(f"{Fore.GREEN}✅ All dependencies satisfied{Style.RESET_ALL}\n")
    return True

def check_consumer_files():
    """Check if consumer files exist"""
    print(f"{Fore.YELLOW}📁 Checking consumer files...{Style.RESET_ALL}")
    
    # Get project root directory
    script_dir = Path(__file__).parent
    project_root = script_dir.parent
    consumer_dir = project_root / "consumer"
    
    required_files = [
        consumer_dir / "config.py",
        consumer_dir / "consumer.py",
        consumer_dir / "requirements.txt"
    ]
    
    missing_files = []
    
    for file_path in required_files:
        if file_path.exists():
            print(f"{Fore.GREEN}✅ {file_path.name} - Found{Style.RESET_ALL}")
        else:
            print(f"{Fore.RED}❌ {file_path.name} - MISSING{Style.RESET_ALL}")
            missing_files.append(str(file_path))
    
    if missing_files:
        print(f"\n{Fore.RED}❌ Missing files: {missing_files}{Style.RESET_ALL}")
        return False, None
    
    print(f"{Fore.GREEN}✅ All consumer files found{Style.RESET_ALL}\n")
    return True, consumer_dir

def check_kafka_connection(host="172.22.44.41", port=9092, timeout=5):
    """Check if Kafka server on Laptop 1 is reachable"""
    print(f"{Fore.YELLOW}🔌 Checking Kafka connection to Laptop 1 ({host}:{port})...{Style.RESET_ALL}")
    
    try:
        # Create socket connection to test connectivity
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        result = sock.connect_ex((host, port))
        sock.close()
        
        if result == 0:
            print(f"{Fore.GREEN}✅ Kafka server reachable on {host}:{port}{Style.RESET_ALL}")
            return True
        else:
            print(f"{Fore.RED}❌ Cannot connect to Kafka server on {host}:{port}{Style.RESET_ALL}")
            return False
            
    except Exception as e:
        print(f"{Fore.RED}❌ Error checking Kafka connection: {e}{Style.RESET_ALL}")
        return False

def check_backend_connection(url="http://localhost:8000", timeout=3):
    """Check if local backend server is running"""
    print(f"{Fore.YELLOW}🌐 Checking backend server connection ({url})...{Style.RESET_ALL}")
    
    try:
        response = requests.get(f"{url}/docs", timeout=timeout)
        if response.status_code == 200:
            print(f"{Fore.GREEN}✅ Backend server is running on {url}{Style.RESET_ALL}")
            return True
        else:
            print(f"{Fore.YELLOW}⚠️ Backend server responded with status: {response.status_code}{Style.RESET_ALL}")
            return False
            
    except requests.exceptions.ConnectionError:
        print(f"{Fore.RED}❌ Backend server is not running on {url}{Style.RESET_ALL}")
        return False
    except requests.exceptions.Timeout:
        print(f"{Fore.YELLOW}⚠️ Backend server connection timeout{Style.RESET_ALL}")
        return False
    except Exception as e:
        print(f"{Fore.RED}❌ Error checking backend connection: {e}{Style.RESET_ALL}")
        return False

def print_connection_info():
    """Print connection information"""
    print(f"\n{Fore.CYAN}📡 CONNECTION INFORMATION{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*60}{Style.RESET_ALL}")
    print(f"{Fore.WHITE}🏭 Laptop 1 Kafka:{Style.RESET_ALL} 172.22.44.41:9092")
    print(f"{Fore.WHITE}📊 Topics:{Style.RESET_ALL}")
    print(f"   • steel-plant-temperature-sensors")
    print(f"   • steel-plant-pressure-sensors")
    print(f"   • steel-plant-flow-sensors")
    print(f"{Fore.WHITE}🌐 Local Backend:{Style.RESET_ALL} ws://localhost:8000/ws")
    print(f"{Fore.WHITE}📈 Expected Rate:{Style.RESET_ALL} 300-900 messages/second")
    print(f"{Fore.CYAN}{'='*60}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Make sure Laptop 1 producer is running{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Backend server should be started first{Style.RESET_ALL}\n")

def start_consumer(consumer_dir):
    """Start the Kafka consumer"""
    print(f"{Fore.CYAN}🚀 Starting Steel Plant Kafka Consumer...{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📍 Working directory: {consumer_dir}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📡 Connecting to Kafka and WebSocket...{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Press Ctrl+C to stop the consumer{Style.RESET_ALL}\n")
    
    # Change to consumer directory
    os.chdir(consumer_dir)
    
    # Build python command
    cmd = [sys.executable, "consumer.py"]
    
    try:
        # Start the consumer
        print(f"{Fore.GREEN}🔥 Executing: {' '.join(cmd)}{Style.RESET_ALL}")
        print(f"{Fore.CYAN}{'='*80}{Style.RESET_ALL}")
        
        # Run consumer
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            bufsize=1
        )
        
        # Handle graceful shutdown
        def signal_handler(signum, frame):
            print(f"\n{Fore.YELLOW}⏹️ Shutting down consumer...{Style.RESET_ALL}")
            process.terminate()
            
            # Give process time to cleanup
            try:
                process.wait(timeout=10)
                print(f"{Fore.GREEN}✅ Consumer stopped gracefully{Style.RESET_ALL}")
            except subprocess.TimeoutExpired:
                print(f"{Fore.YELLOW}⚠️ Force killing consumer process{Style.RESET_ALL}")
                process.kill()
                process.wait()
                print(f"{Fore.GREEN}✅ Consumer stopped{Style.RESET_ALL}")
            
            sys.exit(0)
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Stream output
        for line in process.stdout:
            print(line.rstrip())
        
        # Wait for process to complete
        process.wait()
        
    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}⏹️ Consumer interrupted by user{Style.RESET_ALL}")
        if 'process' in locals():
            process.terminate()
            process.wait()
        
    except Exception as e:
        print(f"\n{Fore.RED}❌ Error starting consumer: {e}{Style.RESET_ALL}")
        return False
    
    return True

def check_system_requirements():
    """Check system requirements and connectivity"""
    print(f"{Fore.CYAN}🔍 SYSTEM REQUIREMENTS CHECK{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*50}{Style.RESET_ALL}")
    
    all_good = True
    
    # Check Kafka connectivity
    if not check_kafka_connection():
        print(f"{Fore.RED}❌ Kafka connectivity failed{Style.RESET_ALL}")
        print(f"{Fore.YELLOW}💡 Troubleshooting:{Style.RESET_ALL}")
        print(f"   1. Make sure Kafka is running on Laptop 1")
        print(f"   2. Check network connection between laptops")
        print(f"   3. Verify firewall settings allow port 9092")
        all_good = False
        
        # Ask user if they want to continue anyway
        response = input(f"\n{Fore.YELLOW}⚠️ Continue without Kafka connectivity? (y/N): {Style.RESET_ALL}")
        if response.lower() != 'y':
            return False
    
    # Check backend connectivity
    if not check_backend_connection():
        print(f"\n{Fore.RED}❌ Backend server connectivity failed{Style.RESET_ALL}")
        print(f"{Fore.YELLOW}💡 Troubleshooting:{Style.RESET_ALL}")
        print(f"   1. Start the backend server first: python scripts/start_backend.py")
        print(f"   2. Check if port 8000 is available")
        print(f"   3. Verify no firewall blocking localhost connections")
        
        response = input(f"\n{Fore.YELLOW}⚠️ Continue without backend connectivity? (y/N): {Style.RESET_ALL}")
        if response.lower() != 'y':
            return False
    
    if all_good:
        print(f"\n{Fore.GREEN}✅ All system requirements satisfied{Style.RESET_ALL}")
    
    return True

def print_startup_summary():
    """Print startup summary and instructions"""
    print(f"\n{Fore.CYAN}🎯 STARTUP SUMMARY{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*40}{Style.RESET_ALL}")
    print(f"{Fore.GREEN}✅ Consumer dependencies: OK{Style.RESET_ALL}")
    print(f"{Fore.GREEN}✅ Consumer files: OK{Style.RESET_ALL}")
    print(f"{Fore.GREEN}✅ System connectivity: OK{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*40}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}🚀 Ready to start consuming steel plant data!{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📊 Data will be streamed to the dashboard in real-time{Style.RESET_ALL}\n")

def main():
    """Main function to start the consumer"""
    try:
        # Print banner
        print_banner()
        
        # Check dependencies
        if not check_dependencies():
            print(f"{Fore.RED}❌ Cannot start consumer due to missing dependencies{Style.RESET_ALL}")
            sys.exit(1)
        
        # Check consumer files
        files_ok, consumer_dir = check_consumer_files()
        if not files_ok:
            print(f"{Fore.RED}❌ Cannot start consumer due to missing files{Style.RESET_ALL}")
            sys.exit(1)
        
        # Check system requirements
        if not check_system_requirements():
            print(f"{Fore.YELLOW}👋 Startup cancelled{Style.RESET_ALL}")
            sys.exit(0)
        
        # Print connection info
        print_connection_info()
        
        # Print startup summary
        print_startup_summary()
        
        # Wait a moment for user to read
        time.sleep(2)
        
        # Start the consumer
        success = start_consumer(consumer_dir)
        
        if not success:
            print(f"{Fore.RED}❌ Failed to start consumer{Style.RESET_ALL}")
            sys.exit(1)
        
    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}👋 Startup interrupted by user{Style.RESET_ALL}")
        sys.exit(0)
    
    except Exception as e:
        print(f"\n{Fore.RED}❌ Unexpected error: {e}{Style.RESET_ALL}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()