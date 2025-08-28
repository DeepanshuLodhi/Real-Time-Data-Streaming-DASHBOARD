#!/usr/bin/env python3
"""
Backend Startup Script for Steel Plant Dashboard
Starts the FastAPI WebSocket server on Laptop 2
Handles consumer connections and dashboard streaming
"""
import os
import sys
import subprocess
import signal
import time
import requests
from pathlib import Path
from colorama import init, Fore, Style

# Initialize colorama for colored output
init()

def print_banner():
    """Print startup banner"""
    print(f"\n{Fore.CYAN}{'='*70}{Style.RESET_ALL}")
    print(f"{Fore.CYAN}🏭 STEEL PLANT DASHBOARD - BACKEND SERVER{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*70}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📡 FastAPI WebSocket Server for Real-time Data Streaming{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}🔗 Consumer Connection: ws://localhost:8000/ws{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📊 Dashboard Connection: ws://localhost:8000/ws/dashboard{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*70}{Style.RESET_ALL}\n")

def check_dependencies():
    """Check if required packages are installed"""
    print(f"{Fore.YELLOW}🔍 Checking backend dependencies...{Style.RESET_ALL}")
    
    required_packages = ["fastapi", "uvicorn", "websockets"]
    missing_packages = []
    
    for package in required_packages:
        try:
            __import__(package)
            print(f"{Fore.GREEN}✅ {package} - OK{Style.RESET_ALL}")
        except ImportError:
            print(f"{Fore.RED}❌ {package} - MISSING{Style.RESET_ALL}")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n{Fore.RED}❌ Missing dependencies: {', '.join(missing_packages)}{Style.RESET_ALL}")
        print(f"{Fore.YELLOW}💡 Install with: pip install -r backend/requirements.txt{Style.RESET_ALL}")
        return False
    
    print(f"{Fore.GREEN}✅ All dependencies satisfied{Style.RESET_ALL}\n")
    return True

def check_backend_files():
    """Check if backend files exist"""
    print(f"{Fore.YELLOW}📁 Checking backend files...{Style.RESET_ALL}")
    
    # Get project root directory
    script_dir = Path(__file__).parent
    project_root = script_dir.parent
    backend_dir = project_root / "backend"
    
    required_files = [
        backend_dir / "main.py",
        backend_dir / "websocket_manager.py",
        backend_dir / "requirements.txt"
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
    
    print(f"{Fore.GREEN}✅ All backend files found{Style.RESET_ALL}\n")
    return True, backend_dir

def check_port_availability(port=8000):
    """Check if port 8000 is available"""
    print(f"{Fore.YELLOW}🔌 Checking port {port} availability...{Style.RESET_ALL}")
    
    try:
        # Try to connect to the port
        response = requests.get(f"http://localhost:{port}/docs", timeout=2)
        print(f"{Fore.YELLOW}⚠️ Port {port} is already in use (FastAPI server might be running){Style.RESET_ALL}")
        print(f"{Fore.YELLOW}🌐 API docs available at: http://localhost:{port}/docs{Style.RESET_ALL}")
        return False
    except requests.exceptions.RequestException:
        # Port is available
        print(f"{Fore.GREEN}✅ Port {port} is available{Style.RESET_ALL}\n")
        return True

def start_backend_server(backend_dir):
    """Start the FastAPI backend server"""
    print(f"{Fore.CYAN}🚀 Starting Steel Plant Dashboard Backend...{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📍 Working directory: {backend_dir}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📡 Server will be available at: http://localhost:8000{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}📖 API documentation: http://localhost:8000/docs{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Press Ctrl+C to stop the server{Style.RESET_ALL}\n")
    
    # Change to backend directory
    os.chdir(backend_dir)
    
    # Build uvicorn command
    cmd = [
        sys.executable, "-m", "uvicorn",
        "main:app",
        "--host", "0.0.0.0",
        "--port", "8000",
        "--reload",
        "--log-level", "info"
    ]
    
    try:
        # Start the server
        print(f"{Fore.GREEN}🔥 Executing: {' '.join(cmd)}{Style.RESET_ALL}")
        print(f"{Fore.CYAN}{'='*70}{Style.RESET_ALL}")
        
        # Run uvicorn server
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            bufsize=1
        )
        
        # Handle graceful shutdown
        def signal_handler(signum, frame):
            print(f"\n{Fore.YELLOW}⏹️ Shutting down backend server...{Style.RESET_ALL}")
            process.terminate()
            process.wait()
            print(f"{Fore.GREEN}✅ Backend server stopped{Style.RESET_ALL}")
            sys.exit(0)
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Stream output
        for line in process.stdout:
            print(line.rstrip())
        
        # Wait for process to complete
        process.wait()
        
    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}⏹️ Backend server interrupted by user{Style.RESET_ALL}")
        if 'process' in locals():
            process.terminate()
            process.wait()
        
    except Exception as e:
        print(f"\n{Fore.RED}❌ Error starting backend server: {e}{Style.RESET_ALL}")
        return False
    
    return True

def print_connection_info():
    """Print connection information for other services"""
    print(f"\n{Fore.CYAN}📡 CONNECTION INFORMATION{Style.RESET_ALL}")
    print(f"{Fore.CYAN}{'='*50}{Style.RESET_ALL}")
    print(f"{Fore.WHITE}🔗 Consumer WebSocket:{Style.RESET_ALL} ws://localhost:8000/ws")
    print(f"{Fore.WHITE}📊 Dashboard WebSocket:{Style.RESET_ALL} ws://localhost:8000/ws/dashboard")
    print(f"{Fore.WHITE}📖 API Documentation:{Style.RESET_ALL} http://localhost:8000/docs")
    print(f"{Fore.WHITE}🌐 Server Status:{Style.RESET_ALL} http://localhost:8000")
    print(f"{Fore.CYAN}{'='*50}{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Start your consumer.py to begin data streaming{Style.RESET_ALL}")
    print(f"{Fore.YELLOW}💡 Start your React frontend to view the dashboard{Style.RESET_ALL}\n")

def main():
    """Main function to start the backend server"""
    try:
        # Print banner
        print_banner()
        
        # Check dependencies
        if not check_dependencies():
            print(f"{Fore.RED}❌ Cannot start backend due to missing dependencies{Style.RESET_ALL}")
            sys.exit(1)
        
        # Check backend files
        files_ok, backend_dir = check_backend_files()
        if not files_ok:
            print(f"{Fore.RED}❌ Cannot start backend due to missing files{Style.RESET_ALL}")
            sys.exit(1)
        
        # Check port availability
        if not check_port_availability():
            response = input(f"{Fore.YELLOW}⚠️ Port 8000 is in use. Continue anyway? (y/N): {Style.RESET_ALL}")
            if response.lower() != 'y':
                print(f"{Fore.YELLOW}👋 Startup cancelled{Style.RESET_ALL}")
                sys.exit(0)
        
        # Print connection info
        print_connection_info()
        
        # Wait a moment for user to read
        time.sleep(2)
        
        # Start the backend server
        success = start_backend_server(backend_dir)
        
        if not success:
            print(f"{Fore.RED}❌ Failed to start backend server{Style.RESET_ALL}")
            sys.exit(1)
        
    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}👋 Startup interrupted by user{Style.RESET_ALL}")
        sys.exit(0)
    
    except Exception as e:
        print(f"\n{Fore.RED}❌ Unexpected error: {e}{Style.RESET_ALL}")
        sys.exit(1)

if __name__ == "__main__":
    main()