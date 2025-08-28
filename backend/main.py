"""
FastAPI Backend 
"""
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
# from fastapi.responses import HTMLResponse
from contextlib import asynccontextmanager
import json
import asyncio
import logging
from datetime import datetime
from typing import Dict, List, Optional
from websocket_manager import WebSocketManager
import uvicorn

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# WebSocket connection manager
websocket_manager = WebSocketManager()

# Application state
app_state = {
    "start_time": datetime.now(),
    "total_connections": 0,
    "messages_processed": 0,
    "consumer_connected": False,
    "last_consumer_heartbeat": None,
    "server_stats": {
        "active_dashboard_connections": 0,
        "consumer_connection_status": "disconnected",
        "total_sensor_messages": 0,
        "messages_per_second": 0.0,
        "error_count": 0
    }
}

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager for startup and shutdown events"""
    # Startup
    logger.info("🚀 Steel Plant Dashboard API starting up...")
    logger.info("📡 WebSocket endpoints ready for consumer and dashboard connections")
    logger.info("🏭 Ready to handle steel plant sensor data streaming")
    
    yield
    
    # Shutdown
    logger.info("⏹️ Steel Plant Dashboard API shutting down...")
    await websocket_manager.disconnect_all()

# FastAPI app instance with lifespan
app = FastAPI(
    title="Steel Plant Monitoring API",
    description="Real-time steel plant sensor data streaming API for Laptop 2 dashboard",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan
)

# CORS middleware for React frontend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:5173"],  # React dev servers (CRA & Vite)
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.websocket("/ws")
async def consumer_websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for consumer.py connection
    Receives sensor data from Kafka consumer and forwards to dashboard
    """
    await websocket.accept()
    client_host = websocket.client.host if websocket.client else "unknown"
    logger.info(f"🔌 Consumer connected from {client_host}")
    
    app_state["consumer_connected"] = True
    app_state["total_connections"] += 1
    app_state["server_stats"]["consumer_connection_status"] = "connected"
    
    try:
        # Send welcome message to consumer
        welcome_message = {
            "type": "welcome",
            "message": "Connected to Steel Plant Dashboard API",
            "timestamp": datetime.now().isoformat(),
            "server_info": {
                "version": "1.0.0",
                "active_dashboards": len(websocket_manager.dashboard_connections)
            }
        }
        await websocket.send_text(json.dumps(welcome_message))
        
        while True:
            # Receive data from consumer
            data = await websocket.receive_text()
            
            try:
                message = json.loads(data)
                message_type = message.get("type", "unknown")
                
                # Update server statistics
                app_state["messages_processed"] += 1
                
                # Handle different message types from consumer
                if message_type == "sensor_data":
                    # Forward sensor data to all connected dashboards
                    await websocket_manager.broadcast_to_dashboards(message)
                    app_state["server_stats"]["total_sensor_messages"] += 1
                    
                elif message_type == "heartbeat":
                    # Update heartbeat timestamp and stats
                    app_state["last_consumer_heartbeat"] = datetime.now().isoformat()
                    stats_summary = message.get("stats_summary", {})
                    app_state["server_stats"]["messages_per_second"] = stats_summary.get("current_rate", 0.0)
                    
                    # Log heartbeat
                    logger.info(f"💓 Consumer heartbeat - Rate: {stats_summary.get('current_rate', 0):.1f} msgs/sec, "
                              f"Total: {stats_summary.get('total_messages', 0):,}")
                    
                elif message_type == "connection_status":
                    # Log consumer connection status
                    status = message.get("status", "unknown")
                    consumer_info = message.get("consumer_info", {})
                    logger.info(f"📊 Consumer status: {status} - Kafka: {consumer_info.get('kafka_connected', False)}")
                    
                    # Forward connection status to dashboards
                    await websocket_manager.broadcast_to_dashboards(message)
                
                else:
                    logger.warning(f"⚠️ Unknown message type from consumer: {message_type}")
                
            except json.JSONDecodeError as e:
                logger.error(f"❌ JSON decode error from consumer: {e}")
                app_state["server_stats"]["error_count"] += 1
                
            except Exception as e:
                logger.error(f"❌ Error processing consumer message: {e}")
                app_state["server_stats"]["error_count"] += 1
                
    except WebSocketDisconnect:
        logger.info("🔌 Consumer disconnected")
        
    except Exception as e:
        logger.error(f"❌ Consumer WebSocket error: {e}")
        
    finally:
        app_state["consumer_connected"] = False
        app_state["server_stats"]["consumer_connection_status"] = "disconnected"
        logger.info("🔌 Consumer connection closed")

@app.websocket("/ws/dashboard")
async def dashboard_websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for React dashboard connections
    Sends real-time sensor data to dashboard clients
    """
    await websocket.accept()
    client_host = websocket.client.host if websocket.client else "unknown"
    connection_id = f"dashboard_{len(websocket_manager.dashboard_connections)}_{datetime.now().timestamp()}"
    
    logger.info(f"📊 Dashboard connected from {client_host} (ID: {connection_id})")
    
    # Add to dashboard connections
    websocket_manager.add_dashboard_connection(connection_id, websocket)
    app_state["total_connections"] += 1
    app_state["server_stats"]["active_dashboard_connections"] = len(websocket_manager.dashboard_connections)
    
    try:
        # Send welcome message to dashboard
        welcome_message = {
            "type": "dashboard_welcome",
            "message": "Connected to Steel Plant Monitoring API",
            "timestamp": datetime.now().isoformat(),
            "connection_id": connection_id,
            "server_status": {
                "consumer_connected": app_state["consumer_connected"],
                "api_version": "1.0.0",
                "uptime": str(datetime.now() - app_state["start_time"])
            }
        }
        await websocket.send_text(json.dumps(welcome_message))
        
        # Send current stats if consumer is connected
        if app_state["consumer_connected"]:
            stats_message = {
                "type": "server_stats",
                "timestamp": datetime.now().isoformat(),
                "stats": app_state["server_stats"]
            }
            await websocket.send_text(json.dumps(stats_message))
        
        # Keep connection alive and handle client messages
        while True:
            try:
                # Listen for messages from dashboard (ping, preferences, etc.)
                data = await websocket.receive_text()
                
                try:
                    client_message = json.loads(data)
                    message_type = client_message.get("type", "unknown")
                    
                    if message_type == "ping":
                        # Respond to ping with pong
                        pong_message = {
                            "type": "pong",
                            "timestamp": datetime.now().isoformat(),
                            "server_time": datetime.now().isoformat()
                        }
                        await websocket.send_text(json.dumps(pong_message))
                        
                    elif message_type == "request_stats":
                        # Send current statistics
                        stats_message = {
                            "type": "server_stats",
                            "timestamp": datetime.now().isoformat(),
                            "stats": app_state["server_stats"],
                            "connection_info": {
                                "consumer_connected": app_state["consumer_connected"],
                                "dashboard_connections": len(websocket_manager.dashboard_connections)
                            }
                        }
                        await websocket.send_text(json.dumps(stats_message))
                        
                    else:
                        logger.info(f"📨 Dashboard message: {message_type}")
                        
                except json.JSONDecodeError:
                    logger.warning(f"⚠️ Invalid JSON from dashboard {connection_id}")
                    
            except asyncio.TimeoutError:
                # Handle timeout (keep connection alive)
                continue
                
    except WebSocketDisconnect:
        logger.info(f"📊 Dashboard {connection_id} disconnected")
        
    except Exception as e:
        logger.error(f"❌ Dashboard WebSocket error: {e}")
        
    finally:
        # Remove from dashboard connections
        websocket_manager.remove_dashboard_connection(connection_id)
        app_state["server_stats"]["active_dashboard_connections"] = len(websocket_manager.dashboard_connections)
        logger.info(f"📊 Dashboard {connection_id} connection closed")

# Run the application
if __name__ == "__main__":
    logger.info("🚀 Starting Steel Plant Dashboard API server...")
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
        access_log=True
    )