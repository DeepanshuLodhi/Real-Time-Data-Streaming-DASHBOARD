"""
WebSocket Connection Manager 
"""
import json
import asyncio
import logging
from typing import Dict, List, Optional
from fastapi import WebSocket, WebSocketDisconnect
from datetime import datetime

logger = logging.getLogger(__name__)

class WebSocketManager:
    """
    Manages WebSocket connections for the steel plant dashboard system
    Handles multiple dashboard clients and efficient message broadcasting
    """
    
    def __init__(self):
        # Dictionary to store active dashboard connections
        # Key: connection_id, Value: WebSocket instance
        self.dashboard_connections: Dict[str, WebSocket] = {}
        
        # Connection statistics
        self.stats = {
            "total_connections_created": 0,
            "total_messages_broadcast": 0,
            "failed_broadcasts": 0,
            "last_broadcast_time": None,
            "active_connections": 0
        }
        
        logger.info("🔧 WebSocket Manager initialized")
    
    def add_dashboard_connection(self, connection_id: str, websocket: WebSocket) -> None:
        """
        Add a new dashboard connection
        
        Args:
            connection_id: Unique identifier for the connection
            websocket: WebSocket instance
        """
        self.dashboard_connections[connection_id] = websocket
        self.stats["total_connections_created"] += 1
        self.stats["active_connections"] = len(self.dashboard_connections)
        
        logger.info(f"📊 Dashboard connection added: {connection_id} "
                   f"(Total active: {len(self.dashboard_connections)})")
    
    def remove_dashboard_connection(self, connection_id: str) -> None:
        """
        Remove a dashboard connection
        
        Args:
            connection_id: Unique identifier for the connection to remove
        """
        if connection_id in self.dashboard_connections:
            del self.dashboard_connections[connection_id]
            self.stats["active_connections"] = len(self.dashboard_connections)
            
            logger.info(f"📊 Dashboard connection removed: {connection_id} "
                       f"(Total active: {len(self.dashboard_connections)})")
        else:
            logger.warning(f"⚠️ Attempted to remove non-existent connection: {connection_id}")
    
    async def broadcast_to_dashboards(self, message: dict) -> None:
        """
        Broadcast a message to all connected dashboard clients
        Handles connection failures gracefully and removes dead connections
        
        Args:
            message: Dictionary message to broadcast
        """
        if not self.dashboard_connections:
            # No connections to broadcast to
            return
        
        # Convert message to JSON once
        try:
            json_message = json.dumps(message)
        except (TypeError, ValueError) as e:
            logger.error(f"❌ Failed to serialize message for broadcast: {e}")
            self.stats["failed_broadcasts"] += 1
            return
        
        # Track connections that need to be removed (dead connections)
        connections_to_remove = []
        successful_sends = 0
        
        # Broadcast to all active dashboard connections
        for connection_id, websocket in self.dashboard_connections.items():
            try:
                await websocket.send_text(json_message)
                successful_sends += 1
                
            except WebSocketDisconnect:
                # Client disconnected gracefully
                logger.info(f"📊 Dashboard {connection_id} disconnected during broadcast")
                connections_to_remove.append(connection_id)
                
            except ConnectionResetError:
                # Client connection was reset
                logger.info(f"📊 Dashboard {connection_id} connection reset")
                connections_to_remove.append(connection_id)
                
            except Exception as e:
                # Other connection errors
                logger.warning(f"⚠️ Failed to send message to dashboard {connection_id}: {e}")
                connections_to_remove.append(connection_id)
        
        # Remove dead connections
        for connection_id in connections_to_remove:
            self.remove_dashboard_connection(connection_id)
        
        # Update statistics
        if successful_sends > 0:
            self.stats["total_messages_broadcast"] += successful_sends
            self.stats["last_broadcast_time"] = datetime.now().isoformat()
        
        if connections_to_remove:
            self.stats["failed_broadcasts"] += len(connections_to_remove)
        
        # Log broadcast results (only for debug/development)
        if successful_sends > 0:
            message_type = message.get("type", "unknown")
            logger.debug(f"📡 Broadcast {message_type} to {successful_sends} dashboard(s)")
            
            if connections_to_remove:
                logger.debug(f"🔌 Removed {len(connections_to_remove)} dead connection(s)")
    
    async def send_to_dashboard(self, connection_id: str, message: dict) -> bool:
        """
        Send a message to a specific dashboard connection
        
        Args:
            connection_id: Target connection ID
            message: Dictionary message to send
            
        Returns:
            bool: True if message was sent successfully, False otherwise
        """
        if connection_id not in self.dashboard_connections:
            logger.warning(f"⚠️ Attempted to send message to non-existent connection: {connection_id}")
            return False
        
        websocket = self.dashboard_connections[connection_id]
        
        try:
            json_message = json.dumps(message)
            await websocket.send_text(json_message)
            
            logger.debug(f"📨 Message sent to dashboard {connection_id}")
            return True
            
        except WebSocketDisconnect:
            logger.info(f"📊 Dashboard {connection_id} disconnected during send")
            self.remove_dashboard_connection(connection_id)
            return False
            
        except Exception as e:
            logger.error(f"❌ Failed to send message to dashboard {connection_id}: {e}")
            self.remove_dashboard_connection(connection_id)
            return False
    
    async def ping_all_dashboards(self) -> None:
        """
        Send ping to all dashboard connections to check if they're alive
        Useful for periodic connection health checks
        """
        if not self.dashboard_connections:
            return
        
        ping_message = {
            "type": "ping",
            "timestamp": datetime.now().isoformat(),
            "server_message": "Health check ping"
        }
        
        logger.info(f"📡 Sending ping to {len(self.dashboard_connections)} dashboard(s)")
        await self.broadcast_to_dashboards(ping_message)
    
    async def send_server_stats(self) -> None:
        """
        Send current server statistics to all connected dashboards
        """
        if not self.dashboard_connections:
            return
        
        stats_message = {
            "type": "server_stats",
            "timestamp": datetime.now().isoformat(),
            "connection_stats": {
                "active_dashboards": len(self.dashboard_connections),
                "total_connections_created": self.stats["total_connections_created"],
                "total_messages_broadcast": self.stats["total_messages_broadcast"],
                "failed_broadcasts": self.stats["failed_broadcasts"],
                "last_broadcast_time": self.stats["last_broadcast_time"]
            }
        }
        
        await self.broadcast_to_dashboards(stats_message)
    
    async def disconnect_all(self) -> None:
        """
        Gracefully disconnect all dashboard connections
        Called during server shutdown
        """
        if not self.dashboard_connections:
            logger.info("📊 No dashboard connections to disconnect")
            return
        
        logger.info(f"🔌 Disconnecting {len(self.dashboard_connections)} dashboard connection(s)")
        
        # Send shutdown notification to all dashboards
        shutdown_message = {
            "type": "server_shutdown",
            "timestamp": datetime.now().isoformat(),
            "message": "Server is shutting down"
        }
        
        # Attempt to notify all clients
        disconnect_tasks = []
        for connection_id, websocket in self.dashboard_connections.items():
            async def disconnect_client(cid: str, ws: WebSocket):
                try:
                    await ws.send_text(json.dumps(shutdown_message))
                    await ws.close(code=1000, reason="Server shutdown")
                    logger.info(f"📊 Dashboard {cid} disconnected gracefully")
                except Exception as e:
                    logger.warning(f"⚠️ Error disconnecting dashboard {cid}: {e}")
            
            disconnect_tasks.append(disconnect_client(connection_id, websocket))
        
        # Execute all disconnections concurrently with timeout
        try:
            await asyncio.wait_for(
                asyncio.gather(*disconnect_tasks, return_exceptions=True),
                timeout=5.0
            )
        except asyncio.TimeoutError:
            logger.warning("⚠️ Some dashboard disconnections timed out")
        
        # Clear all connections
        self.dashboard_connections.clear()
        self.stats["active_connections"] = 0
        
        logger.info("✅ All dashboard connections disconnected")
    
    def get_connection_info(self) -> dict:
        """
        Get information about current connections
        
        Returns:
            dict: Connection information and statistics
        """
        return {
            "active_connections": len(self.dashboard_connections),
            "connection_ids": list(self.dashboard_connections.keys()),
            "stats": self.stats.copy(),
            "timestamp": datetime.now().isoformat()
        }
    
    def is_connection_active(self, connection_id: str) -> bool:
        """
        Check if a specific connection is still active
        
        Args:
            connection_id: Connection ID to check
            
        Returns:
            bool: True if connection exists and is active
        """
        return connection_id in self.dashboard_connections
    
    def get_active_connection_count(self) -> int:
        """
        Get the number of active dashboard connections
        
        Returns:
            int: Number of active connections
        """
        return len(self.dashboard_connections)