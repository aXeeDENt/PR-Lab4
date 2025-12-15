import os
import json
import logging
import asyncio
import aiohttp
import random
from aiohttp import web
from typing import Dict, List
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class KeyValueStore:
    
    def __init__(self):
        self.store: Dict[str, str] = {}
        self.lock = asyncio.Lock()
    
    async def get(self, key: str) -> str:
        async with self.lock:
            return self.store.get(key)
    
    async def set(self, key: str, value: str) -> None:
        async with self.lock:
            self.store[key] = value
    
    async def delete(self, key: str) -> bool:
        async with self.lock:
            if key in self.store:
                del self.store[key]
                return True
            return False
    
    async def GetAll(self) -> Dict[str, str]:
        async with self.lock:
            return self.store.copy()


class ReplicationManager:
    
    def __init__(self, FollowerURLs: List[str], MinDelay: float = 0.0, MaxDelay: float = 0.0):
        self.FollowerURLs = FollowerURLs
        self.session = None
        self.MinDelay = MinDelay
        self.MaxDelay = MaxDelay
    
    async def start(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=5)
        )
    
    async def stop(self):
        if self.session:
            await self.session.close()
    
    async def ReplicateToFollower(self, FollowerURL: str, operation: Dict) -> bool:
        try:
            if self.MaxDelay > 0:
                delay = random.uniform(self.MinDelay, self.MaxDelay)
                logger.info(f"Simulating network delay of {delay:.3f}s for {FollowerURL}")
                await asyncio.sleep(delay)
            
            async with self.session.post(
                f"{FollowerURL}/replicate",
                json=operation,
                headers={"Content-Type": "application/json"}
            ) as response:
                if response.status == 200:
                    logger.info(f"Successfully replicated to {FollowerURL}")
                    return True
                else:
                    logger.error(f"Failed to replicate to {FollowerURL}: {response.status}")
                    return False
        except Exception as e:
            logger.error(f"Error replicating to {FollowerURL}: {e}")
            return False
    
    async def replicate(self, operation: Dict) -> int:
        if not self.FollowerURLs:
            return 0
        
        tasks = [
            self.ReplicateToFollower(url, operation)
            for url in self.FollowerURLs
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        SuccessCount = sum(1 for r in results if r is True)
        logger.info(f"Replication completed: {SuccessCount}/{len(self.FollowerURLs)} followers updated")
        return SuccessCount


class KVServer:
    
    def __init__(self, IsLeader: bool, port: int, FollowerURLs: List[str] = None, EriteQuorum: int = 0, MinDelay: float = 0.0, MaxDelay: float = 0.0):
        self.IsLeader = IsLeader
        self.port = port
        self.store = KeyValueStore()
        self.ReplicationManager = None
        self.EriteQuorum = EriteQuorum
        
        if IsLeader and FollowerURLs:
            self.ReplicationManager = ReplicationManager(FollowerURLs, MinDelay, MaxDelay)
        
        self.app = web.Application()
        self.SetupRoutes()
    
    def SetupRoutes(self):
        self.app.router.add_get('/health', self.HealthCheck)
        self.app.router.add_get('/get/{key}', self.HandleGet)
        self.app.router.add_post('/set', self.HandleSet)
        self.app.router.add_delete('/delete/{key}', self.HandleDelete)
        self.app.router.add_get('/all', self.HandleGetAll)
        
        if not self.IsLeader:
            self.app.router.add_post('/replicate', self.HandleReplicate)
    
    async def HealthCheck(self, request):
        return web.json_response({
            "status": "healthy",
            "role": "leader" if self.IsLeader else "follower",
            "timestamp": datetime.utcnow().isoformat()
        })
    
    async def HandleGet(self, request):
        key = request.match_info['key']
        value = await self.store.get(key)
        
        if value is None:
            return web.json_response(
                {"error": "Key not found"},
                status=404
            )
        
        return web.json_response({
            "key": key,
            "value": value
        })
    
    async def HandleSet(self, request):
        """Handle SET request (only leader accepts writes)."""
        if not self.IsLeader:
            return web.json_response(
                {"error": "Only leader accepts writes"},
                status=403
            )
        
        try:
            data = await request.json()
            key = data.get('key')
            value = data.get('value')
            
            if not key or value is None:
                return web.json_response(
                    {"error": "Missing key or value"},
                    status=400
                )
            
            await self.store.set(key, value)
            
            ReplicatedCount = 0
            if self.ReplicationManager:
                ReplicatedCount = await self.ReplicationManager.replicate({
                    "operation": "set",
                    "key": key,
                    "value": value
                })
                
                if ReplicatedCount < self.EriteQuorum:
                    logger.warning(f"Write quorum not met: {ReplicatedCount}/{self.EriteQuorum}")
                    return web.json_response({
                        "error": "Write quorum not met",
                        "replicated": ReplicatedCount,
                        "required": self.EriteQuorum
                    }, status=500)
            
            return web.json_response({
                "success": True,
                "key": key,
                "value": value,
                "replicated": ReplicatedCount
            })
        
        except json.JSONDecodeError:
            return web.json_response(
                {"error": "Invalid JSON"},
                status=400
            )
    
    async def HandleDelete(self, request):
        if not self.IsLeader:
            return web.json_response(
                {"error": "Only leader accepts writes"},
                status=403
            )
        
        key = request.match_info['key']
        existed = await self.store.delete(key)
        
        ReplicatedCount = 0
        if self.ReplicationManager:
            ReplicatedCount = await self.ReplicationManager.replicate({
                "operation": "delete",
                "key": key
            })
            
            if ReplicatedCount < self.EriteQuorum:
                logger.warning(f"Write quorum not met: {ReplicatedCount}/{self.EriteQuorum}")
                return web.json_response({
                    "error": "Write quorum not met",
                    "replicated": ReplicatedCount,
                    "required": self.EriteQuorum
                }, status=500)
        
        return web.json_response({
            "success": True,
            "key": key,
            "existed": existed,
            "replicated": ReplicatedCount
        })
    
    async def HandleGetAll(self, request):
        data = await self.store.GetAll()
        return web.json_response({
            "data": data,
            "count": len(data)
        })
    
    async def HandleReplicate(self, request):
        if self.IsLeader:
            return web.json_response(
                {"error": "Leader does not accept replication"},
                status=403
            )
        
        try:
            operation = await request.json()
            OpType = operation.get('operation')
            key = operation.get('key')
            
            if OpType == 'set':
                value = operation.get('value')
                await self.store.set(key, value)
                logger.info(f"Replicated SET: {key}={value}")
            
            elif OpType == 'delete':
                await self.store.delete(key)
                logger.info(f"Replicated DELETE: {key}")
            
            else:
                return web.json_response(
                    {"error": "Unknown operation"},
                    status=400
                )
            
            return web.json_response({"success": True})
        
        except Exception as e:
            logger.error(f"Replication error: {e}")
            return web.json_response(
                {"error": str(e)},
                status=500
            )
    
    async def StartBackgroundTasks(self, app):
        if self.ReplicationManager:
            await self.ReplicationManager.start()
    
    async def cleanup_background_tasks(self, app):
        if self.ReplicationManager:
            await self.ReplicationManager.stop()
    
    async def run(self):
        self.app.on_startup.append(self.StartBackgroundTasks)
        self.app.on_cleanup.append(self.cleanup_background_tasks)
        
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', self.port)
        
        logger.info(f"Starting {'LEADER' if self.IsLeader else 'FOLLOWER'} on port {self.port}")
        await site.start()
        
        try:
            await asyncio.Event().wait()
        except KeyboardInterrupt:
            logger.info("Shutting down...")
        finally:
            await runner.cleanup()


def main():
    IsLeader = os.getenv('ISLEADER', 'false').lower() == 'true'
    port = int(os.getenv('PORT', '8080'))
    
    FollowerURLs = []
    EriteQuorum = 0
    MinDelay = 0.0
    MaxDelay = 0.0
    
    if IsLeader:
        FollowersEnv = os.getenv('FOLLOWERURLS', '')
        if FollowersEnv:
            FollowerURLs = [url.strip() for url in FollowersEnv.split(',') if url.strip()]
        
        EriteQuorum = int(os.getenv('ERITEQUORUM', '0'))
        
        MinDelay = float(os.getenv('MINDELAY', '0')) / 1000.0
        MaxDelay = float(os.getenv('MAXDELAY', '0')) / 1000.0
    
    logger.info(f"Configuration: IsLeader={IsLeader}, port={port}")
    if FollowerURLs:
        logger.info(f"Follower URLs: {FollowerURLs}")
        logger.info(f"Write quorum: {EriteQuorum}")
        logger.info(f"Network delay simulation: [{MinDelay * 1000:.0f}ms, {MaxDelay * 1000:.0f}ms]")
    
    server = KVServer(IsLeader, port, FollowerURLs, EriteQuorum, MinDelay, MaxDelay)
    asyncio.run(server.run())


if __name__ == '__main__':
    main()