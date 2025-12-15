import asyncio
import aiohttp
import subprocess
import time
import statistics
from typing import List, Dict, Tuple
import matplotlib.pyplot as plt


class KVStoreTest:
    
    def __init__(self, LeaderUrl: str, FUrls: List[str]):
        self.LeaderUrl = LeaderUrl
        self.FUrls = FUrls
        self.session = None
    
    async def start(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60)
        )
    
    async def stop(self):
        if self.session:
            await self.session.close()
    
    async def WriteKey(self, key: str, value: str) -> Tuple[bool, float]:
        start_time = time.time()
        try:
            async with self.session.post(
                f"{self.LeaderUrl}/set",
                json={"key": key, "value": value},
                headers={"Content-Type": "application/json"}
            ) as response:
                Latency = time.time() - start_time
                await response.json()
                return response.status == 200, Latency
        except asyncio.CancelledError:
            raise
        except Exception as e:
            Latency = time.time() - start_time
            return False, Latency
    
    async def GetAllData(self, url: str) -> Dict[str, str]:
        try:
            async with self.session.get(f"{url}/all") as response:
                if response.status == 200:
                    data = await response.json()
                    return data.get("data", {})
        except:
            pass
        return {}
    
    async def PerformWrites(self, keys: List[str]) -> List[Tuple[bool, float]]:
        results = []
        
        AllTasks = []
        for i in range(10):
            for key in keys:
                value = f"value_{key}_{i}"
                AllTasks.append((key, value))
        
        print(f"  Performing {len(AllTasks)} writes in batches of 10...")
        
        batch_size = 10
        for i in range(0, len(AllTasks), batch_size):
            batch = AllTasks[i:i + batch_size]
            tasks = [self.WriteKey(key, value) for key, value in batch]
            BatchResults = await asyncio.gather(*tasks)
            results.extend(BatchResults)
            await asyncio.sleep(0.05)
        
        return results
    
    async def VerifyConsistency(self, keys: List[str]) -> Dict:
        print("DATA CONSISTENCY CHECK")
        
        await asyncio.sleep(2)
        
        LeaderData = await self.GetAllData(self.LeaderUrl)
        print(f"Leader: {len(LeaderData)} keys")
        
        mismatches = []
        for i, FUrl in enumerate(self.FUrls, 1):
            FollowerData = await self.GetAllData(FUrl)
            print(f"Follower {i}: {len(FollowerData)} keys", end=" ")
            
            for key in keys:
                LeaderV = LeaderData.get(key)
                FollowerV = FollowerData.get(key)
                if LeaderV != FollowerV:
                    mismatches.append({
                        "follower": i,
                        "key": key,
                        "leader": LeaderV,
                        "follower": FollowerV
                    })
            
            if not any(m["follower"] == i for m in mismatches):
                print("Y")
            else:
                print("X")
        
        return {"mismatches": mismatches, "LeaderData": LeaderData}
    
    def ChangeQuorum(self, quorum: int):
        print(f"Configuring WRITE_QUORUM={quorum}")
        
        with open("docker-compose.yml", 'r', encoding='utf-8') as f:
            lines = f.readlines()
        
        for i, line in enumerate(lines):
            if 'WRITE_QUORUM=' in line:
                indent = len(line) - len(line.lstrip())
                lines[i] = ' ' * indent + f'- WRITE_QUORUM={quorum}\n'
                break
        
        with open("docker-compose.yml", 'w', encoding='utf-8') as f:
            f.writelines(lines)
        
        print(f"  Updated docker-compose.yml")
        
        print(f"  Restarting leader container...")
        subprocess.run(['docker-compose', 'stop', 'leader'], 
                      capture_output=True, shell=True)
        subprocess.run(['docker-compose', 'up', '-d', 'leader'], 
                      capture_output=True, shell=True)
        
        print(f"  Waiting for leader to be ready...")
        time.sleep(8)
        print(f"  Ready with WRITE_QUORUM={quorum}")


async def RunTest():
    
    LeaderUrl = "http://localhost:8080"
    FUrls = [
        "http://localhost:8081",
        "http://localhost:8082",
        "http://localhost:8083",
        "http://localhost:8084",
        "http://localhost:8085",
    ]
    
    keys = [f"key_{i}" for i in range(10)]
    QuorumValues = [1, 2, 3, 4, 5]
    
    print("DISTRIBUTED KV STORE - INTEGRATION TEST")
    print(f"Leader: {LeaderUrl}")
    print(f"Followers: {len(FUrls)}")
    print(f"Test keys: {keys}")
    print(f"Quorum values: {QuorumValues}")
    print(f"Total writes per quorum: {len(keys)} keys × 10 writes = {len(keys) * 10}")
    
    test = KVStoreTest(LeaderUrl, FUrls)
    await test.start()
    
    results = {}
    
    try:
        for quorum in QuorumValues:
            test.ChangeQuorum(quorum)
            
            write_results = await test.PerformWrites(keys)
            
            successful = [r for r in write_results if r[0]]
            failed = [r for r in write_results if not r[0]]
            latencies = [r[1] for r in successful]
            
            AVGLatency = statistics.mean(latencies) if latencies else 0
            
            results[quorum] = {
                "success": len(successful),
                "fail": len(failed),
                "AVGLatency": AVGLatency * 1000,
                "min_latency": min(latencies) * 1000 if latencies else 0,
                "MaxLatency": max(latencies) * 1000 if latencies else 0,
            }
            
            print(f"\n  Results:")
            print(f"    Success: {len(successful)}/{len(write_results)}")
            print(f"    Fail: {len(failed)}")
            print(f"    Avg Latency: {AVGLatency*1000:.2f}ms")
            print(f"    Min Latency: {min(latencies)*1000:.2f}ms" if latencies else "")
            print(f"    Max Latency: {max(latencies)*1000:.2f}ms" if latencies else "")
        
        consistency = await test.VerifyConsistency(keys)
        
        print("PERFORMANCE SUMMARY: Write Quorum vs. Average Latency")
        
        quorums = sorted(results.keys())
        AVGLatencies = [results[q]['AVGLatency_ms'] for q in quorums]
        
        print("\n┌─────────┬──────────────┬──────────────┬──────────────┬──────────┐")
        print("│ Quorum  │ Avg Latency  │ Min Latency  │ Max Latency  │ Success  │")
        print("├─────────┼──────────────┼──────────────┼──────────────┼──────────┤")
        
        for q in quorums:
            r = results[q]
            SuccessRate = (r['successful'] / (r['successful'] + r['failed']) * 100) if (r['successful'] + r['failed']) > 0 else 0
            print(f"│    {q}    │  {r['AVGLatency_ms']:>8.2f}ms  │  {r['min_latency_ms']:>8.2f}ms  │  {r['MaxLatency_ms']:>8.2f}ms  │  {SuccessRate:>5.1f}%  │")
        
        print("└─────────┴──────────────┴──────────────┴──────────────┴──────────┘")
        
        print("VISUAL COMPARISON (Average Latency)")
        
        MaxLatency = max(AVGLatencies)
        BarWidth = 60  
        
        for q, lat in zip(quorums, AVGLatencies):
            BarLength = int((lat / MaxLatency) * BarWidth) if MaxLatency > 0 else 0
            bar = "█" * BarLength
            print(f"Quorum {q}: {bar} {lat:.2f}ms")
        
        print("GENERATING PLOT FILE")
        
        plt.figure(figsize=(10, 6))
        plt.plot(quorums, AVGLatencies, marker='o', linewidth=2, markersize=10, color='#2E86AB')
        plt.xlabel('Write Quorum', fontsize=14)
        plt.ylabel('Average Latency (ms)', fontsize=14)
        plt.title('Write Quorum vs. Average Write Latency', fontsize=16, fontweight='bold')
        plt.grid(True, alpha=0.3)
        plt.xticks(quorums)
        
        for q, lat in zip(quorums, AVGLatencies):
            plt.text(q, lat + 20, f'{lat:.1f}ms', ha='center', fontsize=10)
        
        plt.tight_layout()
        plt.savefig('Quorum VS Latency.png', dpi=300, bbox_inches='tight')
        print(" Plot saved as 'Quorum VS Latency.png'")
        
        print("RESULTS EXPLANATION")
        
        print("\n DATA CONSISTENCY:")
        
        if consistency["mismatches"]:
            print(f" Found {len(consistency['mismatches'])} inconsistencies\n")
            for m in consistency["mismatches"][:5]:
                print(f"  Follower {m['follower']}, key '{m['key']}':")
                print(f"    Leader: {m['leader']}")
                print(f"    Follower: {m['follower']}")
        else:
            print(" Perfect consistency - all replicas match leader!")
        
        print(" ENDING OF TEST")        
    finally:
        await test.stop()


if __name__ == "__main__":
    asyncio.run(RunTest())