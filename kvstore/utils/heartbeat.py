import threading
import time

class HeartbeatMonitor(threading.Thread):
    """
    A separate thread to continuously monitor the health of all primary shards.
    """
    def __init__(self, router, interval: int = 10):
        super().__init__()
        self.daemon = True
        self.router = router
        self.interval = interval
        self.running = True

    def run(self):
        while self.running:
            for primary_port, primary_shard in list(self.router.primaries.items()):
                if not primary_shard.connect():
                    print(f"\n--- Heartbeat: Primary shard at port {primary_port} is down! Initiating recovery. ---")
                    self.router.handle_failure(primary_port) 
            for replica_port, replica_shard in list(self.router.replicas.items()):
                if not replica_shard.connect():
                    print(f"\n--- Heartbeat: Replica shard at port {replica_port} is down! Initiating recovery. ---")
                    self.router.handle_replica_failure(replica_port)
            time.sleep(self.interval)

    def stop(self):
        self.running = False