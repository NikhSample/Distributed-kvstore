import threading
import time

class CleanupWorker(threading.Thread):
    """
    A separate thread to periodically run cleanup/compaction on all shards.
    """
    def __init__(self, router, interval: int):
        super().__init__()
        self.daemon = True
        self.router = router
        self.interval = interval
        self.running = True

    def run(self):
        print(f"Cleanup worker started. Will run every {self.interval} seconds.")
        time.sleep(20)
        while self.running:
            for _ in range(self.interval):
                if not self.running:
                    break
                time.sleep(1)
            self.router.cleanup_all_shards()

    def stop(self):
        self.running = False