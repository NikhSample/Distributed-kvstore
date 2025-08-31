import time
import random
import psycopg2
import subprocess
import threading
from collections import defaultdict
from typing import Dict, List, Tuple
from config import settings
from .mvcc import MVCC
from ..utils.hash import ConsistentHasher
from ..utils.heartbeat import HeartbeatMonitor
from ..utils.cleanup import CleanupWorker
from ..utils.docker_manager import DockerManager

class ShardRouter:
    """
    Routes requests to the correct database shard based on a hashing function.
    It manages the connections to all shards and provides a unified interface.
    """
    def __init__(self):
        self.primaries: Dict[int, MVCC] = {}
        self.replicas: Dict[int, MVCC] = {}
        self.primary_to_replica_map: Dict[int, int] = {}
        self.consistent_hasher = ConsistentHasher(nodes=settings.SHARD_PORTS)
        self.init_shards()
        
        self.heartbeat_monitor = HeartbeatMonitor(self, interval=settings.HEARTBEAT_INTERVAL_SECONDS)
        self.heartbeat_monitor.start()
        self.cleanup_worker = CleanupWorker(self, interval=settings.CLEANUP_INTERVAL_SECONDS)
        self.cleanup_worker.start()
        self.docker_manager = DockerManager()

    def init_shards(self):
        """Initializes and connects to all database primaries and replicas."""
        for i, port in enumerate(settings.SHARD_PORTS):
            self.primaries[port] = MVCC(db_port=port)
            self.primaries[port].connect()
            self.primaries[port].init_db()
        
            if i < len(settings.REPLICA_PORTS):
                replica_port = settings.REPLICA_PORTS[i]
                self.replicas[replica_port] = MVCC(db_port=replica_port)
                self.replicas[replica_port].connect()
                self.replicas[replica_port].init_db()
                self.primary_to_replica_map[port] = replica_port

    def cleanup_all_shards(self):
        """Runs cleanup on all primary and replica shards using the configured retention period."""
        print("\n--- Running cleanup across all shards ---")
        retention_hours = settings.DATA_RETENTION_HOURS
        total_cleaned = 0
        all_shards = list(self.primaries.values()) + list(self.replicas.values())
        for shard in all_shards:
            if shard.connect():
                total_cleaned += shard.compact_data(retention_hours)
        print(f"--- Cleanup finished. Total records removed: {total_cleaned} ---")            

    def get_primary(self, key: str) -> MVCC:
        """Returns the primary shard instance for a given key using consistent hashing."""
        shard_port = self.consistent_hasher.get_node(key)
        if shard_port in self.primaries:
            return self.primaries[shard_port]
        raise ConnectionError(f"Primary shard at port {shard_port} is not available.")

    def get_replica(self, primary_port: int) -> MVCC:
        """Returns the replica instance for a given primary."""
        if primary_port in self.primary_to_replica_map:
            replica_port = self.primary_to_replica_map[primary_port]
            if replica_port in self.replicas:
                return self.replicas[replica_port]
        return None

    def get(self, key: str):
        """Routes a get request to the correct shard."""
        shard_port = self.consistent_hasher.get_node(key)
        
        if shard_port in self.primaries and self.primaries[shard_port].connect():
            return self.primaries[shard_port].get(key)
        
        if shard_port in self.primary_to_replica_map:
            replica_port = self.primary_to_replica_map[shard_port]
            if replica_port in self.replicas and self.replicas[replica_port].connect():
                print(f"Primary at port {shard_port} is down. Reading '{key}' from replica at port {replica_port}.")
                return self.replicas[replica_port].get(key)
        
        print("Error: Primary and replica are down. Could not retrieve data.")
        return None

    def put(self, key: str, value: str):
        """Routes a put request to the correct primary and replicates to its replica."""
        primary_shard = self.get_primary(key)
        
        success = primary_shard.put(key, value)
        if not success:
            return False
            
        replica_shard = self.get_replica(primary_shard.db_port)
        if replica_shard:
            try:
                replica_shard.put(key, value)
            except Exception as e:
                print(f"Replication failed for key '{key}'. {e}")
                return False
        return True

    def put_batch(self, items: List[Tuple[str, str]]):
        """
        Routes a batch of write requests to the correct shards.
        """
        shard_batches = defaultdict(list)
        for key, value in items:
            primary_shard_port = self.consistent_hasher.get_node(key)
            shard_batches[primary_shard_port].append((key, value))

        all_successful = True
        for port, batch in shard_batches.items():
            primary_shard = self.primaries.get(port)
            if not primary_shard:
                print(f"Error: Could not find primary shard for port {port}. Batch failed for this shard.")
                all_successful = False
                continue

            # Write the batch to the primary
            if not primary_shard.put_batch(batch):
                all_successful = False
                continue

            # Replicate the same batch to the replica
            replica_shard = self.get_replica(port)
            if replica_shard:
                if not replica_shard.put_batch(batch):
                    print(f"Warning: Primary write succeeded but replication failed for port {port}")
                    all_successful = False
        
        return all_successful 

    def delete(self, key: str):
        """Routes a delete request to the correct primary and replicates to its replica."""
        primary_shard = self.get_primary(key)
        
        success = primary_shard.delete(key)
        if not success:
            return False
            
        replica_shard = self.get_replica(primary_shard.db_port)
        if replica_shard:
            try:
                replica_shard.delete(key)
            except Exception as e:
                print(f"Replication failed for key '{key}'. {e}")
                return False
        return True
    
    def close_all(self):
        """Closes all shard connections and stops background threads."""
        self.heartbeat_monitor.stop()
        self.cleanup_worker.stop()
        self.heartbeat_monitor.join()
        self.cleanup_worker.join()
        for shard in self.primaries.values():
            shard.close()
        for shard in self.replicas.values():
            shard.close()

    def handle_failure(self, failed_primary_port: int):
        """
        Handles the failover process when a primary shard is detected as down.
        Promotes the replica, removes the old primary, and adds a new replica.
        """
        if failed_primary_port not in self.primary_to_replica_map:
            print(f"Could not find a valid replica for the failed primary at port {failed_primary_port}. Failover aborted.")
            if failed_primary_port in self.primaries:
                 self.consistent_hasher.remove_node(failed_primary_port)
                 del self.primaries[failed_primary_port]
            return

        replica_to_promote_port = self.primary_to_replica_map[failed_primary_port]
        new_primary_shard = self.replicas[replica_to_promote_port]
        
        new_primary_shard.connect()

        new_primary_port = new_primary_shard.db_port

        self.consistent_hasher.replace_node(failed_primary_port, new_primary_port)

        del self.primaries[failed_primary_port]
        self.primaries[new_primary_port] = new_primary_shard
        del self.replicas[replica_to_promote_port]
        del self.primary_to_replica_map[failed_primary_port]

        print(f"Failover complete: Replica at port {replica_to_promote_port} promoted to new primary at port {new_primary_port}.")

        print(f"Creating a new replica for the new primary at port {new_primary_port} and syncing data...")
        
        new_replica_port = max(list(self.primaries.keys()) + list(self.replicas.keys())) + 1

        try:
            new_container_name = self.docker_manager.create_new_replica(new_replica_port)
            if not new_container_name:
                print(f"Failed to create a new Docker replica at port {new_replica_port}.")
                return
            new_replica_shard = MVCC(db_port=new_replica_port)
            retries = 10
            for i in range(retries):
                time.sleep(2) 
                if new_replica_shard.connect():
                    new_replica_shard.init_db()
                    
                    data_to_sync = new_primary_shard.get_all_data()
                    for key, value, is_deleted in data_to_sync:
                        if is_deleted:
                            new_replica_shard.delete(key)
                        else:
                            new_replica_shard.put(key, value)
                    
                    self.replicas[new_replica_port] = new_replica_shard
                    self.primary_to_replica_map[new_primary_port] = new_replica_port
                    print(f"New replica ({new_container_name}) created and synced at port {new_replica_port}.")
                    return
            
            print(f"Failed to connect to the new replica at port {new_replica_port} after {retries} retries.")
            print("The system is now running with a single primary and no replica for this shard.")

        except subprocess.CalledProcessError as e:
            print(f"Error creating new Docker replica: {e.Error} - {e.stderr}")

    def handle_replica_failure(self, failed_replica_port: int):
        """
        Handles the recovery process for a failed replica.
        """
        primary_port_for_failed_replica = None
        # Find which primary this dead replica belonged to
        for p_port, r_port in self.primary_to_replica_map.items():
            if r_port == failed_replica_port:
                primary_port_for_failed_replica = p_port
                break

        if primary_port_for_failed_replica is None:
            print(f"Error: Could not find a primary for the failed replica at {failed_replica_port}. Recovery aborted.")
            if failed_replica_port in self.replicas:
                del self.replicas[failed_replica_port]
            return

        primary_shard = self.primaries.get(primary_port_for_failed_replica)
        if not primary_shard or not primary_shard.connect():
            print(f"Primary shard at {primary_port_for_failed_replica} is also down. Cannot recover replica at this time.")
            return

        print(f"Primary for failed replica is at port {primary_port_for_failed_replica}. Provisioning new replica...")
        del self.replicas[failed_replica_port]

        new_replica_port = max(list(self.primaries.keys()) + list(self.replicas.keys())) + 1

        self.consistent_hasher.replace_node(failed_replica_port, new_replica_port)

        try:
            new_container_name = self.docker_manager.create_new_replica(new_replica_port)
            if not new_container_name:
                print(f"Failed to create a new Docker replica at port {new_replica_port}.")
                return
            new_replica_shard = MVCC(db_port=new_replica_port)
            retries = 10
            for i in range(retries):
                time.sleep(2)
                if new_replica_shard.connect():
                    new_replica_shard.init_db()
                    
                    # Synchronize data from the primary to the new replica
                    data_to_sync = primary_shard.get_all_data()
                    for key, value, is_deleted in data_to_sync:
                        if is_deleted: new_replica_shard.delete(key)
                        else: new_replica_shard.put(key, value)
                    
                    self.replicas[new_replica_port] = new_replica_shard
                    self.primary_to_replica_map[primary_port_for_failed_replica] = new_replica_port
                    print(f"New replica ({new_container_name}) created and synced at port {new_replica_port}.")
                    return
            
            print(f"Failed to connect to the new replica at port {new_replica_port} after {retries} retries.")

        except subprocess.CalledProcessError as e:
            print(f"Error creating new Docker replica: {e.stderr.decode()}")        

    def inspect_shards(self):
        primary_data = {}
        for port, shard in self.primaries.items():
            if shard.connect():
                with shard.conn.cursor() as cursor:
                    cursor.execute("SELECT key, value FROM kvstore WHERE is_deleted = FALSE ORDER BY key;")
                    primary_data[str(port)] = dict(cursor.fetchall())
            else:
                primary_data[str(port)] = "OFFLINE"

        replica_data = {}
        for port, shard in self.replicas.items():
            if shard.connect():
                with shard.conn.cursor() as cursor:
                    cursor.execute("SELECT key, value FROM kvstore WHERE is_deleted = FALSE ORDER BY key;")
                    replica_data[str(port)] = dict(cursor.fetchall())
            else:
                replica_data[str(port)] = "OFFLINE"
        
        return {"primaries": primary_data, "replicas": replica_data}