import hashlib

class ConsistentHasher:
    """
    Implements a simple consistent hashing ring.
    """
    def __init__(self, nodes: list[int], replicas: int = 100):
        """
        Initializes the consistent hashing ring.
        """
        self.ring = {}
        self.sorted_keys = []
        self.replicas = replicas
        for node in nodes:
            self.add_node(node)

    def add_node(self, node: int):
        """
        Adds a new node (shard) to the consistent hashing ring.
        """
        for i in range(self.replicas):
            virtual_node_key = f"{node}-{i}"
            hash_val = self._hash(virtual_node_key)
            self.ring[hash_val] = node
        self.sorted_keys = sorted(self.ring.keys())
        print(f"Node {node} added to the consistent hashing ring.")

    def remove_node(self, node: int):
        """
        Removes a node (shard) from the consistent hashing ring.
        """
        for i in range(self.replicas):
            virtual_node_key = f"{node}-{i}"
            hash_val = self._hash(virtual_node_key)
            del self.ring[hash_val]
        self.sorted_keys = sorted(self.ring.keys())
        print(f"Node {node} removed from the consistent hashing ring.")

    def replace_node(self, old_node: int, new_node: int):
        """
        Replaces a node in the ring, preserving its hash positions.
        Helpful for failover to prevent re-sharding.
        """
        for hash_val, node in self.ring.items():
            if node == old_node:
                self.ring[hash_val] = new_node
        print(f"Node {old_node} replaced with {new_node} in the consistent hashing ring.")

    def get_node(self, key: str) -> int:
        """
        Returns the appropriate node (shard) for a given key.
        """
        if not self.ring:
            return None

        key_hash = self._hash(key)
        
        for node_hash in self.sorted_keys:
            if key_hash <= node_hash:
                return self.ring[node_hash]
        
        return self.ring[self.sorted_keys[0]]

    def _hash(self, value: str) -> int:
        """
        A simple hashing function using SHA-256.
        """
        return int(hashlib.sha256(value.encode()).hexdigest(), 16) % (2**32)