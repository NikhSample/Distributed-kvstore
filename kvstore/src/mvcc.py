import psycopg2
from psycopg2.extras import execute_values
from config import settings
import datetime
from typing import List, Tuple

class MVCC:
    """
    A simplified Multi-Version Concurrency Control (MVCC) key-value store.
    It uses a single PostgreSQL table to store multiple versions of data.
    """
    
    def __init__(self, db_port: int):
        """Initializes the database connection."""
        self.db_port = db_port
        self.conn = None
        self.cursor = None

    def connect(self):
        """Establishes a connection to the PostgreSQL database."""
        try:
            self.conn = psycopg2.connect(
                host=settings.DB_HOST,
                port=self.db_port,
                database=settings.DB_NAME,
                user=settings.DB_USER,
                password=settings.DB_PASSWORD
            )
            self.cursor = self.conn.cursor()
            print(f"Successfully connected to the database at port {self.db_port}.")
            return True
        except psycopg2.OperationalError as e:
            print(f"Error: Could not connect to the database at port {self.db_port}. {e}")
            return False

    def close(self):
        """Closes the database connection."""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
        print(f"Database connection to port {self.db_port} closed.")

    def init_db(self):
        """Initializes the kvstore table if it doesn't exist."""
        try:
            self.cursor.execute("""
                CREATE TABLE IF NOT EXISTS kvstore (
                    key TEXT NOT NULL,
                    value TEXT,
                    timestamp TIMESTAMPTZ NOT NULL,
                    is_deleted BOOLEAN NOT NULL DEFAULT FALSE
                );
            """)
            self.conn.commit()
            print(f"Database table on port {self.db_port} initialized successfully.")
        except Exception as e:
            print(f"Error initializing database on port {self.db_port}: {e}")
            self.conn.rollback()

    def get(self, key):
        """
        Retrieves the latest non-deleted value for a given key.
        """
        try:
            self.cursor.execute(
                "SELECT value FROM kvstore WHERE key = %s AND is_deleted = FALSE ORDER BY timestamp DESC LIMIT 1",
                (key,)
            )
            result = self.cursor.fetchone()
            return result[0] if result else None
        except Exception as e:
            print(f"Error getting key '{key}' from port {self.db_port}: {e}")
            return None
    
    def get_all_data(self) -> List[Tuple[str, str, bool]]:
        """
        Retrieves all non-deleted data from the kvstore table.
        helper to debug
        """
        try:
            self.cursor.execute(
                "SELECT key, value, is_deleted FROM kvstore WHERE is_deleted = FALSE"
            )
            return self.cursor.fetchall()
        except Exception as e:
            print(f"Error getting all data from port {self.db_port}: {e}")
            return []

    def put(self, key, value):
        """
        Inserts a new version of a key-value pair.
        append only to support MVCC
        """
        try:
            timestamp = datetime.datetime.now(datetime.timezone.utc)
            self.cursor.execute(
                "INSERT INTO kvstore (key, value, timestamp) VALUES (%s, %s, %s)",
                (key, value, timestamp)
            )
            self.conn.commit()
            return True
        except Exception as e:
            print(f"Error putting key '{key}' on port {self.db_port}: {e}")
            self.conn.rollback()
            return False
    
    def put_batch(self, items: List[Tuple[str, str]]):
        """
        Inserts a batch of key-value pairs in a single transaction.
        """
        try:
            now = datetime.datetime.now(datetime.timezone.utc)
            data_to_insert = [(key, value, now) for key, value in items]

            execute_values(
                self.cursor,
                "INSERT INTO kvstore (key, value, timestamp) VALUES %s",
                data_to_insert
            )
            self.conn.commit()
            print(f"Successfully batch-inserted {len(items)} items on port {self.db_port}.")
            return True
        except Exception as e:
            print(f"Error during batch put on port {self.db_port}: {e}")
            self.conn.rollback()
            return False

    def delete(self, key):
        """
        Performs a soft delete by marking the latest version as deleted.
        This leaves a tombstone record
        """
        try:
            self.cursor.execute(
                "UPDATE kvstore SET is_deleted = TRUE WHERE key = %s AND is_deleted = FALSE",
                (key,)
            )
            self.conn.commit()
            return True
        except Exception as e:
            print(f"Error deleting key '{key}' from port {self.db_port}: {e}")
            self.conn.rollback()
            return False
        
    def compact_data(self, retention_period_hours: int):
        """
        Perform data compaction. It permanently deletes:
        1. Tombstone records older than the retention period.
        2. Old data versions that are NOT the latest for their key AND are older
           than the retention period.
        """
        if retention_period_hours <= 0:
            print("Cleanup skipped: retention period must be greater than 0.")
            return 0
        
        try:
            cutoff_timestamp = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=retention_period_hours)
            
            # Using CTE to find the latest version of each key
            query = """
                WITH latest_versions AS (
                    SELECT key, MAX(timestamp) as max_ts
                    FROM kvstore
                    GROUP BY key
                )
                DELETE FROM kvstore k
                WHERE 
                    (k.is_deleted = TRUE AND k.timestamp < %s)
                    OR
                    (k.timestamp < %s AND k.timestamp != (SELECT max_ts FROM latest_versions lv WHERE lv.key = k.key));
            """
            
            self.cursor.execute(query, (cutoff_timestamp, cutoff_timestamp))
            deleted_rows = self.cursor.rowcount
            self.conn.commit()
            if deleted_rows > 0:
                print(f"Cleanup complete on port {self.db_port}. Removed {deleted_rows} old or deleted version(s).")
            return deleted_rows
        except Exception as e:
            print(f"Error during cleanup on port {self.db_port}: {e}")
            self.conn.rollback()
            return 0
