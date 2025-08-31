import subprocess
from config import settings

class DockerManager:
    """
    A utility class to abstract all interactions with the Docker CLI.
    """

    def stop_container(self, container_name: str) -> bool:
        """Stops a running Docker container."""
        print(f"--- Stopping container: {container_name} ---")
        try:
            subprocess.run(["docker", "stop", container_name], check=True, capture_output=True)
            return True
        except subprocess.CalledProcessError as e:
            print(f"Error stopping container {container_name}: {e.stderr.decode()}")
            return False

    def start_container(self, container_name: str) -> bool:
        """Starts a stopped Docker container."""
        print(f"--- Starting container: {container_name} ---")
        try:
            subprocess.run(["docker", "start", container_name], check=True, capture_output=True)
            return True
        except subprocess.CalledProcessError as e:
            print(f"Error starting container {container_name}: {e.stderr.decode()}")
            return False

    def create_new_replica(self, new_replica_port: int) -> str:
        """
        Creates a new PostgreSQL container to act as a dynamic replica.
        """
        new_container_name = f"postgres-dynamic-replica-{new_replica_port}"
        print(f"--- Creating new replica container: {new_container_name} ---")

        subprocess.run(["docker", "rm", "-f", new_container_name], check=False, capture_output=True)

        try:
            docker_cmd = [
                "docker", "run", "-d",
                "--name", new_container_name,
                "-p", f"{new_replica_port}:5432",
                "-e", f"POSTGRES_DB={getattr(settings, 'POSTGRES_DB', 'kvstore')}",
                "-e", f"POSTGRES_USER={getattr(settings, 'POSTGRES_USER', 'user')}",
                "-e", f"POSTGRES_PASSWORD={getattr(settings, 'POSTGRES_PASSWORD', 'password')}",
                "--label", "com.docker.compose.project=distributed-kvstore",
                "--label", "com.docker.compose.service=dynamic-replica",
                "--network", "distributed-kvstore_kvstore-network",
                "postgres:15-alpine"
            ]
            subprocess.run(docker_cmd, check=True, capture_output=True)
            return new_container_name
        except subprocess.CalledProcessError as e:
            print(f"Error creating new Docker replica: {e.stderr.decode()}")
            return None