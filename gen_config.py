import argparse

def generate_docker_compose(n: int):
    """Generates the docker-compose.yml file."""

    content = """version: '3.8'

services:
"""
    for i in range(n):
        port = 5432 + i
        content += f"""
  postgres-db-{i}:
    image: postgres:15-alpine
    container_name: postgres-db-{i}
    restart: always
    ports:
      - "{port}:5432"
    env_file:
      - .env
    environment:
      - DB_PORT={port}
    volumes:
      - postgres_data_{i}:/var/lib/postgresql/data
    networks:
      - kvstore-network
"""
    for i in range(n):
        port = 5442 + i
        content += f"""
  postgres-replica-{i}:
    image: postgres:15-alpine
    container_name: postgres-replica-{i}
    restart: always
    ports:
      - "{port}:5432"
    env_file:
      - .env
    environment:
      - DB_PORT={port}
    volumes:
      - postgres_replica_data_{i}:/var/lib/postgresql/data
    networks:
      - kvstore-network
"""
    content += "\nvolumes:\n"
    for i in range(n):
        content += f"  postgres_data_{i}:\n"
    for i in range(n):
        content += f"  postgres_replica_data_{i}:\n"

    content += """
networks:
  kvstore-network:
    driver: bridge
"""
    return content

def generate_env_file(n: int):
    """Generates the content for the .env file."""
    
    shard_ports = ",".join([str(5432 + i) for i in range(n)])
    replica_ports = ",".join([str(5442 + i) for i in range(n)])

    content = f"""DB_HOST=localhost
DB_PORT=5432
DB_NAME=kvstore
DB_USER=user
DB_PASSWORD=password
POSTGRES_DB=kvstore
POSTGRES_USER=user
POSTGRES_PASSWORD=password

SHARD_PORTS={shard_ports}
REPLICA_PORTS={replica_ports}
"""
    return content

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Docker Compose and .env files for a distributed key-value store.")
    parser.add_argument("n", type=int, help="The number of primary/replica shards to create.")
    args = parser.parse_args()

    if args.n <= 0:
        print("Error: Number of shards (n) must be a positive integer.")
    else:
        docker_compose_content = generate_docker_compose(args.n)
        env_file_content = generate_env_file(args.n)

        with open("docker-compose.yml", "w") as f:
            f.write(docker_compose_content)
        with open(".env", "w") as f:
            f.write(env_file_content)

        print(f"Successfully generated docker and env files for {args.n} shards.")