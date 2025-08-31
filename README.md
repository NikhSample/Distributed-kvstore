# Distributed Key-Value Store

A simple, distributed key-value store built with Python and FastAPI. It uses sharding and replication for scalability and fault tolerance.

## Features

  * **Sharding & Replication:** Distributes data across multiple nodes with replicas.
  * **Automated Failover:** Automatically recovers from primary node failures.
  * **REST API:** Simple API for GET, POST, and DELETE operations.

## How to Run

1.  **Generate Config & Start Services:**

    ```bash
    python3 gen_config.py 3
    docker-compose up -d --build
    ```

2.  **Install Dependencies:**

    ```bash
    pip install -r requirements.txt
    ```

3.  **Run the App:**

    ```bash
    uvicorn main:app --reload
    ```

The API will be available at `http://127.0.0.1:8000`.