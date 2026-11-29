# FastAPI Beyond CRUD 

This is the source code for the [FastAPI Beyond CRUD](https://youtube.com/playlist?list=PLEt8Tae2spYnHy378vMlPH--87cfeh33P&si=rl-08ktaRjcm2aIQ) course. The course focuses on FastAPI development concepts that go beyond the basic CRUD operations.

For more details, visit the project's [website](https://jod35.github.io/fastapi-beyond-crud-docs/site/).

## Table of Contents

1. [Getting Started](#getting-started)
2. [Prerequisites](#prerequisites)
3. [Project Setup](#project-setup)
4. [Running the Application](#running-the-application)
5. [Running Tests](#running-tests)
6. [Contributing](#contributing)

## Getting Started
Follow the instructions below to set up and run your FastAPI project.

### Prerequisites
Ensure you have the following installed:

- Python >= 3.10
- PostgreSQL
- Redis

### Project Setup
1. Clone the project repository:
    ```bash
    git clone https://github.com/jod35/fastapi-beyond-CRUD.git
    ```
   
2. Navigate to the project directory:
    ```bash
    cd fastapi-beyond-CRUD/
    ```

3. Create and activate a virtual environment:
    ```bash
    python3 -m venv env
    source env/bin/activate
    ```

4. Install the required dependencies:
    ```bash
    pip install -r requirements.txt
    ```

5. Set up environment variables by copying the example configuration:
    ```bash
    cp .env.example .env
    ```

6. Run database migrations to initialize the database schema:
    ```bash
    alembic upgrade head
    ```

7. Open a new terminal and ensure your virtual environment is active. Start the Celery worker (Linux/Unix shell):
    ```bash
    sh runworker.sh
    ```

8. In another terminal, using the same database and Redis configuration as the API and worker, start the Outbox dispatcher:
    ```bash
    python -m src.outbox.dispatcher
    ```
    Registration and resend persist verification intent before responding. The worker looks up the current unverified account and generates a fresh link at delivery time. SMTP may send twice if it accepts the message but the worker crashes before recording the receipt. Cache invalidation happens immediately after commit and is retried in the background; retries only delete cache entries and their fill leases.
    After resolving a persistent delivery failure, replay the failed event by ID with `python -m src.outbox.dispatcher --replay <event-id>`. The worker and dispatcher both need to be running for delivery.

## Running the Application
Start the application:

```bash
uvicorn src:app --reload --no-proxy-headers
```
Authentication rate limits use the connection peer reported by the ASGI server. Keep proxy headers disabled unless a trusted reverse proxy replaces the incoming forwarding headers and direct access is blocked.

Alternatively, use the [WSL Docker Compose setup](docs/operations/deployment.md). Prepare a separate local env file from `.env.compose.example`, then start the isolated services through the Nginx loopback entry point:
```bash
docker compose -p booktrade-local --env-file .env.compose.local up --build --wait --scale web=2
```
## Running Tests
Run the tests using this command
```bash
pytest
```

## Contributing
I welcome contributions to improve the documentation! You can contribute [here](https://github.com/jod35/fastapi-beyond-crud-docs).
