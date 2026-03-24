# Kafka Lab

This repository contains practical examples and exercises for learning Apache Kafka. The lab is designed to cover the core concepts of Kafka with hands-on Python code.

## Prerequisites

- Python 3.6+
- Docker and Docker Compose
- Basic understanding of messaging systems

## Complete Setup Instructions (From Scratch)

### Step 1 — Install Python

#### Windows
1. Download the installer from [python.org](https://www.python.org/downloads/)
2. Run the installer and check **"Add Python to PATH"**
3. Verify the installation by opening Command Prompt and typing:
   ```
   python --version
   ```

#### macOS
```bash
brew install python
```
Or download from [python.org](https://www.python.org/downloads/)

#### Linux (Ubuntu/Debian)
```bash
sudo apt update
sudo apt install python3 python3-pip
```

### Step 2 — Install Docker and Docker Compose

#### Windows
1. Download [Docker Desktop for Windows](https://www.docker.com/products/docker-desktop)
2. Run the installer and follow the prompts — Docker Compose is included
3. Verify: `docker --version` and `docker compose --version`

#### macOS
1. Download [Docker Desktop for Mac](https://www.docker.com/products/docker-desktop)
2. Install and launch the application — Docker Compose is included
3. Verify: `docker --version` and `docker compose --version`

#### Linux (Ubuntu/Debian)
```bash
# Install Docker
sudo apt update
sudo apt install docker.io

# Start and enable Docker
sudo systemctl start docker
sudo systemctl enable docker

# Add your user to the docker group (allows running Docker without sudo)
sudo usermod -aG docker $USER
# Log out and back in for this to take effect

# Install Docker Compose v2 plugin (used by the 'docker compose' command)
sudo apt install docker-compose-plugin

# Verify
docker --version
docker compose version
```

### Step 3 — Clone the Repository

```bash
# If you have git installed:
git clone https://github.com/aysegulrana/kafka-lab-26spring.git
cd kafka-lab-26spring

# Alternatively, download and extract the zip file from the repository page
```

### Step 4 — Install Python Dependencies

```bash
# Option 1: Install globally
pip install -r requirements.txt

# Option 2: Virtual environment (recommended)
python -m venv venv
source venv/bin/activate    # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Step 5 — Start Kafka

Use Docker Compose regardless of your operating system:

```bash
# Start ZooKeeper and Kafka
docker compose up -d

# Wait about 30 seconds, then verify both containers are running
docker ps
```

You should see `zookeeper` and `kafka` in the list.

> **Port note:** `config.py` is pre-configured to connect on port `29092`. This is intentional — it is the external listener that Docker exposes to your host machine. Port `9092` is internal to the Docker network and cannot be reached from your Python scripts directly.

#### macOS only — fallback if Docker networking doesn't work

Some Mac users (especially on Apple Silicon) occasionally hit networking issues with Dockerized Kafka. If your producer can't connect after `docker compose up -d`, use the Homebrew-based setup script as an alternative:

```bash
chmod +x setup_mac.sh
./setup_mac.sh
```

This installs Kafka locally via Homebrew (no Docker needed), sets up a virtual environment, installs dependencies, and creates `activate_lab.sh` / `stop_lab.sh` helper scripts. Note that `brew install kafka` downloads a full Java runtime if you don't already have one, so this can take 5–10 minutes.

After setup, start the lab with:

```bash
source ./activate_lab.sh
```

## Running the Examples

Make sure your virtual environment is activated before running any examples:

```bash
source venv/bin/activate
```

### Kafka Producer

Sends 10 messages to the `data-stream` topic:

```bash
python kafka_examples.py producer
```

### Kafka Consumer

Reads and prints messages from the `data-stream` topic:

```bash
python kafka_examples.py consumer
```

Run this in a separate terminal window while the producer is running to see messages arrive in real time.

### Real-Time Analytics Pipeline

Demonstrates a full pipeline: a data source generates events, a processor aggregates them, and an analytics consumer displays results:

```bash
python kafka_examples.py analytics
```

Press `Ctrl+C` to stop after observing a few analytics snapshots.

### Performance Tests

Measures producer and consumer throughput and latency:

```bash
python performance_tests.py
```

## Commands to Copy

### Start / Stop Kafka

```bash
docker compose up -d       # start ZooKeeper + Kafka
docker compose down        # stop and remove containers
docker ps                  # check containers are running
```

### Activate Virtual Environment

```bash
source venv/bin/activate          # macOS / Linux
venv\Scripts\activate             # Windows
```

### Examples

```bash
python kafka_examples.py producer
python kafka_examples.py consumer
python kafka_examples.py analytics
python performance_tests.py
```

### Exercises

```bash
python exercises.py ex1_producer
python exercises.py ex1_consumer

python exercises.py ex2_producer
python exercises.py ex2_consumer
python exercises.py ex2_dlq_consumer

python exercises.py ex3

python exercises.py ex4_producer
python exercises.py ex4_consumer

python exercises.py ex5_producer
python exercises.py ex5_consumer
```

## Lab Exercises

Open `exercises_todo.py` to find the guided exercises. Each exercise includes a description and `TODO` comments for you to implement. The exercises cover:

- **Exercise 1 — Basic Producer/Consumer:** Produce 100 messages and consume them.
- **Exercise 2 — Dead Letter Queue:** Route failed messages to a secondary topic for later inspection.
- **Exercise 3 — Custom Partitioning:** Use message fields as partition keys to control routing.
- **Exercise 4 — Error Handling & Retry Logic:** Build resilient producers and consumers.
- **Challenge — Exactly-Once Processing:** Use Kafka transactions to prevent duplicate or lost messages.

## Lab Structure

| File | Description |
|---|---|
| `docker-compose.yml` | Docker configuration for ZooKeeper and Kafka |
| `setup_mac.sh` | Automated setup script for macOS |
| `activate_lab.sh` | Start the lab environment (macOS) |
| `stop_lab.sh` | Stop the lab environment (macOS) |
| `requirements.txt` | Python dependencies |
| `config.py` | Kafka configuration |
| `kafka_examples.py` | Producer, consumer, and analytics pipeline examples |
| `exercises.py` | Hands-on exercises with guided TODOs |
| `performance_tests.py` | Throughput and latency benchmarks |

## Key Concepts Covered

- **Topics and Partitions:** How Kafka organises data and achieves parallelism
- **Producers:** Publishing messages with keys, serialisation, and batching
- **Consumers and Consumer Groups:** Subscribing to topics, offset management, and group coordination
- **Real-Time Analytics:** Building a multi-stage streaming pipeline
- **Partitioning Strategy:** Routing messages to specific partitions using keys
- **Dead Letter Queue:** Handling unprocessable messages gracefully
- **Exactly-Once Semantics:** Using Kafka transactions to guarantee no duplicates or data loss
- **Fault Tolerance:** Retry logic, error handling, and replication

## Troubleshooting

### Docker: service not starting

```bash
# Check Docker status
systemctl status docker      # Linux
# Or restart Docker Desktop on macOS/Windows

# Check running containers
docker ps

# View container logs
docker logs kafka
docker logs zookeeper
```

### Port conflicts

```bash
# Check if ports 29092 or 2181 are already in use (macOS/Linux)
lsof -i:29092
lsof -i:2181

# Windows
netstat -ano | findstr 29092
netstat -ano | findstr 2181
```

### macOS: "NoBrokersAvailable" error

Edit `/usr/local/etc/kafka/server.properties` to ensure:

```
advertised.listeners=PLAINTEXT://localhost:9092
listeners=PLAINTEXT://0.0.0.0:9092
```

### Python: module not found

```bash
# Ensure dependencies are installed and the venv is active
source venv/bin/activate
pip install -r requirements.txt
```

## Cleanup

### Docker (Windows / Linux)

```bash
docker compose down
```

### macOS

```bash
./stop_lab.sh

# Or manually:
pkill -f kafka
pkill -f zookeeper
```

## Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [kafka-python Documentation](https://kafka-python.readthedocs.io/)
- [Docker Documentation](https://docs.docker.com/)
