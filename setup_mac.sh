#!/bin/bash
# Setup script for Kafka Lab on macOS with virtual environment

echo "=== Setting up Kafka Lab for macOS ==="

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "Docker is not installed. Please install Docker Desktop for Mac first."
    echo "Download from: https://www.docker.com/products/docker-desktop"
    exit 1
fi

# Check if Homebrew is installed
if ! command -v brew &> /dev/null; then
    echo "Homebrew is not installed. Installing Homebrew..."
    /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
else
    echo "Homebrew is already installed."
fi

# Install Python if not already installed
if ! command -v python3 &> /dev/null; then
    echo "Python 3 is not installed. Installing Python 3..."
    brew install python
else
    echo "Python 3 is already installed."
fi

# Set up virtual environment
echo "Setting up Python virtual environment..."
if [ -d "venv" ]; then
    echo "Virtual environment already exists. Recreate it? (y/n)"
    read RECREATE_VENV
    if [[ $RECREATE_VENV == "y" || $RECREATE_VENV == "Y" ]]; then
        echo "Removing existing virtual environment..."
        rm -rf venv
        python3 -m venv venv
        echo "Virtual environment recreated."
    else
        echo "Using existing virtual environment."
    fi
else
    python3 -m venv venv
    echo "Virtual environment created."
fi

# Activate virtual environment
echo "Activating virtual environment..."
source venv/bin/activate

# Install Python dependencies
echo "Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt

# Install Kafka via Homebrew (alternative to Docker on macOS)
echo "Installing Kafka with Homebrew..."
brew install kafka

# Create activation script
echo "Creating lab activation script..."
cat > activate_lab.sh << 'EOF'
#!/bin/bash
# Script to activate the virtual environment and start Kafka services

source venv/bin/activate

# Check if services are already running
if lsof -i:9092 > /dev/null || lsof -i:2181 > /dev/null; then
    echo "Kafka and/or ZooKeeper services are already running."
    echo "Do you want to stop them and restart? (y/n)"
    read RESTART_SERVICES
    if [[ $RESTART_SERVICES == "y" || $RESTART_SERVICES == "Y" ]]; then
        echo "Stopping Kafka and ZooKeeper..."
        pkill -f kafka
        pkill -f zookeeper
        sleep 5
    else
        echo "Using existing Kafka and ZooKeeper services."
    fi
fi

# Start ZooKeeper if not running
if ! lsof -i:2181 > /dev/null; then
    echo "Starting ZooKeeper..."
    zookeeper-server-start /usr/local/etc/kafka/zookeeper.properties > /dev/null 2>&1 &
    echo "Waiting for ZooKeeper to start..."
    sleep 10
else
    echo "ZooKeeper is already running."
fi

# Start Kafka if not running
if ! lsof -i:9092 > /dev/null; then
    echo "Starting Kafka..."
    kafka-server-start /usr/local/etc/kafka/server.properties > /dev/null 2>&1 &
    echo "Waiting for Kafka to start..."
    sleep 10
else
    echo "Kafka is already running."
fi

echo ""
echo "=== Lab Environment is Ready ==="
echo ""
echo "Virtual environment is activated and Kafka services are running."
echo "You can now run the Python examples."
echo ""
echo "To deactivate the virtual environment when done, type: deactivate"
echo "To stop the services when done, run: ./stop_lab.sh"
echo ""
EOF

# Create stop script
echo "Creating lab stop script..."
cat > stop_lab.sh << 'EOF'
#!/bin/bash
# Script to stop all lab services

echo "Stopping Kafka and ZooKeeper..."
pkill -f kafka
pkill -f zookeeper

echo "All services have been stopped."
echo "To restart the lab environment, run: source ./activate_lab.sh"
EOF

chmod +x activate_lab.sh
chmod +x stop_lab.sh

echo ""
echo "=== Setup completed ==="
echo ""
echo "To start the lab environment:"
echo "  source ./activate_lab.sh"
echo ""
echo "To stop the lab environment when done:"
echo "  ./stop_lab.sh"
echo ""
echo "Would you like to start the lab environment now? (y/n)"
read START_LAB

if [[ $START_LAB == "y" || $START_LAB == "Y" ]]; then
    source ./activate_lab.sh
else
    echo "Lab environment not started. You can start it later using the command above."
    echo "Don't forget to activate the virtual environment with: source venv/bin/activate"
fi
