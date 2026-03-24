"""
Configuration settings for Kafka.
"""

KAFKA_CONFIG = {
    # Port 29092 is the external-facing listener exposed by Docker to the host machine.
    # If you are running Kafka locally via Homebrew on macOS, change this to 'localhost:9092'.
    'bootstrap_servers': ['localhost:29092'],
    'topic': 'data-stream',
    'group_id': 'data-processing-group',
    'client_id': 'kafka-python-client',
    'analytics_topic': 'analytics'
}


def get_kafka_config():
    """Returns the Kafka configuration settings."""
    return KAFKA_CONFIG
