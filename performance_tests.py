#!/usr/bin/env python
"""
Performance testing for Apache Kafka.

This script runs throughput and latency tests for both Kafka producers and consumers.

Run with:
- python performance_tests.py
"""

import time
import statistics
import json
import uuid
import random
import argparse
from kafka import KafkaProducer, KafkaConsumer

from config import get_kafka_config


# --- HELPER FUNCTIONS ---

def generate_sample_data(size_bytes=1024):
    """Generate random data of approximately the specified size."""
    base_data = {
        'id': str(uuid.uuid4()),
        'timestamp': time.time(),
        'category': random.choice(['A', 'B', 'C', 'D', 'E']),
        'values': []
    }

    # Fill with random values to reach target size
    current_size = len(json.dumps(base_data))
    while current_size < size_bytes:
        base_data['values'].append(random.random())
        current_size = len(json.dumps(base_data))

    return base_data


# ===== KAFKA PERFORMANCE TESTING =====

def test_kafka_producer_performance(bootstrap_servers, topic, num_messages, message_size):
    """Test Kafka producer throughput and latency."""
    print(f"Testing Kafka producer performance with {num_messages} messages of ~{message_size} bytes each...")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3,
        retry_backoff_ms=1000,
        request_timeout_ms=30000,
        linger_ms=5,
        batch_size=16384,
        compression_type='gzip'
    )

    latencies = []
    start_time = time.time()

    try:
        for i in range(num_messages):
            data = generate_sample_data(message_size)
            partition_key = data['category'].encode('utf-8')

            msg_start = time.time()
            future = producer.send(topic, key=partition_key, value=data)
            future.get(timeout=10)
            latency = time.time() - msg_start
            latencies.append(latency * 1000)  # ms

            if (i + 1) % 100 == 0 or i == 0:
                print(f"  Sent {i + 1}/{num_messages} messages")

    finally:
        producer.flush()
        producer.close()

    total_time = time.time() - start_time
    throughput = num_messages / total_time if total_time > 0 else 0

    if not latencies:
        return {
            'throughput_msgs_per_sec': 0,
            'avg_latency_ms': 0,
            'p95_latency_ms': 0,
            'p99_latency_ms': 0,
            'total_time_sec': total_time
        }

    return {
        'throughput_msgs_per_sec': throughput,
        'avg_latency_ms': statistics.mean(latencies),
        'p95_latency_ms': sorted(latencies)[int(len(latencies) * 0.95)],
        'p99_latency_ms': sorted(latencies)[int(len(latencies) * 0.99)],
        'total_time_sec': total_time
    }


def test_kafka_consumer_performance(bootstrap_servers, topic, group_id, max_messages):
    """Test Kafka consumer throughput and processing latency."""
    print(f"Testing Kafka consumer performance with up to {max_messages} messages...")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        max_poll_records=500,
        fetch_max_wait_ms=500,
        consumer_timeout_ms=10000  # Stop iterating after 10s of no new messages
    )

    start_time = time.time()
    message_count = 0
    processing_times = []

    try:
        for message in consumer:
            msg_start = time.time()
            _ = message.value  # Simulate minimal processing
            processing_time = time.time() - msg_start
            processing_times.append(processing_time * 1000)  # ms

            message_count += 1

            if message_count % 100 == 0 or message_count == 1:
                print(f"  Processed {message_count}/{max_messages} messages")

            if message_count >= max_messages:
                break

    finally:
        consumer.close()

    total_time = time.time() - start_time
    throughput = message_count / total_time if total_time > 0 else 0

    if not processing_times:
        return {
            'throughput_msgs_per_sec': 0,
            'avg_processing_ms': 0,
            'p95_processing_ms': 0,
            'total_time_sec': total_time,
            'messages_processed': message_count
        }

    return {
        'throughput_msgs_per_sec': throughput,
        'avg_processing_ms': statistics.mean(processing_times),
        'p95_processing_ms': sorted(processing_times)[int(len(processing_times) * 0.95)],
        'total_time_sec': total_time,
        'messages_processed': message_count
    }


# ===== RUN PERFORMANCE TESTS =====

def run_performance_tests():
    """Run producer and consumer performance tests for Kafka."""
    print("\n====== KAFKA PERFORMANCE TESTING ======")

    num_messages = 1000   # Adjust as needed
    message_size = 1024   # 1 KB per message
    kafka_topic = 'perf-test'

    kafka_config = get_kafka_config()

    # === PRODUCER TEST ===
    print("\n--- Producer Performance Test ---")
    producer_results = test_kafka_producer_performance(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        topic=kafka_topic,
        num_messages=num_messages,
        message_size=message_size
    )

    # === CONSUMER TEST ===
    print("\n--- Consumer Performance Test ---")
    print("Waiting a moment for messages to be fully available...")
    time.sleep(3)

    consumer_results = test_kafka_consumer_performance(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        topic=kafka_topic,
        group_id='perf-test-group',
        max_messages=num_messages
    )

    # === PRINT RESULTS ===
    print("\n===== PERFORMANCE RESULTS =====")
    print(f"Message size: {message_size} bytes | Message count: {num_messages}")

    print("\n--- Producer Results ---")
    for key, value in producer_results.items():
        print(f"  {key}: {value:.2f}" if isinstance(value, float) else f"  {key}: {value}")

    print("\n--- Consumer Results ---")
    for key, value in consumer_results.items():
        print(f"  {key}: {value:.2f}" if isinstance(value, float) else f"  {key}: {value}")

    print("\nPerformance tests completed.")

    return {
        'producer': producer_results,
        'consumer': consumer_results
    }


def main():
    """Run Kafka performance tests."""
    parser = argparse.ArgumentParser(description='Kafka performance tests')
    parser.parse_args()

    run_performance_tests()


if __name__ == '__main__':
    main()
