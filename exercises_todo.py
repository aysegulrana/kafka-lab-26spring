#!/usr/bin/env python
"""
Kafka Lab — Exercises

The infrastructure (producer, consumer, config) is already set up for you.
Your job is to fill in the TODO lines.

Run each exercise:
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
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

from config import get_kafka_config


# ==============================================================================
# EXERCISE 1: Basic Producer / Consumer
#
# Goal: get 100 messages flowing end-to-end through a Kafka topic.
# ==============================================================================

def exercise_1_producer():
    config = get_kafka_config()
    topic = 'exercise-1'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"\n[Exercise 1 - Producer] Sending 100 messages to '{topic}'...")

    for i in range(100):
        message = {
            'id': i,
            'message': f'Hello Kafka! Message #{i}',
            'category': random.choice(['A', 'B', 'C']),
            'timestamp': datetime.now().isoformat()
        }

        # TODO: Send 'message' to 'topic' using producer.send()

        if (i + 1) % 10 == 0:
            print(f"  Sent {i + 1}/100 messages")

    # TODO: Flush the producer to ensure all buffered messages are actually sent

    producer.close()
    print("Producer done. Run 'ex1_consumer' to read the messages.")


def exercise_1_consumer():
    config = get_kafka_config()
    topic = 'exercise-1'

    # TODO: Create a KafkaConsumer subscribed to 'topic' with:
    #   - bootstrap_servers=config['bootstrap_servers']
    #   - group_id='ex1-consumer-group'
    #   - auto_offset_reset='earliest'   ← start from the very beginning
    #   - value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    #   - consumer_timeout_ms=5000       ← stop after 5s of silence
    consumer = KafkaConsumer(topic=topic, bootstrap_servers=config['bootstrap_servers'],group_id='ex1-consumer-group',auto_offset_reset='earliest')

    print(f"\n[Exercise 1 - Consumer] Reading messages from '{topic}'...")
    count = 0

    # TODO: Iterate over messages in the consumer.
    #   For each message print: partition, offset, and value.
    #   Increment count for each message received.

    consumer.close()
    print(f"\nTotal messages consumed: {count}")


# ==============================================================================
# EXERCISE 2: Dead Letter Queue
#
# Goal: route messages that fail processing to a separate topic instead of
#       dropping them, so they can be inspected and retried later.
# ==============================================================================

def exercise_2_producer():
    """Sends 20 messages to 'main-topic' for the consumer to process."""
    config = get_kafka_config()
    topic = 'main-topic'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"\n[Exercise 2 - Producer] Sending 20 messages to '{topic}'...")

    for i in range(20):
        message = {
            'id': str(uuid.uuid4()),
            'value': random.randint(1, 100),
            'timestamp': datetime.now().isoformat()
        }
        producer.send(topic, value=message)
        print(f"  Sent message {i + 1}: id={message['id']}")

    producer.flush()
    producer.close()
    print("Producer done. Run 'ex2_consumer' to process them.")


def exercise_2_consumer():
    config = get_kafka_config()
    main_topic = 'main-topic'
    dlq_topic = 'dead-letter-topic'

    consumer = KafkaConsumer(
        main_topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex2-consumer-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=10000
    )

    # The consumer also needs a producer to forward failed messages to the DLQ
    dlq_producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"\n[Exercise 2 - Consumer] Reading from '{main_topic}' with 20% failure rate...")
    processed = 0
    failed = 0

    for message in consumer:
        data = message.value

        # TODO: Simulate a 20% random failure rate using random.random()
        #   If the message FAILS:
        #     - Add 'failure_reason', 'original_topic', and 'failed_at' fields to data
        #     - Send data to dlq_topic using dlq_producer.send()
        #     - Print a FAILED line and increment failed
        #   If the message SUCCEEDS:
        #     - Print an OK line and increment processed

    dlq_producer.flush()
    dlq_producer.close()
    consumer.close()
    print(f"\nSummary: processed={processed}, sent to DLQ={failed}")
    print("Run 'ex2_dlq_consumer' to inspect the failed messages.")


def exercise_2_dlq_consumer():
    config = get_kafka_config()
    dlq_topic = 'dead-letter-topic'

    consumer = KafkaConsumer(
        dlq_topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex2-dlq-inspector-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=5000
    )

    print(f"\n[Exercise 2 - DLQ Consumer] Inspecting '{dlq_topic}'...")
    count = 0

    for message in consumer:
        count += 1
        data = message.value

        # TODO: Print the dead letter details for each message:
        #   - count (message number)
        #   - data['id']
        #   - data['original_topic']
        #   - data['failure_reason']
        #   - data['failed_at']

    consumer.close()
    print(f"\nTotal messages in DLQ: {count}")


# ==============================================================================
# EXERCISE 3: Custom Partitioning Strategy
#
# Goal: use a message field as the partition key and verify that the same key
#       always routes to the same partition.
# ==============================================================================

def exercise_3():
    config = get_kafka_config()
    topic = 'exercise-3-partitioned'
    num_partitions = 3

    # Create the topic with 3 partitions (skips if it already exists)
    admin = KafkaAdminClient(bootstrap_servers=config['bootstrap_servers'])
    try:
        admin.create_topics([
            NewTopic(name=topic, num_partitions=num_partitions, replication_factor=1)
        ])
        print(f"\n[Exercise 3] Created topic '{topic}' with {num_partitions} partitions")
    except TopicAlreadyExistsError:
        print(f"\n[Exercise 3] Topic '{topic}' already exists")
    finally:
        admin.close()

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    categories = ['electronics', 'clothing', 'books']
    observed_partitions = {}  # tracks which partition each category lands on

    print("Sending 30 messages with category-based partition keys...")

    for i in range(30):
        category = categories[i % len(categories)]
        message = {
            'id': str(uuid.uuid4()),
            'category': category,
            'value': random.randint(1, 100)
        }

        # TODO: Send 'message' to 'topic' using 'category' as the partition key.
        #   The key must be bytes: category.encode('utf-8')
        #   Use future.get(timeout=10) to get the RecordMetadata back.
        future = None   # replace this line
        record = None   # replace this line

        # Record the first partition seen for this category
        if category not in observed_partitions:
            observed_partitions[category] = record.partition

        # TODO: Assert that record.partition equals observed_partitions[category].
        #   This proves the same key always routes to the same partition.

        print(f"  category='{category}' → partition {record.partition} "
              f"(offset {record.offset})")

    producer.flush()
    producer.close()

    print("\nPartition assignment summary:")
    for category, partition in observed_partitions.items():
        print(f"  '{category}' always routed to partition {partition}")
    print("\nVerified: same partition key always lands on the same partition.")


# ==============================================================================
# EXERCISE 4: Error Handling and Retry Logic
#
# Goal: build producers and consumers that handle failures gracefully instead
#       of crashing or silently losing messages.
# ==============================================================================

def exercise_4_producer():
    config = get_kafka_config()
    topic = 'exercise-4'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',                              # Wait for full ISR acknowledgement
        retries=5,                               # Retry up to 5 times on transient errors
        retry_backoff_ms=500,                    # 500ms between retries
        request_timeout_ms=30000,
        max_in_flight_requests_per_connection=1  # Preserve ordering during retries
    )

    print(f"\n[Exercise 4 - Producer] Sending 20 messages to '{topic}'...")
    success_count = 0
    fail_count = 0

    for i in range(20):
        message = {
            'id': i,
            'data': f'message-{i}',
            'timestamp': datetime.now().isoformat()
        }

        # TODO: Wrap producer.send() + future.get() in a try/except block.
        #   Catch KafkaError separately from a general Exception.
        #   On success: print partition + offset, increment success_count.
        #   On error: print the error, increment fail_count.

    producer.flush()
    producer.close()
    print(f"\nDone. Success: {success_count}, Failed: {fail_count}")


def exercise_4_consumer():
    config = get_kafka_config()
    topic = 'exercise-4'
    MAX_RETRIES = 3

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex4-consumer-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        enable_auto_commit=False,   # We commit manually — only after successful processing
        consumer_timeout_ms=10000
    )

    print(f"\n[Exercise 4 - Consumer] Reading from '{topic}' "
          f"(10% failure simulation, max {MAX_RETRIES} retries)...")

    for message in consumer:
        data = message.value
        retries = 0
        processed = False

        while not processed:
            # TODO: Wrap the processing block in try/except ValueError.
            #   Inside the try:
            #     - Simulate a 10% random failure: raise ValueError if random.random() < 0.1
            #     - On success: print OK, call consumer.commit(), set processed = True
            #   Inside the except:
            #     - Increment retries
            #     - If retries <= MAX_RETRIES: print RETRY message, sleep briefly
            #     - Otherwise: print GIVING UP, call consumer.commit(), set processed = True
            pass  # remove this once you've implemented the block above

    consumer.close()
    print("Consumer done.")


# ==============================================================================
# CHALLENGE: Exactly-Once Processing with Kafka Transactions
#
# Goal: guarantee that no message is ever duplicated or lost, even if the
#       producer crashes mid-batch.
# ==============================================================================

def exercise_5_producer():
    config = get_kafka_config()
    topic = 'exercise-5'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        enable_idempotence=True,                        # No duplicates even on retry
        transactional_id='ex5-transactional-producer',  # Enables transaction recovery
        acks='all'
    )

    # Must be called once before starting any transaction
    producer.init_transactions()

    print(f"\n[Exercise 5 - Producer] Sending messages in transactions to '{topic}'...")

    batch_size = 5
    total = 20

    for batch_start in range(0, total, batch_size):
        # TODO: Call producer.begin_transaction() to start a new transaction

        try:
            for i in range(batch_start, min(batch_start + batch_size, total)):
                message = {
                    'id': i,
                    'data': f'transactional-message-{i}',
                    'timestamp': datetime.now().isoformat()
                }
                producer.send(topic, value=message)

            # TODO: Commit the transaction so consumers can see these messages
            print(f"  Transaction committed: messages {batch_start}–"
                  f"{min(batch_start + batch_size, total) - 1}")

        except Exception as e:
            # TODO: Abort the transaction — none of the messages in this batch
            #       will be visible to consumers
            print(f"  Transaction aborted for batch starting at {batch_start}: {e}")

    producer.close()
    print("\nProducer done. Run 'ex5_consumer' to read only committed messages.")


def exercise_5_consumer():
    config = get_kafka_config()
    topic = 'exercise-5'

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex5-consumer-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        # TODO: Add isolation_level='read_committed' so that messages from
        #       aborted or in-flight transactions are never visible here
        consumer_timeout_ms=5000
    )

    print(f"\n[Exercise 5 - Consumer] Reading committed messages from '{topic}'...")
    count = 0

    for message in consumer:
        count += 1
        print(f"  [{message.partition}:{message.offset}] id={message.value['id']} "
              f"| {message.value['data']}")

    consumer.close()
    print(f"\nTotal committed messages received: {count}")


# ==============================================================================
# MAIN
# ==============================================================================

EXERCISES = {
    'ex1_producer':     exercise_1_producer,
    'ex1_consumer':     exercise_1_consumer,
    'ex2_producer':     exercise_2_producer,
    'ex2_consumer':     exercise_2_consumer,
    'ex2_dlq_consumer': exercise_2_dlq_consumer,
    'ex3':              exercise_3,
    'ex4_producer':     exercise_4_producer,
    'ex4_consumer':     exercise_4_consumer,
    'ex5_producer':     exercise_5_producer,
    'ex5_consumer':     exercise_5_consumer,
}


def main():
    parser = argparse.ArgumentParser(
        description='Kafka Lab — Exercises',
        formatter_class=argparse.RawTextHelpFormatter,
        epilog='\n'.join([
            'Available exercises:',
            '  ex1_producer      Exercise 1: send 100 messages',
            '  ex1_consumer      Exercise 1: read and print those messages',
            '  ex2_producer      Exercise 2: send 20 messages to main-topic',
            '  ex2_consumer      Exercise 2: consume with DLQ routing',
            '  ex2_dlq_consumer  Exercise 2: inspect the dead-letter-topic',
            '  ex3               Exercise 3: custom partitioning (full demo)',
            '  ex4_producer      Exercise 4: producer with retry/error handling',
            '  ex4_consumer      Exercise 4: consumer with per-message retries',
            '  ex5_producer      Challenge:  transactional exactly-once producer',
            '  ex5_consumer      Challenge:  read_committed consumer',
        ])
    )
    parser.add_argument('exercise', choices=EXERCISES.keys(), help='Exercise to run')
    args = parser.parse_args()
    EXERCISES[args.exercise]()


if __name__ == '__main__':
    main()
