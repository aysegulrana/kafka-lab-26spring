#!/usr/bin/env python
"""
Solutions for the Kafka Lab exercises.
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
# ==============================================================================

def exercise_1_producer():
    """Send 100 messages to the 'exercise-1' topic."""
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
        producer.send(topic, key=message['category'].encode('utf-8'), value=message)

        if (i + 1) % 10 == 0:
            print(f"  Sent {i + 1}/100 messages")

    producer.flush()
    producer.close()
    print("Producer done. Run 'ex1_consumer' to read the messages.")


def exercise_1_consumer():
    """Read and print all messages from the 'exercise-1' topic."""
    config = get_kafka_config()
    topic = 'exercise-1'

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex1-consumer-group',
        auto_offset_reset='earliest',   # Read from the beginning
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=5000        # Stop after 5s of no new messages
    )

    print(f"\n[Exercise 1 - Consumer] Reading messages from '{topic}'...")
    count = 0

    for message in consumer:
        print(f"  partition={message.partition} offset={message.offset} | {message.value}")
        count += 1

    consumer.close()
    print(f"\nTotal messages consumed: {count}")


# ==============================================================================
# EXERCISE 2: Dead Letter Queue
# ==============================================================================

def exercise_2_producer():
    """Send 20 messages to 'main-topic'."""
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
    """
    Consume from 'main-topic' with a 20% simulated failure rate.
    Failed messages are forwarded to 'dead-letter-topic' with failure metadata.
    """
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

    # The consumer also needs a producer to forward failures to the DLQ
    dlq_producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"\n[Exercise 2 - Consumer] Reading from '{main_topic}' (20% failure rate)...")
    processed = 0
    failed = 0

    for message in consumer:
        data = message.value

        # Simulate a 20% random failure rate
        if random.random() < 0.2:
            # Enrich the message with failure metadata before sending to DLQ
            data['failure_reason'] = 'Simulated processing failure'
            data['original_topic'] = main_topic
            data['failed_at'] = datetime.now().isoformat()

            dlq_producer.send(dlq_topic, value=data)
            print(f"  FAILED  → DLQ | id={data['id']}")
            failed += 1
        else:
            print(f"  OK      → processed | id={data['id']}")
            processed += 1

    dlq_producer.flush()
    dlq_producer.close()
    consumer.close()

    print(f"\nSummary: processed={processed}, sent to DLQ={failed}")
    print("Run 'ex2_dlq_consumer' to inspect the failed messages.")


def exercise_2_dlq_consumer():
    """Inspect all messages sitting in 'dead-letter-topic'."""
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
        print(f"\n  Dead Letter #{count}")
        print(f"    id:             {data.get('id')}")
        print(f"    value:          {data.get('value')}")
        print(f"    original_topic: {data.get('original_topic')}")
        print(f"    failure_reason: {data.get('failure_reason')}")
        print(f"    failed_at:      {data.get('failed_at')}")

    consumer.close()
    print(f"\nTotal messages in DLQ: {count}")


# ==============================================================================
# EXERCISE 3: Custom Partitioning Strategy
# ==============================================================================

def exercise_3():
    """
    Create a 3-partition topic and send messages using 'category' as the
    partition key. Verify that the same key always lands on the same partition.
    """
    config = get_kafka_config()
    topic = 'exercise-3-partitioned'
    num_partitions = 3

    # Step 1 — create the topic with multiple partitions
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

    # Step 2 — produce messages using category as the partition key
    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    categories = ['electronics', 'clothing', 'books']
    observed_partitions = {}  # category → partition number

    print("Sending 30 messages with category-based partition keys...")

    for i in range(30):
        category = categories[i % len(categories)]
        message = {
            'id': str(uuid.uuid4()),
            'category': category,
            'value': random.randint(1, 100)
        }

        future = producer.send(
            topic,
            key=category.encode('utf-8'),  # the partition key
            value=message
        )
        record = future.get(timeout=10)

        # Record the first partition we see for this category
        if category not in observed_partitions:
            observed_partitions[category] = record.partition

        # Assert it never changes — same key must always go to the same partition
        assert record.partition == observed_partitions[category], (
            f"Partition routing changed for '{category}'! "
            f"Expected {observed_partitions[category]}, got {record.partition}"
        )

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
# ==============================================================================

def exercise_4_producer():
    """
    Producer configured with acks='all', retries, and backoff.
    Each send is wrapped in try/except to handle both Kafka and unexpected errors.
    """
    config = get_kafka_config()
    topic = 'exercise-4'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',                              # Wait for full ISR acknowledgement
        retries=5,                               # Retry up to 5 times on transient errors
        retry_backoff_ms=500,                    # 500ms between retries
        request_timeout_ms=30000,
        max_in_flight_requests_per_connection=1  # Preserve message order during retries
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

        try:
            future = producer.send(topic, value=message)
            record = future.get(timeout=10)
            print(f"  [{i:02d}] OK → partition {record.partition}, offset {record.offset}")
            success_count += 1

        except KafkaError as e:
            # Covers broker unavailable, leader election, timeouts, etc.
            print(f"  [{i:02d}] KafkaError: {e}")
            fail_count += 1

        except Exception as e:
            # Catch anything unexpected (serialisation errors, etc.)
            print(f"  [{i:02d}] Unexpected error: {type(e).__name__}: {e}")
            fail_count += 1

    producer.flush()
    producer.close()
    print(f"\nDone. Success: {success_count}, Failed: {fail_count}")


def exercise_4_consumer():
    """
    Consumer with manual offset commits and per-message retry logic.
    Messages that fail after MAX_RETRIES attempts are skipped (in production
    you would forward them to a DLQ instead).
    """
    config = get_kafka_config()
    topic = 'exercise-4'
    MAX_RETRIES = 3

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex4-consumer-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        enable_auto_commit=False,   # Manual commits so we control when offsets advance
        consumer_timeout_ms=10000
    )

    print(f"\n[Exercise 4 - Consumer] Reading from '{topic}' "
          f"(10% failure simulation, max {MAX_RETRIES} retries)...")

    for message in consumer:
        data = message.value
        retries = 0
        processed = False

        while not processed:
            try:
                # Simulate a 10% random processing failure
                if random.random() < 0.1:
                    raise ValueError(f"Simulated processing error for id={data['id']}")

                # Successful processing
                print(f"  OK    [{message.partition}:{message.offset}] id={data['id']}")
                consumer.commit()   # Only commit once successfully processed
                processed = True

            except ValueError as e:
                retries += 1
                if retries <= MAX_RETRIES:
                    backoff = 0.2 * retries  # Simple linear backoff
                    print(f"  RETRY {retries}/{MAX_RETRIES} for id={data['id']} "
                          f"(waiting {backoff:.1f}s): {e}")
                    time.sleep(backoff)
                else:
                    print(f"  SKIP  [{message.partition}:{message.offset}] id={data['id']} "
                          f"— gave up after {MAX_RETRIES} retries")
                    # In production: forward to DLQ here before committing
                    consumer.commit()
                    processed = True  # Move on regardless

    consumer.close()
    print("Consumer done.")


# ==============================================================================
# CHALLENGE: Exactly-Once Processing with Kafka Transactions
# ==============================================================================

def exercise_5_producer():
    """
    Transactional producer that guarantees exactly-once delivery.

    Key settings:
      - enable_idempotence=True  → no duplicate messages even on retry
      - transactional_id=...     → enables cross-session transaction recovery
      - acks='all' and max_in_flight_requests_per_connection=1 are enforced
        automatically when enable_idempotence=True
    """
    config = get_kafka_config()
    topic = 'exercise-5'

    producer = KafkaProducer(
        bootstrap_servers=config['bootstrap_servers'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        enable_idempotence=True,
        transactional_id='ex5-transactional-producer',
        acks='all'
    )

    # Must be called once before any transactions
    producer.init_transactions()

    print(f"\n[Exercise 5 - Producer] Sending messages in transactions to '{topic}'...")

    # Send messages in batches of 5 inside a single transaction each
    batch_size = 5
    total = 20

    for batch_start in range(0, total, batch_size):
        producer.begin_transaction()
        try:
            for i in range(batch_start, min(batch_start + batch_size, total)):
                message = {
                    'id': i,
                    'data': f'transactional-message-{i}',
                    'timestamp': datetime.now().isoformat()
                }
                producer.send(topic, value=message)

            producer.commit_transaction()
            print(f"  Transaction committed: messages {batch_start}–"
                  f"{min(batch_start + batch_size, total) - 1}")

        except Exception as e:
            # Abort the whole batch — none of the messages in it will be visible
            producer.abort_transaction()
            print(f"  Transaction aborted for batch starting at {batch_start}: {e}")

    producer.close()
    print("\nProducer done. Run 'ex5_consumer' to read only committed messages.")


def exercise_5_consumer():
    """
    Consumer configured with isolation_level='read_committed'.
    This ensures messages from aborted or in-flight transactions are never visible.
    """
    config = get_kafka_config()
    topic = 'exercise-5'

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['bootstrap_servers'],
        group_id='ex5-consumer-group',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        isolation_level='read_committed',   # Only see committed transaction messages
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
    'ex1_producer':    exercise_1_producer,
    'ex1_consumer':    exercise_1_consumer,
    'ex2_producer':    exercise_2_producer,
    'ex2_consumer':    exercise_2_consumer,
    'ex2_dlq_consumer': exercise_2_dlq_consumer,
    'ex3':             exercise_3,
    'ex4_producer':    exercise_4_producer,
    'ex4_consumer':    exercise_4_consumer,
    'ex5_producer':    exercise_5_producer,
    'ex5_consumer':    exercise_5_consumer,
}


def main():
    parser = argparse.ArgumentParser(
        description='Kafka Lab — Exercise Solutions',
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
