# ===== EXERCISE SECTION =====

def lab_exercises():
    """
    Provide hands-on exercises for the Kafka lab.
    """
    print("\n====== KAFKA LAB EXERCISES ======")

    # Exercise 1: Basic Producer/Consumer
    """
    Implement a basic producer and consumer for Kafka.
    Produce 100 messages and consume them, printing out the message contents.

    Tips:
    - Use KafkaProducer with value_serializer=lambda v: json.dumps(v).encode('utf-8')
    - Use KafkaConsumer with value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    - Set auto_offset_reset='earliest' on the consumer so it reads from the beginning
    """
    # TODO: Implement a Kafka producer that sends 100 messages
    # TODO: Implement a Kafka consumer that reads those messages and prints them


    # Exercise 2: Dead Letter Queue
    """
    Implement a dead letter queue (DLQ) pattern for messages that fail processing.

    A DLQ is a secondary topic where messages that cannot be processed successfully
    are sent instead of being silently dropped. This allows for later inspection
    and reprocessing of failed messages.

    Tips:
    - Create two topics: 'main-topic' and 'dead-letter-topic'
    - In your consumer, simulate random processing failures (e.g., 20% failure rate)
    - On failure, produce the message to the dead-letter topic instead of dropping it
    - Run a separate consumer on the dead-letter topic to inspect failed messages
    """
    # TODO: Implement a Kafka consumer that processes messages and sends failed ones to a dead-letter topic
    # TODO: Implement a consumer for the dead-letter topic


    # Exercise 3: Custom Partitioning Strategy
    """
    Implement a custom partitioning strategy that routes messages based on a
    specific field in the data (e.g., route by 'region' or 'category').

    In Kafka, the partition key (message key) determines which partition a message
    goes to. By default, messages with the same key always go to the same partition,
    which guarantees ordering per key.

    Tips:
    - Create a topic with multiple partitions (e.g., 3)
    - Use a field from your message (like 'category') as the partition key
    - Encode the key as bytes: key=data['category'].encode('utf-8')
    - Verify messages with the same key always land on the same partition
      by checking record_metadata.partition after each send
    """
    # TODO: Implement a producer that uses a custom partition key based on message content
    # TODO: Verify that messages with the same key always go to the same partition


    # Exercise 4: Error Handling and Retry Logic
    """
    Implement robust error handling and retry logic for both producers and consumers.

    Tips:
    - For producers: configure retries, retry_backoff_ms, and acks='all'
    - For consumers: wrap message processing in try/except and decide whether to
      commit the offset or skip/retry based on the error type
    - Consider using a counter to limit retries per message
    - Use KafkaError from kafka.errors to catch Kafka-specific exceptions
    """
    # TODO: Implement a Kafka producer with retry logic and error handling
    # TODO: Implement a Kafka consumer with per-message error handling and retry limits


    # Challenge Exercise: Exactly-Once Processing
    """
    Implement an exactly-once processing pattern using Kafka transactions.

    Kafka supports exactly-once semantics (EOS) end-to-end when both the producer
    and consumer are configured correctly. This prevents duplicate or lost messages
    even in the event of failures.

    Tips:
    - On the producer side:
        * Set enable_idempotence=True
        * Set transactional_id='my-transactional-id'
        * Call producer.init_transactions() before sending
        * Wrap sends in producer.begin_transaction() / producer.commit_transaction()
        * Call producer.abort_transaction() on error
    - On the consumer side:
        * Set isolation_level='read_committed' so only committed messages are visible
    """
    # TODO: Implement exactly-once processing using Kafka transactions on the producer
    # TODO: Configure the consumer with isolation_level='read_committed'
