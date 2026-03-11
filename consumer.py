#!/usr/bin/env python3
"""
Kafka consumer that reads CDC events from both blue and green MySQL instances
and writes them to the target database.
"""
import json
import logging
import os
import time
from kafka import KafkaConsumer
import mysql.connector
from mysql.connector import Error
import signal

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CDCConsumer:
    def __init__(self, kafka_bootstrap='localhost:9192',
                 topics=['mysql.testdb.sequences'],
                 target_host='localhost', target_port=3319,
                 target_db='targetdb', target_user='app',
                 target_password='apppass'):
        self.kafka_bootstrap = kafka_bootstrap
        self.topics = topics
        self.target_host = target_host
        self.target_port = target_port
        self.target_db = target_db
        self.target_user = target_user
        self.target_password = target_password
        self.consumer = None
        self.target_connection = None
        self.running = True

    def connect_target_db(self, max_retries=30, retry_delay=2):
        """Connect to the target MySQL database with retry logic"""
        for attempt in range(max_retries):
            try:
                self.target_connection = mysql.connector.connect(
                    host=self.target_host,
                    port=self.target_port,
                    database=self.target_db,
                    user=self.target_user,
                    password=self.target_password,
                    autocommit=True
                )
                logger.info(f"Connected to target database at {self.target_host}:{self.target_port}")
                return True
            except Error as e:
                if attempt < max_retries - 1:
                    logger.info(f"Waiting for target database... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(retry_delay)
                else:
                    logger.error(f"Error connecting to target database after {max_retries} attempts: {e}")
                    return False

    def setup_consumer(self):
        """Setup Kafka consumer"""
        try:
            self.consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=self.kafka_bootstrap,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='cdc-consumer-group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
            )
            logger.info(f"Kafka consumer created for topics: {self.topics}")
            return True
        except Exception as e:
            logger.error(f"Error creating Kafka consumer: {e}")
            return False

    def extract_source_db(self, payload):
        """Extract source database name from payload source field"""
        # Get the source server name from Debezium payload
        source = payload.get('source', {})
        return source.get('name', 'unknown')

    def process_message(self, message):
        """Process a single CDC message and write to target database"""
        try:
            payload = message.value

            if not payload:
                return

            # Extract operation and data
            op = payload.get('op', 'u')  # c=create, u=update, d=delete, r=read
            source_db = self.extract_source_db(payload)

            # Get the actual data
            if op == 'c' or op == 'r':  # create or read (snapshot)
                data = payload.get('after')
            elif op == 'u':  # update
                data = payload.get('after')
            elif op == 'd':  # delete
                data = payload.get('before')
            else:
                logger.warning(f"Unknown operation: {op}")
                return

            if not data:
                return

            seq_number = data.get('seq_number')

            if seq_number is not None:
                self.write_to_target(source_db, seq_number, op)

        except Exception as e:
            logger.error(f"Error processing message: {e}")

    def write_to_target(self, source_db, seq_number, operation):
        """Write CDC event to target database"""
        try:
            cursor = self.target_connection.cursor()
            query = """
                INSERT INTO cdc_events (source_db, seq_number, operation)
                VALUES (%s, %s, %s)
            """
            cursor.execute(query, (source_db, seq_number, operation))
            cursor.close()

            logger.info(f"✓ Saved CDC event: source={source_db}, seq={seq_number}, op={operation}")

        except Error as e:
            logger.error(f"Error writing to target database: {e}")

    def run(self):
        """Start consuming CDC events"""
        if not self.connect_target_db():
            logger.error("Failed to connect to target database")
            return

        if not self.setup_consumer():
            logger.error("Failed to setup Kafka consumer")
            return

        logger.info("Starting CDC consumer...")
        logger.info("=" * 60)

        try:
            for message in self.consumer:
                if not self.running:
                    break

                self.process_message(message)

        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
        finally:
            self.shutdown()

    def shutdown(self):
        """Clean shutdown"""
        logger.info("=" * 60)
        logger.info("Shutting down CDC consumer...")

        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")

        if self.target_connection and self.target_connection.is_connected():
            self.target_connection.close()
            logger.info("Target database connection closed")

    def signal_handler(self, sig, frame):
        """Handle shutdown signals"""
        logger.info("Received shutdown signal")
        self.running = False


def main():
    consumer = CDCConsumer(
        kafka_bootstrap=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9192'),
        topics=['mysql-blue.testdb.sequences', 'mysql-green.testdb.sequences'],
        target_host=os.getenv('TARGET_HOST', 'localhost'),
        target_port=int(os.getenv('TARGET_PORT', '3319')),
        target_db='targetdb',
        target_user='app',
        target_password='apppass'
    )

    # Setup signal handlers
    signal.signal(signal.SIGINT, consumer.signal_handler)
    signal.signal(signal.SIGTERM, consumer.signal_handler)

    consumer.run()


if __name__ == "__main__":
    main()
