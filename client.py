#!/usr/bin/env python3
"""
Python client that writes sequential numbers to MySQL through HAProxy.
Simulates continuous writes during blue/green deployment switch.
"""
import os
import time
import mysql.connector
from mysql.connector import Error
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SequenceWriter:
    def __init__(self, host='localhost', port=3318, database='testdb',
                 user='app', password='apppass'):
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password
        self.connection = None
        self.sequence_number = 1

    def connect(self):
        """Establish connection to MySQL through HAProxy"""
        try:
            self.connection = mysql.connector.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password,
                autocommit=True,
                connection_timeout=10
            )
            logger.info(f"Connected to MySQL through HAProxy at {self.host}:{self.port}")
            return True
        except Error as e:
            logger.error(f"Error connecting to MySQL: {e}")
            return False

    def reconnect(self):
        """Reconnect to MySQL (simulates connection recovery)"""
        logger.info("Attempting to reconnect...")
        if self.connection:
            try:
                self.connection.close()
            except:
                pass
        time.sleep(1)
        return self.connect()

    def write_sequence(self, seq_num):
        """Write a single sequence number to the database"""
        if not self.connection or not self.connection.is_connected():
            logger.warning("Connection lost, reconnecting...")
            if not self.reconnect():
                return False

        try:
            cursor = self.connection.cursor()
            query = "INSERT INTO sequences (seq_number) VALUES (%s)"
            cursor.execute(query, (seq_num,))
            cursor.close()
            logger.info(f"✓ Wrote sequence number: {seq_num}")
            return True
        except Error as e:
            logger.error(f"✗ Error writing sequence {seq_num}: {e}")
            # Try to reconnect on error
            if "Lost connection" in str(e) or "not connected" in str(e) or "read-only" in str(e).lower():
                logger.info("Database error detected, reconnecting to pick up new backend...")
                if self.reconnect():
                    logger.info("Reconnected successfully, retrying write...")
                    # Retry the write immediately after reconnecting
                    try:
                        cursor = self.connection.cursor()
                        cursor.execute(query, (seq_num,))
                        cursor.close()
                        logger.info(f"✓ Wrote sequence number: {seq_num} (after reconnect)")
                        return True
                    except Error as retry_error:
                        logger.error(f"✗ Failed to write after reconnect: {retry_error}")
                        return False
            return False

    def run(self, max_sequence=20, interval=2):
        """
        Run the sequence writer

        Args:
            max_sequence: Maximum sequence number to write
            interval: Seconds between writes
        """
        if not self.connect():
            logger.error("Failed to establish initial connection")
            return

        logger.info(f"Starting sequence writer (1 to {max_sequence})")
        logger.info(f"Writing every {interval} seconds")
        logger.info("=" * 60)

        self.sequence_number = 1

        while self.sequence_number <= max_sequence:
            if self.write_sequence(self.sequence_number):
                self.sequence_number += 1

            if self.sequence_number <= max_sequence:
                time.sleep(interval)

        logger.info("=" * 60)
        logger.info(f"Completed writing sequences 1 to {max_sequence}")

        if self.connection and self.connection.is_connected():
            self.connection.close()
            logger.info("Connection closed")


def main():
    # Configuration
    writer = SequenceWriter(
        host=os.getenv('HAPROXY_HOST', 'localhost'),
        port=int(os.getenv('HAPROXY_PORT', '3318')),
        database='testdb',
        user='app',
        password='apppass'
    )

    # Write sequences 1-20 with 2 second intervals
    # During this time, blue/green switch can be triggered
    writer.run(max_sequence=20, interval=2)


if __name__ == "__main__":
    main()
