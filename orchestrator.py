#!/usr/bin/env python3
"""
Orchestrator for blue/green deployment switch.
Simulates AWS RDS MySQL blue/green deployment switch process.

Process:
1. Start with blue as primary, green as replica
2. Monitor replication lag on green
3. When lag is low, set blue to read-only
4. Wait for replication lag to reach 0
5. Switch HAProxy from blue to green backend
6. Start green Debezium connector
"""
import time
import subprocess
import json
import logging
import mysql.connector
from mysql.connector import Error
import requests

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class BlueGreenOrchestrator:
    def __init__(self):
        self.blue_host = 'mysql-blue'
        self.blue_port = 3306
        self.green_host = 'mysql-green'
        self.green_port = 3306
        self.db_user = 'root'
        self.db_password = 'rootpass'
        self.haproxy_cfg = '/usr/local/etc/haproxy/haproxy.cfg'
        self.kafka_connect_url = 'http://kafka-connect-cdc:8083'

    def get_mysql_connection(self, host, port):
        """Get MySQL connection"""
        try:
            conn = mysql.connector.connect(
                host=host,
                port=port,
                user=self.db_user,
                password=self.db_password,
                autocommit=True
            )
            return conn
        except Error as e:
            logger.error(f"Error connecting to MySQL at {host}:{port}: {e}")
            return None

    def setup_replication(self):
        """Setup replication from blue to green"""
        logger.info("Setting up replication from blue to green...")

        blue_conn = self.get_mysql_connection(self.blue_host, self.blue_port)
        green_conn = self.get_mysql_connection(self.green_host, self.green_port)

        if not blue_conn or not green_conn:
            logger.error("Failed to connect to databases")
            return False

        try:
            # Get master status from blue
            cursor = blue_conn.cursor(dictionary=True)
            cursor.execute("SHOW MASTER STATUS")
            master_status = cursor.fetchone()
            cursor.close()

            if not master_status:
                logger.error("Could not get master status from blue")
                return False

            log_file = master_status['File']
            log_pos = master_status['Position']

            logger.info(f"Blue master status: File={log_file}, Position={log_pos}")

            # Configure green as replica
            cursor = green_conn.cursor()

            # Stop replica if running
            cursor.execute("STOP REPLICA")

            # Configure replication
            change_master_sql = f"""
                CHANGE REPLICATION SOURCE TO
                SOURCE_HOST='mysql-blue',
                SOURCE_PORT=3306,
                SOURCE_USER='replicator',
                SOURCE_PASSWORD='replpass',
                SOURCE_LOG_FILE='{log_file}',
                SOURCE_LOG_POS={log_pos},
                GET_SOURCE_PUBLIC_KEY=1
            """
            cursor.execute(change_master_sql)

            # Start replica
            cursor.execute("START REPLICA")
            cursor.close()

            logger.info("✓ Replication configured and started")

            # Verify replica status
            time.sleep(2)
            cursor = green_conn.cursor(dictionary=True)
            cursor.execute("SHOW REPLICA STATUS")
            replica_status = cursor.fetchone()
            cursor.close()

            if replica_status:
                io_running = replica_status.get('Replica_IO_Running')
                sql_running = replica_status.get('Replica_SQL_Running')
                logger.info(f"Replica status: IO={io_running}, SQL={sql_running}")

                if io_running == 'Yes' and sql_running == 'Yes':
                    logger.info("✓ Replication is running successfully")
                    return True
                else:
                    logger.error("Replication is not running properly")
                    logger.error(f"Last Error: {replica_status.get('Last_Error')}")
                    return False

        except Error as e:
            logger.error(f"Error setting up replication: {e}")
            return False
        finally:
            if blue_conn:
                blue_conn.close()
            if green_conn:
                green_conn.close()

    def get_replication_lag(self):
        """Get replication lag in seconds"""
        green_conn = self.get_mysql_connection(self.green_host, self.green_port)
        if not green_conn:
            return None

        try:
            cursor = green_conn.cursor(dictionary=True)
            cursor.execute("SHOW REPLICA STATUS")
            status = cursor.fetchone()
            cursor.close()

            if status:
                return status.get('Seconds_Behind_Source')

        except Error as e:
            logger.error(f"Error getting replication lag: {e}")
        finally:
            green_conn.close()

        return None

    def set_blue_readonly(self):
        """Set blue database to read-only mode"""
        logger.info("Setting blue database to read-only...")
        blue_conn = self.get_mysql_connection(self.blue_host, self.blue_port)
        if not blue_conn:
            return False

        try:
            cursor = blue_conn.cursor()
            cursor.execute("SET GLOBAL read_only = ON")
            cursor.execute("SET GLOBAL super_read_only = ON")
            cursor.close()
            logger.info("✓ Blue database is now read-only")
            return True
        except Error as e:
            logger.error(f"Error setting blue to read-only: {e}")
            return False
        finally:
            blue_conn.close()

    def wait_for_replication_catchup(self, max_wait=60):
        """Wait for replication lag to reach 0"""
        logger.info("Waiting for green to catch up with blue...")
        start_time = time.time()

        while time.time() - start_time < max_wait:
            lag = self.get_replication_lag()

            if lag is None:
                logger.warning("Could not get replication lag")
                time.sleep(2)
                continue

            logger.info(f"Replication lag: {lag} seconds")

            if lag == 0:
                logger.info("✓ Green has caught up with blue (lag = 0)")
                return True

            time.sleep(2)

        logger.error(f"Timeout waiting for replication catchup (max {max_wait}s)")
        return False

    def switch_haproxy(self):
        """Switch HAProxy from blue to green backend"""
        logger.info("Switching HAProxy from blue to green...")

        try:
            # Call the HAProxy switch API
            logger.info("Calling HAProxy switch API...")

            response = requests.post(
                'http://haproxy:8888/switch',
                json={'backend': 'mysql_green'},
                timeout=10
            )

            if response.status_code == 200:
                result = response.json()
                logger.info(f"✓ HAProxy switched to green backend: {result}")
                return True
            else:
                logger.error(f"Error switching HAProxy: {response.text}")
                return False

        except Exception as e:
            logger.error(f"Error calling HAProxy switch API: {e}")
            return False

    def deploy_green_connector(self):
        """Deploy Debezium connector for green database"""
        logger.info("Deploying Debezium connector for green database...")

        try:
            with open('debezium-green-connector.json', 'r') as f:
                connector_config = json.load(f)

            response = requests.post(
                f'{self.kafka_connect_url}/connectors',
                json=connector_config,
                headers={'Content-Type': 'application/json'},
                timeout=10
            )

            if response.status_code in [200, 201]:
                logger.info("✓ Green Debezium connector deployed successfully")
                return True
            else:
                logger.error(f"Error deploying green connector: {response.text}")
                return False

        except Exception as e:
            logger.error(f"Error deploying green connector: {e}")
            return False

    def perform_switch(self):
        """Perform the complete blue/green switch"""
        logger.info("=" * 60)
        logger.info("Starting Blue/Green Deployment Switch")
        logger.info("=" * 60)

        # Step 1: Setup replication
        logger.info("\nStep 1: Setting up replication")
        if not self.setup_replication():
            logger.error("Failed to setup replication. Aborting.")
            return False

        # Step 2: Deploy green connector (before switch, so it's ready to capture)
        logger.info("\nStep 2: Deploying green Debezium connector")
        if not self.deploy_green_connector():
            logger.warning("Failed to deploy green connector (may need manual setup)")

        # Step 3: Wait for low replication lag
        logger.info("\nStep 3: Waiting for low replication lag...")
        time.sleep(5)  # Give some time for initial replication

        lag_threshold = 5  # seconds
        while True:
            lag = self.get_replication_lag()
            if lag is not None and lag <= lag_threshold:
                logger.info(f"✓ Replication lag is acceptable: {lag}s")
                break
            logger.info(f"Replication lag: {lag}s (waiting for <= {lag_threshold}s)")
            time.sleep(2)

        # Step 4: Set blue to read-only
        logger.info("\nStep 4: Setting blue to read-only")
        if not self.set_blue_readonly():
            logger.error("Failed to set blue to read-only. Aborting.")
            return False

        # Step 5: Wait for replication to fully catch up
        logger.info("\nStep 5: Waiting for complete replication catchup")
        if not self.wait_for_replication_catchup():
            logger.error("Replication did not catch up. Aborting.")
            return False

        # Step 6: Switch HAProxy
        logger.info("\nStep 6: Switching HAProxy to green")
        if not self.switch_haproxy():
            logger.error("Failed to switch HAProxy. Aborting.")
            return False

        logger.info("=" * 60)
        logger.info("✓ Blue/Green switch completed successfully!")
        logger.info("=" * 60)

        return True


def main():
    orchestrator = BlueGreenOrchestrator()

    # Wait a bit before starting the switch (allows time for writes to happen)
    logger.info("Orchestrator ready. Waiting 10 seconds before initiating switch...")
    time.sleep(10)

    orchestrator.perform_switch()


if __name__ == "__main__":
    main()
