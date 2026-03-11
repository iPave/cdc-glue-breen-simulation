# MySQL Blue/Green Deployment with CDC Simulation

Simulates AWS RDS MySQL blue/green deployment with Kafka CDC (Debezium) to demonstrate zero-downtime database migration with change data capture.

## Architecture

```
┌──────────────┐     ┌───────────┐     ┌────────────────┐
│ Python Client│────▶│  HAProxy  │────▶│  MySQL Blue    │
│  (Writes)    │     │   :3308   │     │    :3316       │
└──────────────┘     └───────────┘     └────────────────┘
                           │                    │
                           │                    │ Replication
                           │                    ▼
                           │            ┌────────────────┐
                           └───────────▶│  MySQL Green   │
                            (after      │    :3317       │
                             switch)    └────────────────┘
                                                │
                                                │
        ┌───────────────────────────────────────┴────────────┐
        │                                                     │
        ▼                                                     ▼
┌──────────────┐                                     ┌──────────────┐
│  Debezium    │                                     │  Debezium    │
│  (Blue CDC)  │                                     │ (Green CDC)  │
└──────────────┘                                     └──────────────┘
        │                                                     │
        │                                                     │
        └─────────────────▶ Kafka ◀──────────────────────────┘
                              │
                              ▼
                      ┌──────────────┐
                      │   Consumer   │
                      │   (Python)   │
                      └──────────────┘
                              │
                              ▼
                      ┌──────────────┐
                      │ MySQL Target │
                      │    :3319     │
                      └──────────────┘
```

## Components

- **MySQL Blue**: Primary database (initially receives writes)
- **MySQL Green**: Replica database (becomes primary after switch)
- **HAProxy**: Load balancer for transparent connection routing
- **Kafka + Debezium**: CDC platform capturing binlog changes
- **Python Client**: Writes sequential data (1,2,3...20)
- **Python Consumer**: Reads CDC events and stores in target DB
- **Orchestrator**: Automates blue/green switch process

## Prerequisites

- Docker & Docker Compose
- Python 3.8+

## Setup

1. **Create virtual environment and install dependencies:**
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # On Windows: .venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Start infrastructure:**
   ```bash
   docker-compose up -d
   ```

3. **Run the automated simulation:**
   ```bash
   ./run_simulation.sh
   ```

The script will automatically:
- Wait for Kafka Connect to be ready
- Deploy the blue Debezium connector
- Start the CDC consumer (background)
- Start the orchestrator (background, triggers switch after 10s)
- Run the client (writes sequences 1-20)
- Display results from the target database
- Clean up background processes

## Running Manually (Optional)

If you prefer to run components separately:

### Terminal 1: Start CDC Consumer
```bash
python3 consumer.py
```

### Terminal 2: Start Client
```bash
python3 client.py
```

### Terminal 3: Trigger Blue/Green Switch
```bash
python3 orchestrator.py
```

## How the Switch Works

The orchestrator automatically:
1. Sets up replication from blue to green
2. Monitors replication lag
3. Sets blue to read-only when lag is low
4. Waits for lag to reach 0
5. Switches HAProxy from blue to green
6. Deploys green Debezium connector

The client continues writing seamlessly through the switch!

## What to Observe

1. **Client continues writing** during the switch with minimal/no interruption
2. **CDC events** are captured from both blue and green databases
3. **Sequence continuity** is maintained in the target database
4. **Replication lag** decreases to 0 before the switch
5. **HAProxy** transparently redirects traffic from blue to green

## Verification

Check the target database to see all CDC events:
```bash
docker exec -it mysql-target mysql -uapp -papppass targetdb -e "SELECT * FROM cdc_events ORDER BY seq_number"
```

You should see events from both `blue` and `green` sources with continuous sequence numbers.

## Monitoring

- **HAProxy Stats**: http://localhost:8414
- **Kafka Connect API**: http://localhost:8183/connectors
- **Blue DB**: `mysql -h 127.0.0.1 -P 3316 -u app -papppass testdb`
- **Green DB**: `mysql -h 127.0.0.1 -P 3317 -u app -papppass testdb`
- **Target DB**: `mysql -h 127.0.0.1 -P 3319 -u app -papppass targetdb`

## Cleanup

```bash
docker-compose down -v
```

## How It Works

1. **Initial State**: Blue is primary, client writes through HAProxy to blue, Debezium captures changes from blue
2. **Replication Setup**: Orchestrator configures green as replica of blue
3. **Read-Only Mode**: When replication lag is low, blue switches to read-only
4. **Catchup**: Wait for green to fully catch up (lag = 0)
5. **Switch**: HAProxy redirects to green, green Debezium connector starts
6. **Final State**: Green is primary, receives writes, and CDC continues seamlessly
