FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .
COPY client.py .
COPY orchestrator.py .
COPY debezium-green-connector.json .

CMD ["python", "-u", "consumer.py"]
