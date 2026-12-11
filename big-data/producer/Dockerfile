FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Le code (producer.py) est monté depuis big-data/producer par docker-compose.
CMD ["python", "producer.py"]
