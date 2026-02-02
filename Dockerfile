FROM python:3.10-slim

WORKDIR /app

# Copy requirements and install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy producer script
COPY event_hub_producer.py .

# Set environment variables (override at runtime)
ENV PYTHONUNBUFFERED=1

# Run the producer
CMD ["python", "event_hub_producer.py"]
