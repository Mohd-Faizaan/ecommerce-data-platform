FROM python:3.12-slim

RUN pip install --no-cache-dir kafka-python==3.0.11 Faker==40.39.0
WORKDIR /app
COPY clickstream_producer.py .
USER 65534
CMD ["python", "-u", "clickstream_producer.py"]
