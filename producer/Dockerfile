FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==2.2.15
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "/app/producer.py"]
