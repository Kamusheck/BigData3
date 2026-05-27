FROM python:3.12-slim

WORKDIR /opt/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY send_csv_to_kafka.py .

CMD ["python", "send_csv_to_kafka.py"]
