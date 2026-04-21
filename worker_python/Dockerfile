FROM python:3.12-slim

WORKDIR /app

COPY worker_python/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker_python/ .

CMD ["python", "worker.py"]
