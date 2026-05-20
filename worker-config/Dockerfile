FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY config_worker.py .
ENV PYTHONUNBUFFERED=1
CMD ["python", "config_worker.py"]
