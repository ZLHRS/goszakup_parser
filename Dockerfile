FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt /app/
RUN pip install --no-cache-dir --upgrade pip && pip install --no-cache-dir -r requirements.txt

COPY app /app/app
COPY file_script /app/file_script
COPY migrations /app/migrations
COPY .env.example /app/.env.example
COPY sync_contracts_to_seaweedfs.py /app/sync_contracts_to_seaweedfs.py

CMD ["python", "-m", "app.main"]