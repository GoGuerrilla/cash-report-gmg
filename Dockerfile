FROM python:3.11-slim

WORKDIR /app

RUN apt-get update \
 && apt-get install -y --no-install-recommends libatomic1 \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

ENV PLAYWRIGHT_BROWSERS_PATH=/app/ms-playwright

CMD ["python3", "webhook_server.py"]
