FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schema.sql bootstrap_sources.py ./
CMD ["python", "-u", "bootstrap_sources.py"]
