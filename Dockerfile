FROM python:3.14.2-slim

WORKDIR /app

# Ensure logs print immediately in docker compose logs
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY node.py .

CMD ["uvicorn", "node:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
