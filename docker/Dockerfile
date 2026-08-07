# Serving image: FastAPI + MCP over the forecasts.
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Flat layout: copy the packages to the workdir root so `serving.api` resolves.
COPY . .
ENV PYTHONPATH=/app

EXPOSE 8000
CMD ["uvicorn", "serving.api:app", "--host", "0.0.0.0", "--port", "8000"]