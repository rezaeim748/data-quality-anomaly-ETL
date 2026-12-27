FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY datapulse ./datapulse
COPY tests ./tests
COPY pyproject.toml .

EXPOSE 8002
CMD ["uvicorn", "datapulse.api:app", "--host", "0.0.0.0", "--port", "8002"]
