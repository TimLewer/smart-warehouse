FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY warehouse ./warehouse
COPY schemas ./schemas
COPY migrations ./migrations
COPY .tasks/fixtures ./.tasks/fixtures
USER 10001
CMD ["python", "-m", "warehouse.consumer"]
