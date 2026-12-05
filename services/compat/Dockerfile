FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/libs
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY alembic.ini ./
COPY migrations ./migrations
COPY libs/bt_common ./libs/bt_common
COPY src ./src
COPY services/__init__.py ./services/__init__.py
COPY services/compat ./services/compat
RUN useradd --uid 10001 --create-home booktrade
USER booktrade
EXPOSE 8000
CMD ["uvicorn", "services.compat.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", "--limit-concurrency", "100", "--timeout-graceful-shutdown", "15"]
