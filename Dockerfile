FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY alembic.ini ./
COPY migrations ./migrations
COPY src ./src
RUN useradd --uid 10001 --create-home booktrade
USER booktrade
EXPOSE 8000
CMD ["uvicorn","src:app","--port","8000","--host","0.0.0.0","--no-proxy-headers","--limit-concurrency","100","--timeout-graceful-shutdown","15"]
