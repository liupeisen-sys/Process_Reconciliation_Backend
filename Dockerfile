FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN useradd --uid 10001 --create-home appuser && mkdir -p /app/mock-data && chown appuser /app/mock-data
COPY requirements.txt requirements-postgres.txt ./
RUN pip install --no-cache-dir -r requirements-postgres.txt
COPY app ./app
COPY scripts ./scripts
COPY tests ./tests
COPY config ./config
COPY alembic.ini ./
COPY migrations ./migrations
USER appuser
EXPOSE 8765
CMD ["python", "-m", "app", "--host", "0.0.0.0"]
