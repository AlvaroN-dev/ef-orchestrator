# Build CONTEXT must be the workspace root (so the sibling package
# ef-shared-kafka is reachable). See docker-compose.yml (context: ..) or:
#   docker build -t ef-orchestrator -f ef-orchestrator/Dockerfile .
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install the shared contracts package first, then the service (whose
# dependency on ef-shared-kafka is then already satisfied).
COPY ef-shared-kafka/ ./ef-shared-kafka/
COPY ef-orchestrator/ ./ef-orchestrator/
RUN pip install --no-cache-dir ./ef-shared-kafka \
    && pip install --no-cache-dir ./ef-orchestrator \
    && pip install --no-cache-dir psycopg2-binary

RUN useradd --create-home app && chown -R app:app /app
USER app

CMD ["python", "-m", "ef_orchestrator"]
