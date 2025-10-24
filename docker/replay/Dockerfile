FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1

WORKDIR /app

# --- system deps: socat (for the localhost tunnel), curl/tar to unpack Kafka
RUN apt-get update && apt-get install -y --no-install-recommends \
      socat curl ca-certificates tar bash \
  && rm -rf /var/lib/apt/lists/*

# Install Poetry
RUN pip install --no-cache-dir "poetry==1.8.3"

# Copy manifests and install dependencies first (cache layer)
COPY pyproject.toml poetry.lock* ./
RUN poetry install --no-root --only main --no-ansi

# Copy source code
COPY src/ ./src/
RUN poetry install --only-root --no-ansi

# Default volume for input/output
#VOLUME ["/data"]

COPY docker/replay/entrypoint_app.sh .
RUN chmod +x /app/entrypoint_app.sh
ENTRYPOINT ["/app/entrypoint_app.sh"]
