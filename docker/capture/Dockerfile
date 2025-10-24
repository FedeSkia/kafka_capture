FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1

WORKDIR /app

# Poetry
RUN pip install --no-cache-dir "poetry==1.8.3"

# 1) Copy only manifests → deps layer stays cached
COPY pyproject.toml poetry.lock* ./

# 2) Install ONLY dependencies (no project yet)
RUN poetry install --no-root --only main --no-ansi

# 3) Now copy your source (the actual package)
COPY src/ ./src/

# 4) Install the project itself
RUN poetry install --only-root --no-ansi

# entrypoint (uses your poetry script)
COPY docker/capture/entrypoint_app.sh .
RUN chmod +x /app/entrypoint_app.sh
ENTRYPOINT ["/app/entrypoint_app.sh"]
