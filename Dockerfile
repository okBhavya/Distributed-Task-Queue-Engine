FROM python:3.12-slim-bookworm AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

RUN useradd -m -u 1000 -s /bin/bash tqe

WORKDIR /app

# Lean worker target (core queue engine only, no SQLAlchemy, FastAPI, or Streamlit)
FROM base AS worker
COPY pyproject.toml README.md ./
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir .
COPY src ./src
USER tqe
CMD ["tqe", "worker"]

# Server target (API, scheduler, persister, migrations)
FROM base AS server
COPY pyproject.toml README.md ./
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir ".[server]"
COPY src ./src
COPY migrations ./migrations
COPY alembic.ini ./
USER tqe
CMD ["tqe", "api"]

# Dashboard target (Streamlit UI)
FROM base AS dashboard
COPY pyproject.toml README.md ./
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir ".[dashboard]"
COPY src ./src
COPY dashboard ./dashboard
USER tqe
EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--theme.base=dark"]
