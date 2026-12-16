# --- Stage 1: Build dependencies into an isolated venv ---
FROM python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && \
    apt-get install -y --no-install-recommends build-essential && \
    rm -rf /var/lib/apt/lists/*

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
RUN pip install -r requirements.txt && \
    python -m spacy download en_core_web_sm

# --- Stage 2: Minimal runtime image ---
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /app

# Non-root user for security
RUN useradd --create-home --shell /bin/bash appuser

COPY --from=builder /opt/venv /opt/venv

# Copy only runtime files
COPY --chown=appuser:appuser src ./src
COPY --chown=appuser:appuser dashboard ./dashboard
COPY --chown=appuser:appuser config ./config
COPY --chown=appuser:appuser sql ./sql

RUN mkdir -p /app/data /app/state && chown -R appuser:appuser /app/data /app/state

USER appuser

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health')" || exit 1

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]

# FROM python:3.12-slim

# WORKDIR /app

# ENV PYTHONUNBUFFERED=1
# ENV PYTHONDONTWRITEBYTECODE=1
# ENV PYTHONPATH=/app

# COPY requirements-docker.txt .

# RUN pip install --no-cache-dir -r requirements-docker.txt

# COPY . .


# EXPOSE 8501

# CMD ["python", "-m", "streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501"]