FROM python:3.12.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /service
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY receiver receiver
COPY sql sql
COPY scripts scripts
COPY tests tests
COPY experiments/*.py experiments/
COPY pytest.ini .
# Compose mounts local fixture files read-only; production supplies its own config.
CMD ["uvicorn", "app.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--backlog", "64", "--timeout-keep-alive", "5"]
