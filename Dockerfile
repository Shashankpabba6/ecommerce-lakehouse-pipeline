FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY pipeline ./pipeline
COPY sql ./sql
COPY config ./config
COPY tests ./tests

RUN useradd --create-home app && mkdir -p /app/data && chown -R app /app
USER app

VOLUME ["/app/data"]
ENTRYPOINT ["python", "-m", "pipeline.cli"]
CMD ["run"]
