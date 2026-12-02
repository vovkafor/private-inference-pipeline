FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN useradd --uid 10001 --no-create-home pipeline
WORKDIR /app
COPY pipeline/ ./pipeline/
RUN mkdir /data && chown pipeline:pipeline /data
USER 10001:10001
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "pipeline", "--db", "/data/queue.db"]
