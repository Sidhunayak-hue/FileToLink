FROM python:3.15-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SELF_UPDATE_ENABLED=0 \
    LOG_DIR=/tmp/thunder/logs \
    SESSION_DIR=/tmp/thunder/sessions

WORKDIR /app

# FFmpeg is used only when a viewer explicitly requests the iPhone-compatible HLS fallback.
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# Prebuilt wheels (see requirements.txt); no build toolchain needed.
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN chmod -R a+rX /app

USER 10001:10001

EXPOSE 8080

# ENTRYPOINT forwards Thunder flags; CMD gives registry deployments a start command.
ENTRYPOINT ["bash", "/app/docker-entrypoint.sh"]
CMD ["bash", "/app/thunder.sh"]
