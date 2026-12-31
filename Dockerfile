# nTex2mqtt - Texecom Premier Elite to MQTT bridge.
#
# Build context is this add-on folder. The Home Assistant supervisor builds this
# Dockerfile automatically; for standalone Docker use:
#   docker build -t ntex2mqtt .
#   docker run -d -v ./config.yml:/app/config.yml --name ntex2mqtt ntex2mqtt
ARG PYTHON_VERSION=3.12-slim
FROM python:${PYTHON_VERSION}

LABEL org.opencontainers.image.title="nTex2mqtt" \
      org.opencontainers.image.description="Texecom Premier Elite alarm panel to MQTT bridge with Home Assistant discovery"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY ntex2mqtt /app/ntex2mqtt

# The app reads /data/options.json (Home Assistant add-on) or /app/config.yml
# (standalone Docker). SIGINT/SIGTERM trigger a graceful shutdown.
STOPSIGNAL SIGINT
CMD ["python", "-m", "ntex2mqtt"]