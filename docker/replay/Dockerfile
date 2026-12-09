# Linux image for the reference producers and replay checks (ObsPy cannot run on the Windows host).
# Same pinned python:3.12-slim as the Spark image; package versions are held to the project pins in requirements.txt.
#
# Build (from the project root):
#   docker build -f docker/replay/Dockerfile -t seismic-replay:1 .
ARG PYTHON_IMAGE=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
FROM ${PYTHON_IMAGE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 LANG=C.UTF-8 TZ=UTC
COPY requirements.txt /tmp/constraints.txt
COPY requirements-replay.txt /tmp/requirements-replay.txt
RUN pip install --no-cache-dir -c /tmp/constraints.txt -r /tmp/requirements-replay.txt \
    && rm /tmp/constraints.txt /tmp/requirements-replay.txt
RUN useradd -u 1000 -m replay
USER replay
WORKDIR /work
