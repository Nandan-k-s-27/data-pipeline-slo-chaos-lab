# One small image for the exporter, the notifier and the source simulator.
FROM python:3.12-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /usr/local/bin/uv
WORKDIR /opt/lab
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache --python /usr/local/bin/python3

FROM python:3.12-slim-bookworm
RUN useradd --uid 50000 --gid 0 --no-create-home lab \
    && install -d -o lab -g 0 -m 0775 /landing /var/lib/notifier
WORKDIR /opt/lab
COPY --from=build /opt/lab/.venv .venv
COPY pipelines pipelines
COPY reliability reliability
COPY docs/runbook.md docs/runbook.md
ENV PATH=/opt/lab/.venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER lab
