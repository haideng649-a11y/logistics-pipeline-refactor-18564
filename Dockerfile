# syntax=docker/dockerfile:1
FROM python:3.12.8-slim-bookworm@sha256:2199a62885a12290dc9c5be3ca0681d367576ab7bf037da120e564723292a2f0 AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_INDEX=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC \
    PYTHONPATH=/app/workspace

RUN groupadd -g 1000 harbor && \
    useradd -m -u 1000 -g 1000 -s /bin/bash harbor && \
    mkdir -p /app /vendor /logs/verifier /app/audit/logs && \
    chown -R 1000:1000 /app /vendor /logs/verifier

WORKDIR /app

COPY requirements.lock /app/requirements.lock
COPY vendor /vendor

# 100% offline SHA-256 verified wheel installation (zero external network access)
RUN cd /vendor && sha256sum -c SHA256SUMS && \
    pip install --no-cache-dir --no-index --find-links=/vendor -r /app/requirements.lock && \
    rm -rf /vendor

# Candidate runtime stage: strictly excludes solution/ and tests/ for physical isolation
FROM base AS candidate
COPY --chown=1000:1000 instruction.md /app/instruction.md
COPY --chown=1000:1000 task.toml /app/task.toml
COPY --chown=1000:1000 LICENSE_AND_PROVENANCE.md /app/LICENSE_AND_PROVENANCE.md
COPY --chown=1000:1000 THIRD_PARTY_NOTICES.md /app/THIRD_PARTY_NOTICES.md
COPY --chown=1000:1000 workspace /app/workspace
USER 1000:1000
CMD ["python3", "-m", "dispatch_api.server", "--host", "0.0.0.0", "--port", "8000"]

# Independent Black-Box Verifier stage: runs as UID 1000, excludes solution/ unless explicitly mounted in oracle profile
FROM base AS verifier
COPY --chown=1000:1000 instruction.md /app/instruction.md
COPY --chown=1000:1000 task.toml /app/task.toml
COPY --chown=1000:1000 setup.cfg /app/setup.cfg
COPY --chown=1000:1000 LICENSE_AND_PROVENANCE.md /app/LICENSE_AND_PROVENANCE.md
COPY --chown=1000:1000 THIRD_PARTY_NOTICES.md /app/THIRD_PARTY_NOTICES.md
COPY --chown=1000:1000 workspace /app/workspace
COPY --chown=1000:1000 tests /app/tests
COPY --chown=1000:1000 milestones /app/milestones
COPY --chown=1000:1000 scripts /app/scripts
USER 1000:1000
CMD ["bash", "tests/test.sh"]
