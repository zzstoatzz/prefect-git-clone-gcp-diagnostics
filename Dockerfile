FROM python:3.12-slim

RUN apt-get update -qq \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ARG PREFECT_SPEC="prefect>=3.0"
RUN pip install --no-cache-dir ${PREFECT_SPEC}

COPY diagnose.py /app/diagnose.py
WORKDIR /app

ENV PYTHONUNBUFFERED=1

CMD ["python", "diagnose.py"]
