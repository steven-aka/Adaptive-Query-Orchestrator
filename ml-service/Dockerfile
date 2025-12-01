FROM python:3.11-slim-bookworm

WORKDIR /app

RUN set -eux; \
    export DEBIAN_FRONTEND=noninteractive; \
    sed -ri 's/ trixie / bookworm /g' /etc/apt/sources.list || true; \
    apt-get update -o Acquire::Retries=5 || (sleep 3; apt-get update); \
    apt-get install -y --no-install-recommends \
      gcc g++ make libgomp1 \
      curl cmake git ca-certificates \
    ; \
    rm -rf /var/lib/apt/lists/*

ENV ONNXRUNTIME_DISABLE_EXEC_STACK_CHECK=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ./app ./app
COPY train_model.py /app/train_model.py
ENV PYTHONPATH=/app
RUN mkdir -p /app/models

EXPOSE 8000

CMD ["gunicorn", "app.main:app", "-k", "uvicorn.workers.UvicornWorker", "-w", "4", "-b", "0.0.0.0:8000", "--timeout", "60", "--keep-alive", "5"]
