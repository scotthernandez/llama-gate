FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src/ ./src/

RUN pip install --no-cache-dir . && \
    groupadd --system llama-gate && \
    useradd --system --gid llama-gate --no-create-home llama-gate

USER llama-gate

ENV LLAMA_GATE_HOST=0.0.0.0 \
    LLAMA_GATE_PORT=1233 \
    LLAMA_GATE_UPSTREAM_URL=http://127.0.0.1:1235

EXPOSE 1233

ENTRYPOINT ["llama-gate"]
