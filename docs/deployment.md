# Deployment Guide

This guide covers deploying `llama-gate` with `systemd`, placing HAProxy in front for path routing and automatic failover, running via Docker Compose, and configuring downstream gateways like LiteLLM.

---

## 1. Install into `/opt/llama-gate` with `systemd`

1. Create a dedicated system user and virtual environment:

   ```bash
   sudo useradd --system --no-create-home --shell /usr/sbin/nologin llama-gate
   sudo mkdir -p /opt/llama-gate
   sudo python3 -m venv /opt/llama-gate/venv
   sudo /opt/llama-gate/venv/bin/pip install --upgrade pip
   sudo /opt/llama-gate/venv/bin/pip install /path/to/llama-gate
   sudo chown -R llama-gate:llama-gate /opt/llama-gate
   ```

2. Configure environment variables using [`deploy/systemd/llama-gate.env.example`](../deploy/systemd/llama-gate.env.example):

   ```bash
   sudo cp deploy/systemd/llama-gate.env.example /etc/default/llama-gate
   sudo chmod 640 /etc/default/llama-gate
   sudo chown root:llama-gate /etc/default/llama-gate
   ```

3. Install and enable the unit from [`deploy/systemd/llama-gate.service`](../deploy/systemd/llama-gate.service):

   ```bash
   sudo cp deploy/systemd/llama-gate.service /etc/systemd/system/llama-gate.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now llama-gate.service
   sudo systemctl status llama-gate.service
   ```

4. Verify health:

   ```bash
   curl -fsS http://127.0.0.1:1233/health
   ```

---

## 2. Fronting with HAProxy (Path Routing + Failover)

Pairing `llama-server` (`127.0.0.1:1235`), `llama-gate` (`127.0.0.1:1233`), and HAProxy (`0.0.0.0:1234`) keeps your canonical endpoint port unchanged while giving you:

- Instant bypass to `llama-server` for Web UI assets, `/props`, `/slots`, `/tokenize`, and `/metrics`.
- Automatic backup failover to `llama-server` if `llama-gate` is restarting or down.
- `option abortonclose` so client disconnects propagate immediately.

Review [`deploy/haproxy/haproxy.cfg`](../deploy/haproxy/haproxy.cfg), validate it, and reload HAProxy:

```bash
sudo haproxy -c -f deploy/haproxy/haproxy.cfg
sudo cp deploy/haproxy/haproxy.cfg /etc/haproxy/haproxy.cfg
sudo systemctl reload haproxy
```

---

## 3. Docker & Docker Compose

Build and run the non-root container from [`deploy/docker/`](../deploy/docker/):

```bash
docker compose -f deploy/docker/docker-compose.yml up -d --build
```

Verify container health:

```bash
curl -fsS http://127.0.0.1:1233/health
```

> **Note:** On Linux hosts where `llama-server` binds only to `127.0.0.1:1235`, either run `llama-gate` with host networking (`network_mode: host`) or bind `llama-server` to the container bridge / host IP.

---

## 4. LiteLLM Router Integration

When `llama-gate` rejects a burst request after `LLAMA_GATE_QUEUE_TIMEOUT` seconds, it returns `HTTP 429` with a dynamic `Retry-After` header rather than `500`/`504`.

Configure LiteLLM's router policy as shown in [`deploy/litellm/litellm-router-snippet.yaml`](../deploy/litellm/litellm-router-snippet.yaml):

- Set `RateLimitErrorRetries` (e.g., `4`) so LiteLLM honors `Retry-After` and retries locally instead of falling back to cloud models on short bursts.
- Set `RateLimitErrorAllowedFails: 1000` so transient `429` backpressure never triggers router cooldown blacklisting for your local endpoint.
