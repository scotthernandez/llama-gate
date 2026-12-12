"""FastAPI reverse proxy integrating DynamicAdmissionGate with upstream llama-server."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import uuid
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from starlette.background import BackgroundTask

from .config import DEFAULT_GATED_PATHS, GateConfig
from .gate import DynamicAdmissionGate
from .metrics import PROMETHEUS_CONTENT_TYPE, render_gate_metrics
from .tokens import estimate_prompt_tokens

logger = logging.getLogger("llama-gate")

# Standard RFC 7230 §6.1 hop-by-hop headers plus payload/routing headers recalculated per hop
HOP_BY_HOP_HEADERS: frozenset[str] = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "content-length",
        "content-encoding",
        "host",
    }
)

GATED_COMPLETION_PATHS: tuple[str, ...] = DEFAULT_GATED_PATHS


def filter_headers(headers: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Strip hop-by-hop headers, x-llama-gate-* control headers, and headers nominated in ``Connection``."""
    raw_pairs = list(headers)
    dynamic_connection_headers: set[str] = set()
    for name, value in raw_pairs:
        if name.lower() == "connection":
            for token in value.split(","):
                cleaned = token.strip().lower()
                if cleaned:
                    dynamic_connection_headers.add(cleaned)

    blocked = HOP_BY_HOP_HEADERS | dynamic_connection_headers
    return {
        name: value
        for name, value in raw_pairs
        if name.lower() not in blocked and not name.lower().startswith("x-llama-gate-")
    }


def _target_path(request: Request) -> str:
    if request.url.query:
        return f"{request.url.path}?{request.url.query}"
    return request.url.path


def _fallback_session_id(request: Request) -> str:
    """Derive a deterministic session id from stable caller attributes.

    Prefers the caller's API credential (``Authorization`` or ``x-api-key``),
    falling back to the source address. Deterministic per caller so upstream
    session reuse / KV-cache locality survives across requests.
    """
    caller = (
        request.headers.get("authorization")
        or request.headers.get("x-api-key")
        or f"addr:{request.client.host if request.client else 'unknown'}"
    )
    digest = hashlib.sha256(caller.encode("utf-8")).hexdigest()[:16]
    return f"gate-sess-{digest}"


def _apply_session_headers(forward: dict[str, str], request: Request) -> dict[str, str]:
    """Ensure exactly one canonical ``session_id`` (and at most one
    ``x-client-request-id``) is forwarded upstream.

    Collapses any case-variant duplicates, forwards a client-supplied
    ``session_id`` verbatim, otherwise injects the deterministic fallback.
    Never touches gate-managed (``x-llama-gate-*``) headers — those are
    already stripped by :func:`filter_headers`.
    """
    session_value: str | None = None
    request_id: str | None = None
    for name in list(forward):
        lowered = name.lower()
        if lowered == "session_id":
            value = forward.pop(name).strip()
            if value:
                session_value = value
        elif lowered == "x-client-request-id":
            value = forward.pop(name).strip()
            if value and request_id is None:
                request_id = value
    if session_value is None:
        session_value = _fallback_session_id(request)
    forward["session_id"] = session_value
    if request_id is not None:
        forward["x-client-request-id"] = request_id
    return forward


def _bad_gateway_response(exc: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=502,
        content={
            "error": {
                "message": f"Upstream inference server error: {exc}",
                "type": "upstream_error",
                "code": 502,
            }
        },
    )


async def _background_reconciliation(
    gate: DynamicAdmissionGate,
    client: httpx.AsyncClient,
    interval: float,
) -> None:
    """Periodically refresh upstream topology and reconcile gate state against ``/slots``."""
    while True:
        try:
            await asyncio.sleep(interval)
            await gate.discover_upstream(client)
            await gate.reconcile_active_slots(client)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.debug("Background reconciliation tick exception: %s", exc)


async def _stream_upstream_response(
    upstream_resp: httpx.Response,
    gate: DynamicAdmissionGate,
    call_id: str,
    request: Request,
) -> AsyncGenerator[bytes, None]:
    """Stream chunks from an open upstream response and release the gate slot on exit."""
    try:
        async for chunk in upstream_resp.aiter_bytes():
            if await request.is_disconnected():
                logger.warning(
                    "Client disconnected mid-stream for %s; aborting upstream stream", call_id
                )
                break
            yield chunk
    except httpx.HTTPError as exc:
        logger.warning("Upstream HTTP stream interrupted for %s: %s", call_id, exc)
    except Exception as exc:
        logger.error("Unexpected exception during streaming for %s: %s", call_id, exc)
        raise
    finally:
        await upstream_resp.aclose()
        await gate.release(call_id)


def create_app(
    config: GateConfig | None = None,
    *,
    gate: DynamicAdmissionGate | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Construct and configure the FastAPI reverse proxy application."""
    resolved_config = config or GateConfig.from_env()
    resolved_config.validate()
    resolved_gate = gate or DynamicAdmissionGate.from_config(resolved_config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        client: httpx.AsyncClient | None = app.state.http_client
        if client is None:
            limits = httpx.Limits(
                max_keepalive_connections=resolved_config.max_keepalive_connections,
                max_connections=resolved_config.max_connections,
            )
            client = httpx.AsyncClient(
                base_url=resolved_config.upstream_url,
                timeout=httpx.Timeout(
                    resolved_config.read_timeout,
                    connect=resolved_config.connect_timeout,
                ),
                limits=limits,
            )
            app.state.http_client = client
            app.state.owns_http_client = True

        logger.info(
            "llama-gate started on %s:%d, routing to %s",
            resolved_config.host,
            resolved_config.port,
            resolved_config.upstream_url,
        )
        discovered = await resolved_gate.discover_upstream(client)
        if resolved_config.peer_slots_url:
            await resolved_gate.probe_peer_slots(client)
        if not discovered:
            overrides = resolved_gate.active_overrides()
            if overrides:
                pinned = ", ".join(
                    f"{name}={info['configured']}" for name, info in overrides.items()
                )
                logger.info(
                    "Startup upstream /slots discovery unavailable; active explicit overrides pending comparison: %s",
                    pinned,
                )

        reconcile_task: asyncio.Task[None] | None = None
        if resolved_config.reconcile_interval > 0:
            reconcile_task = asyncio.create_task(
                _background_reconciliation(
                    resolved_gate,
                    client,
                    resolved_config.reconcile_interval,
                )
            )

        try:
            yield
        finally:
            if reconcile_task is not None:
                reconcile_task.cancel()
                try:
                    await reconcile_task
                except asyncio.CancelledError:
                    pass
            if app.state.owns_http_client and app.state.http_client is not None:
                await app.state.http_client.aclose()
                app.state.http_client = None
                logger.info("llama-gate HTTP client closed")

    app = FastAPI(title="llama-gate", docs_url=None, redoc_url=None, lifespan=lifespan)
    app.state.config = resolved_config
    app.state.gate = resolved_gate
    app.state.http_client = http_client
    app.state.owns_http_client = http_client is None
    app.state.last_health_state = None

    def _record_health_state(state: str, detail: str = "") -> None:
        prev_state: str | None = app.state.last_health_state
        app.state.last_health_state = state
        if state != "ok":
            if state != prev_state:
                logger.warning(
                    "Upstream /health transitioned %s -> %s%s",
                    prev_state or "unknown",
                    state,
                    f" ({detail})" if detail else "",
                )
            else:
                logger.debug("Health probe %s%s", state, f" ({detail})" if detail else "")
        elif prev_state is not None and prev_state != "ok":
            logger.info("Upstream /health recovered (%s -> ok)", prev_state)
        else:
            logger.debug("Health probe ok")

    @app.get("/health")
    async def health_check(request: Request) -> Response:
        """Active health probe for load balancers. Fails fast if upstream is down."""
        client: httpx.AsyncClient | None = request.app.state.http_client
        active_gate: DynamicAdmissionGate = request.app.state.gate
        cfg: GateConfig = request.app.state.config
        if client is None:
            return JSONResponse(status_code=503, content={"status": "starting"})
        try:
            resp = await client.get("/health", timeout=cfg.probe_timeout)
            if resp.status_code == 200:
                _record_health_state("ok")
                return JSONResponse(
                    status_code=200,
                    content={
                        "status": "ok",
                        "gate": active_gate.snapshot(),
                        "upstream": "healthy",
                    },
                )
            _record_health_state(f"upstream_unhealthy:{resp.status_code}")
            return JSONResponse(
                status_code=503,
                content={"status": "upstream_unhealthy", "upstream_status": resp.status_code},
            )
        except Exception as exc:
            _record_health_state("upstream_error", str(exc))
            return JSONResponse(
                status_code=503,
                content={"status": "upstream_error", "error": str(exc)},
            )

    @app.get("/metrics")
    async def prometheus_metrics(request: Request) -> Response:
        """Serve upstream Prometheus metrics merged with llama-gate admission metrics."""
        client: httpx.AsyncClient | None = request.app.state.http_client
        active_gate: DynamicAdmissionGate = request.app.state.gate
        cfg: GateConfig = request.app.state.config
        upstream_metrics = ""
        if client is not None:
            try:
                resp = await client.get("/metrics", timeout=cfg.probe_timeout)
                if resp.status_code == 200:
                    upstream_metrics = resp.text
            except Exception as exc:
                logger.debug("Failed to fetch upstream /metrics: %s", exc)

        body = render_gate_metrics(active_gate, upstream_metrics)
        return PlainTextResponse(content=body, media_type=PROMETHEUS_CONTENT_TYPE)

    @app.get("/slots")
    async def get_slots(request: Request) -> Response:
        """Transparent passthrough for upstream ``/slots`` inspection endpoint."""
        client: httpx.AsyncClient | None = request.app.state.http_client
        cfg: GateConfig = request.app.state.config
        if client is None:
            return Response(status_code=503, content=b"[]", media_type="application/json")
        try:
            resp = await client.get("/slots", timeout=cfg.probe_timeout)
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                media_type="application/json",
            )
        except httpx.HTTPError as exc:
            return _bad_gateway_response(exc)

    async def handle_completions(request: Request) -> Response:
        """Admit an inference request under token-length rules and proxy to upstream."""
        client: httpx.AsyncClient | None = request.app.state.http_client
        active_gate: DynamicAdmissionGate = request.app.state.gate
        cfg: GateConfig = request.app.state.config

        if client is None:
            return JSONResponse(status_code=503, content={"error": "llama-gate starting"})

        call_id = f"gate_{uuid.uuid4().hex[:8]}"
        raw_body = await request.body()
        try:
            parsed = json.loads(raw_body) if raw_body else {}
            body = parsed if isinstance(parsed, dict) else {}
        except Exception:
            body = {}

        is_streaming = bool(body.get("stream", False))
        tokens = estimate_prompt_tokens(body, chars_per_token=cfg.chars_per_token)

        raw_priority = request.headers.get("x-llama-gate-priority")
        if raw_priority is None and isinstance(body.get("x_priority"), str):
            raw_priority = body.get("x_priority")
        priority = (
            "background"
            if isinstance(raw_priority, str) and raw_priority.strip().lower() == "background"
            else "interactive"
        )

        req_timeout: float | None = None
        raw_timeout: object = request.headers.get("x-llama-gate-queue-timeout")
        if raw_timeout is None and "x_queue_timeout" in body:
            raw_timeout = body.get("x_queue_timeout")
        if raw_timeout is not None and not isinstance(raw_timeout, bool):
            try:
                parsed_timeout = float(str(raw_timeout).strip())
                if math.isfinite(parsed_timeout) and parsed_timeout >= 0.0:
                    req_timeout = parsed_timeout
            except ValueError:
                pass

        if "x_priority" in body or "x_queue_timeout" in body:
            body.pop("x_priority", None)
            body.pop("x_queue_timeout", None)
            raw_body = json.dumps(body, separators=(",", ":")).encode("utf-8")

        try:
            await active_gate.acquire(call_id, tokens, timeout=req_timeout, priority=priority)
        except asyncio.TimeoutError:
            retry_after = int(active_gate.calculate_dynamic_retry_after())
            effective_to = active_gate.effective_queue_timeout(req_timeout, priority=priority)
            logger.warning(
                "Admission timeout for %s after %.1fs (priority=%s, queue_depth=%d) | Returning 429 with Retry-After: %ds",
                call_id,
                effective_to,
                priority,
                len(active_gate.waiting_queue),
                retry_after,
            )
            return JSONResponse(
                status_code=429,
                headers={
                    "Retry-After": str(retry_after),
                    "X-Llama-Gate-Reason": "admission_timeout",
                    "X-Llama-Gate-Queue-Depth": str(len(active_gate.waiting_queue)),
                    "X-Llama-Gate-Priority-Applied": priority,
                },
                content={
                    "error": {
                        "message": (
                            f"All {active_gate.max_parallel_small} model execution slots are "
                            "currently busy. Dynamic retry-after calculated."
                        ),
                        "type": "rate_limit_error",
                        "code": 429,
                        "retry_after": retry_after,
                    }
                },
            )

        forward_headers = _apply_session_headers(
            filter_headers(request.headers.items()), request
        )
        target_url = _target_path(request)

        if is_streaming:
            try:
                upstream_req = client.build_request(
                    request.method,
                    target_url,
                    headers=forward_headers,
                    content=raw_body,
                )
                upstream_resp = await client.send(upstream_req, stream=True)
            except httpx.HTTPError as exc:
                await active_gate.release(call_id)
                logger.warning("Upstream stream connect error for %s: %s", call_id, exc)
                return _bad_gateway_response(exc)
            except BaseException:
                await active_gate.release(call_id)
                raise

            resp_headers = filter_headers(upstream_resp.headers.items())
            content_type = None
            for header_name in list(resp_headers):
                if header_name.lower() == "content-type":
                    content_type = resp_headers.pop(header_name)

            if upstream_resp.status_code < 400:
                resp_headers.setdefault("Cache-Control", "no-cache")
                resp_headers.setdefault("X-Accel-Buffering", "no")

            return StreamingResponse(
                _stream_upstream_response(upstream_resp, active_gate, call_id, request),
                status_code=upstream_resp.status_code,
                headers=resp_headers,
                media_type=content_type or "text/event-stream",
                background=BackgroundTask(active_gate.release, call_id),
            )

        try:
            resp = await client.request(
                method=request.method,
                url=target_url,
                headers=forward_headers,
                content=raw_body,
            )
            resp_headers = filter_headers(resp.headers.items())
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                headers=resp_headers,
            )
        except httpx.HTTPError as exc:
            logger.warning("Upstream request error for %s: %s", call_id, exc)
            return _bad_gateway_response(exc)
        finally:
            await active_gate.release(call_id)

    for completion_path in resolved_config.gated_paths:
        app.add_api_route(completion_path, handle_completions, methods=["POST"])

    @app.api_route(
        "/{path:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
    )
    async def catch_all_passthrough(request: Request, path: str) -> Response:
        """Transparent passthrough for non-gated endpoints (/v1/models, /props, etc.)."""
        del path
        client: httpx.AsyncClient | None = request.app.state.http_client
        if client is None:
            return JSONResponse(status_code=503, content={"error": "llama-gate starting"})

        raw_body = await request.body()
        forward_headers = _apply_session_headers(
            filter_headers(request.headers.items()), request
        )

        try:
            resp = await client.request(
                method=request.method,
                url=_target_path(request),
                headers=forward_headers,
                content=raw_body if raw_body else None,
            )
            resp_headers = filter_headers(resp.headers.items())
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                headers=resp_headers,
            )
        except httpx.HTTPError as exc:
            return _bad_gateway_response(exc)

    return app
