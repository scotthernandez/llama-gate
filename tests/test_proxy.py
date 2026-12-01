"""Integration tests for the FastAPI reverse proxy and SSE streaming lifecycle."""

from __future__ import annotations

import asyncio
import unittest

import httpx

from llama_gate.config import GateConfig
from llama_gate.gate import DynamicAdmissionGate
from llama_gate.metrics import PROMETHEUS_CONTENT_TYPE
from llama_gate.proxy import create_app


class TestLlamaGateProxy(unittest.IsolatedAsyncioTestCase):
    def _make_client(self, handler, *, config: GateConfig | None = None):
        cfg = config or GateConfig(reconcile_interval=0.0)
        gate = DynamicAdmissionGate.from_config(cfg)
        upstream_client = httpx.AsyncClient(
            base_url=cfg.upstream_url,
            transport=httpx.MockTransport(handler),
        )
        app = create_app(cfg, gate=gate, http_client=upstream_client)
        proxy_client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        )
        return app, gate, upstream_client, proxy_client

    async def test_health_endpoint_states(self) -> None:
        def healthy_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/health":
                return httpx.Response(200, json={"status": "ok"})
            return httpx.Response(404)

        _, _, up_ok, client_ok = self._make_client(healthy_handler)
        async with up_ok, client_ok:
            resp = await client_ok.get("/health")
            self.assertEqual(resp.status_code, 200)
            payload = resp.json()
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(payload["upstream"], "healthy")
            self.assertIn("active_small", payload["gate"])

        def unhealthy_handler(request: httpx.Request) -> httpx.Response:
            del request
            return httpx.Response(503, json={"status": "loading"})

        _, _, up_bad, client_bad = self._make_client(unhealthy_handler)
        async with up_bad, client_bad:
            resp = await client_bad.get("/health")
            self.assertEqual(resp.status_code, 503)
            self.assertEqual(resp.json()["status"], "upstream_unhealthy")

        def error_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        _, _, up_err, client_err = self._make_client(error_handler)
        async with up_err, client_err:
            resp = await client_err.get("/health")
            self.assertEqual(resp.status_code, 503)
            self.assertEqual(resp.json()["status"], "upstream_error")

    async def test_metrics_merged_and_fail_open(self) -> None:
        def ok_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/metrics":
                return httpx.Response(200, text="llamacpp_tokens_predicted_total 42\n")
            return httpx.Response(404)

        _, _, up_ok, client_ok = self._make_client(ok_handler)
        async with up_ok, client_ok:
            resp = await client_ok.get("/metrics")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.headers["content-type"], PROMETHEUS_CONTENT_TYPE)
            self.assertIn("llamacpp_tokens_predicted_total 42", resp.text)
            self.assertIn("llama_gate_active_slots", resp.text)
            self.assertIn("llama_gate_deep_threshold_tokens", resp.text)

        def fail_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused", request=request)

        _, _, up_fail, client_fail = self._make_client(fail_handler)
        async with up_fail, client_fail:
            resp = await client_fail.get("/metrics")
            self.assertEqual(resp.status_code, 200)
            self.assertIn("llama_gate_requests_total", resp.text)

    async def test_slots_passthrough_and_bad_gateway(self) -> None:
        def ok_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/slots":
                return httpx.Response(200, json=[{"id": 0, "is_processing": False}])
            return httpx.Response(404)

        _, _, up_ok, client_ok = self._make_client(ok_handler)
        async with up_ok, client_ok:
            resp = await client_ok.get("/slots")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json()[0]["id"], 0)

        def err_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("down", request=request)

        _, _, up_err, client_err = self._make_client(err_handler)
        async with up_err, client_err:
            resp = await client_err.get("/slots")
            self.assertEqual(resp.status_code, 502)

    async def test_gated_completion_routes_non_streaming(self) -> None:
        seen_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_paths.append(str(request.url))
            return httpx.Response(
                200,
                json={"id": "ok", "path": request.url.path},
                headers={"X-Upstream": "llama-server"},
            )

        _, gate, up, client = self._make_client(handler)
        gated_paths = [
            "/v1/chat/completions",
            "/v1/completions",
            "/completion",
            "/v1/messages",
            "/v1/responses",
        ]
        async with up, client:
            for idx, path in enumerate(gated_paths):
                resp = await client.post(
                    f"{path}?trace={idx}",
                    json={"messages": [{"role": "user", "content": "hi"}], "stream": False},
                )
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.headers.get("x-upstream"), "llama-server")
                self.assertEqual(resp.json()["path"], path)
                self.assertEqual(gate.active_small, 0)

            self.assertEqual(gate.metrics_requests_total["small"], len(gated_paths))
            self.assertEqual(len(seen_paths), len(gated_paths))
            self.assertTrue(all("?trace=" in url for url in seen_paths))

    async def test_streaming_sse_and_slot_release(self) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            del request
            chunks = [b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n', b"data: [DONE]\n\n"]
            return httpx.Response(
                200,
                content=b"".join(chunks),
                headers={"Content-Type": "text/event-stream"},
            )

        _, gate, up, client = self._make_client(handler)
        async with up, client:
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "stream"}], "stream": True},
            ) as resp:
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.headers.get("cache-control"), "no-cache")
                self.assertEqual(resp.headers.get("x-accel-buffering"), "no")
                body = (await resp.aread()).decode("utf-8")

            self.assertIn("data: [DONE]", body)
            await asyncio.sleep(0.02)
            self.assertEqual(gate.active_small, 0)
            self.assertEqual(gate.metrics_requests_total["small"], 1)

    async def test_streaming_upstream_error_status_propagated_and_slot_released(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            del request
            return httpx.Response(
                400,
                json={"error": {"message": "context exceeded"}},
            )

        _, gate, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "too long"}], "stream": True},
            )
            self.assertEqual(resp.status_code, 400)
            self.assertEqual(resp.json()["error"]["message"], "context exceeded")
            await asyncio.sleep(0.02)
            self.assertEqual(gate.active_small, 0)

    async def test_upstream_connect_error_returns_502_and_releases_slot(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("upstream unreachable", request=request)

        _, gate, up, client = self._make_client(handler)
        async with up, client:
            for stream_flag in (False, True):
                resp = await client.post(
                    "/v1/chat/completions",
                    json={"messages": [{"role": "user", "content": "hi"}], "stream": stream_flag},
                )
                self.assertEqual(resp.status_code, 502)
                self.assertEqual(gate.active_small, 0)

    async def test_429_backpressure_with_retry_after(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            del request
            return httpx.Response(200, json={"ok": True})

        cfg = GateConfig(max_parallel_small=1, queue_timeout=0.05, reconcile_interval=0.0)
        _, gate, up, client = self._make_client(handler, config=cfg)

        async with up, client:
            await gate.acquire("held_slot", tokens=500)
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "blocked"}]},
            )
            self.assertEqual(resp.status_code, 429)
            self.assertIn("retry-after", resp.headers)
            retry_val = int(resp.headers["retry-after"])
            self.assertGreaterEqual(retry_val, 5)
            body = resp.json()
            self.assertEqual(body["error"]["code"], 429)
            self.assertEqual(body["error"]["retry_after"], retry_val)
            await gate.release("held_slot")

    async def test_passthrough_and_hop_by_hop_header_stripping(self) -> None:
        captured_headers: dict[str, str] = {}
        captured_url: str = ""

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal captured_headers, captured_url
            captured_headers = dict(request.headers)
            captured_url = str(request.url)
            return httpx.Response(200, json={"models": ["local"]})

        _, gate, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.get(
                "/v1/models?all=true",
                headers={
                    "Connection": "X-Hop-Secret, keep-alive",
                    "X-Hop-Secret": "strip-me",
                    "X-Forward-Me": "keep-me",
                },
            )
            self.assertEqual(resp.status_code, 200)
            self.assertTrue(captured_url.endswith("/v1/models?all=true"))
            lowered = {k.lower(): v for k, v in captured_headers.items()}
            self.assertNotIn("x-hop-secret", lowered)
            self.assertEqual(lowered.get("x-forward-me"), "keep-me")
            self.assertEqual(gate.metrics_requests_total, {"small": 0, "deep": 0})

    async def test_lifespan_runs_discovery_without_closing_injected_client(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/slots":
                return httpx.Response(
                    200,
                    json=[{"id": i, "n_ctx": 65536, "is_processing": False} for i in range(4)],
                )
            return httpx.Response(200, json={"status": "ok"})

        app, gate, up, client = self._make_client(handler)
        async with up, client:
            async with app.router.lifespan_context(app):
                self.assertEqual(gate.max_parallel_small, 4)
                self.assertEqual(gate.deep_threshold, int(65536 * 0.38))
            self.assertFalse(up.is_closed)


if __name__ == "__main__":
    unittest.main()
