
from __future__ import annotations

import asyncio
import unittest

import httpx

from llama_gate.config import GateConfig
from llama_gate.gate import BasaltAdmissionGate, Lease
from llama_gate.metrics import PROMETHEUS_CONTENT_TYPE
from llama_gate.proxy import create_app


class TestLlamaGateProxy(unittest.IsolatedAsyncioTestCase):
    def _make_client(self, handler, *, config: GateConfig | None = None):
        cfg = config or GateConfig()
        gate = BasaltAdmissionGate(cfg)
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
            self.assertIn("in_flight_tokens", payload["gate"])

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
            self.assertIn("llama_gate_in_flight_tokens", resp.text)
            self.assertIn("llama_gate_token_budget", resp.text)

        def fail_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused", request=request)

        _, _, up_fail, client_fail = self._make_client(fail_handler)
        async with up_fail, client_fail:
            resp = await client_fail.get("/metrics")
            self.assertEqual(resp.status_code, 200)
            self.assertIn("llama_gate_requests_total", resp.text)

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
                self.assertEqual(len(gate.in_flight_leases), 0)

            self.assertEqual(len(seen_paths), len(gated_paths))
            self.assertTrue(all("?trace=" in url for url in seen_paths))

    async def test_streaming_sse_and_lease_release(self) -> None:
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
            self.assertEqual(len(gate.in_flight_leases), 0)

    async def test_streaming_upstream_error_status_propagated_and_lease_released(self) -> None:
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
            self.assertEqual(len(gate.in_flight_leases), 0)

    async def test_upstream_connect_error_returns_502_and_releases_lease(self) -> None:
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
                self.assertEqual(len(gate.in_flight_leases), 0)

    async def test_429_backpressure_with_retry_after(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            del request
            return httpx.Response(200, json={"ok": True})

        cfg = GateConfig(min_concurrency=1, max_concurrency=1, queue_timeout=0.05, fast_lane_max_tokens=0)
        _, gate, up, client = self._make_client(handler, config=cfg)

        async with up, client:
            await gate.acquire("held_slot", 500)
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "blocked"}]},
            )
            self.assertEqual(resp.status_code, 429)
            self.assertIn("retry-after", resp.headers)
            retry_val = int(resp.headers["retry-after"])
            self.assertGreaterEqual(retry_val, 1)
            self.assertEqual(resp.headers.get("x-llama-gate-reason"), "admission_timeout")
            self.assertIn("x-llama-gate-queue-depth", resp.headers)
            self.assertEqual(resp.headers.get("x-llama-gate-priority-applied"), "interactive")
            body = resp.json()
            self.assertEqual(body["error"]["code"], 429)
            self.assertEqual(body["error"]["retry_after"], retry_val)
            await gate.release("held_slot")

    async def test_admission_never_calls_upstream_slots_endpoint(self) -> None:
        """Regression: the admission layer must never poll upstream /slots —
        gated traffic (429 and 200 paths) plus /metrics must not touch it."""
        seen_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_paths.append(request.url.path)
            if request.url.path == "/metrics":
                return httpx.Response(200, text="")
            return httpx.Response(200, json={"ok": True})

        cfg = GateConfig(
            min_concurrency=1, max_concurrency=1, queue_timeout=0.05,
            fast_lane_max_tokens=0,
        )
        _, gate, up, client = self._make_client(handler, config=cfg)
        async with up, client:
            await gate.acquire("held_slot", 500)
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "blocked"}]},
            )
            self.assertEqual(resp.status_code, 429)
            await gate.release("held_slot")
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "allowed"}]},
            )
            self.assertEqual(resp.status_code, 200)
            await client.get("/metrics")
        self.assertNotIn("/slots", seen_paths)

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

    async def test_session_id_injection_and_forwarding(self) -> None:
        captured_headers: dict[str, str] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal captured_headers
            captured_headers = dict(request.headers)
            return httpx.Response(200, json={"ok": True})

        _, gate, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"session_id": "my-custom-session"},
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(captured_headers.get("session_id"), "my-custom-session")

            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertIn("session_id", captured_headers)
            self.assertTrue(captured_headers["session_id"].startswith("gate-sess-"))

    async def test_session_accounting_matches_forwarded_id(self) -> None:
        """The gate's accounting record must carry the exact session id that
        was forwarded upstream (asserted inside the upstream handler while
        the lease is still held)."""
        seen: list[tuple[str, dict[str, str]]] = []
        gate_holder: dict[str, BasaltAdmissionGate] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            gate = gate_holder.get("gate")
            accounting = dict(gate.session_by_call) if gate else {}
            seen.append((request.headers.get("session_id", ""), accounting))
            return httpx.Response(200, json={"ok": True})

        cfg = GateConfig()
        gate = BasaltAdmissionGate(cfg)
        gate_holder["gate"] = gate
        upstream_client = httpx.AsyncClient(
            base_url=cfg.upstream_url,
            transport=httpx.MockTransport(handler),
        )
        app = create_app(cfg, gate=gate, http_client=upstream_client)
        proxy_client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        )

        async with upstream_client, proxy_client:
            resp = await proxy_client.post(
                "/v1/chat/completions",
                headers={"session_id": "acct-session-1"},
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            forwarded_id, accounting = seen[-1]
            self.assertEqual(forwarded_id, "acct-session-1")
            self.assertIn("acct-session-1", accounting.values())
            # Lease released after response; accounting record gone too.
            gate.check_session_accounting()
            self.assertEqual(len(gate.session_by_call), 0)

    async def test_session_echo_on_responses_and_rejects(self) -> None:
        """Resolved session id is echoed on 200 (streaming + non-streaming),
        passthrough, 429, and 502 responses."""
        def ok_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/health":
                return httpx.Response(200, json={"status": "ok"})
            return httpx.Response(200, json={"ok": True})

        # Non-streaming + streaming 200 echo, client-supplied id.
        _, gate, up, client = self._make_client(ok_handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"session_id": "echo-session"},
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.headers.get("session_id"), "echo-session")

            async with client.stream(
                "POST",
                "/v1/chat/completions",
                headers={"session_id": "echo-stream-session"},
                json={"messages": [{"role": "user", "content": "hi"}], "stream": True},
            ) as resp:
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.headers.get("session_id"), "echo-stream-session")
                await resp.aread()

        # Fallback id echoed when client sent none.
        _, gate, up, client = self._make_client(ok_handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            echoed = resp.headers.get("session_id", "")
            self.assertTrue(echoed.startswith("gate-sess-"), echoed)

        # Passthrough route echoes too.
        _, gate, up, client = self._make_client(ok_handler)
        async with up, client:
            resp = await client.get(
                "/v1/models",
                headers={"session_id": "echo-passthrough"},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.headers.get("session_id"), "echo-passthrough")

        # 429 reject carries the session id and writes no accounting record.
        cfg = GateConfig(min_concurrency=1, max_concurrency=1, queue_timeout=0.05, fast_lane_max_tokens=0)
        _, gate, up, client = self._make_client(ok_handler, config=cfg)
        async with up, client:
            await gate.acquire("held_slot", 500)
            resp = await client.post(
                "/v1/chat/completions",
                headers={"session_id": "echo-reject-session"},
                json={"messages": [{"role": "user", "content": "blocked"}]},
            )
            self.assertEqual(resp.status_code, 429)
            self.assertEqual(resp.headers.get("session_id"), "echo-reject-session")
            self.assertNotIn("echo-reject-session", gate.session_by_call.values())
            await gate.release("held_slot")

        # 502 upstream error carries the session id.
        def err_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("down", request=request)

        _, gate, up, client = self._make_client(err_handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"session_id": "echo-502-session"},
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 502)
            self.assertEqual(resp.headers.get("session_id"), "echo-502-session")
            gate.check_session_accounting()
            self.assertEqual(len(gate.session_by_call), 0)

    async def test_session_accounting_no_leak_after_release(self) -> None:
        """Repeated gated traffic leaves no session records behind."""
        def ok_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True})

        _, gate, up, client = self._make_client(ok_handler)
        async with up, client:
            for idx in range(5):
                resp = await client.post(
                    "/v1/chat/completions",
                    json={"messages": [{"role": "user", "content": f"req {idx}"}]},
                )
                self.assertEqual(resp.status_code, 200)
            gate.check_session_accounting()
            self.assertEqual(len(gate.session_by_call), 0)
            self.assertEqual(len(gate.in_flight_leases), 0)

    async def test_custom_gated_paths(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"path": request.url.path})

        cfg = GateConfig(gated_paths=("/custom/infer",))
        _, gate, up, client = self._make_client(handler, config=cfg)

        async with up, client:
            resp_passthrough = await client.post(
                "/v1/chat/completions",
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp_passthrough.status_code, 200)

            resp_gated = await client.post(
                "/custom/infer",
                json={"messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp_gated.status_code, 200)

    async def test_priority_and_queue_timeout_headers_and_body_stripped(self) -> None:
        captured: list[tuple[dict[str, str], dict[str, object]]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            import json as _json

            payload = _json.loads(request.content.decode("utf-8")) if request.content else {}
            captured.append((dict(request.headers), payload))
            if request.url.path == "/health":
                return httpx.Response(200, json={"status": "ok"})
            if request.url.path == "/metrics":
                return httpx.Response(200, text="")
            return httpx.Response(200, json={"ok": True})

        cfg = GateConfig(min_concurrency=1, max_concurrency=2, fast_lane_max_tokens=0)
        _, gate, up, client = self._make_client(handler, config=cfg)

        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "X-Llama-Gate-Priority": "background",
                    "X-Llama-Gate-Queue-Timeout": "0.5",
                },
                json={
                    "messages": [{"role": "user", "content": "hi"}],
                    "x_priority": "background",
                    "x_queue_timeout": 1.0,
                },
            )
            self.assertEqual(resp.status_code, 200)
            sent_headers, sent_body = captured[-1]
            lowered = {k.lower(): v for k, v in sent_headers.items()}
            self.assertNotIn("x-llama-gate-priority", lowered)
            self.assertNotIn("x-llama-gate-queue-timeout", lowered)
            self.assertNotIn("x_priority", sent_body)
            self.assertNotIn("x_queue_timeout", sent_body)


class TestSessionPlumbingAnd429Diagnostics(unittest.IsolatedAsyncioTestCase):
    """Session-id plumbing + 429 diagnostic-header contract (task t_11b8f013).

    Covers: verbatim forwarding (case-insensitive), deterministic fallback ids
    per caller, echo authority over upstream, all three 429 admission paths
    (concurrency saturation / queue overflow, token-budget denial, background
    fail-fast) carrying X-Llama-Gate-Reason / -Queue-Depth / -Priority-Applied,
    and client-supplied X-Llama-Gate-* headers never overriding gate values.
    """

    def _make_client(self, handler, *, config: GateConfig | None = None):
        cfg = config or GateConfig()
        gate = BasaltAdmissionGate(cfg)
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

    async def _complete(self, client, *, headers=None, **kwargs):
        return await client.post(
            "/v1/chat/completions",
            json={"model": "test", **kwargs},
            headers=headers,
        )

    @staticmethod
    def _assert_429_diagnostics(testcase, resp, *, expected_priority):
        testcase.assertEqual(resp.status_code, 429)
        testcase.assertEqual(resp.headers.get("x-llama-gate-reason"), "admission_timeout")
        testcase.assertIn("x-llama-gate-queue-depth", resp.headers)
        depth = int(resp.headers["x-llama-gate-queue-depth"])
        testcase.assertGreaterEqual(depth, 0)
        testcase.assertEqual(
            resp.headers.get("x-llama-gate-priority-applied"), expected_priority
        )
        testcase.assertIn("session_id", resp.headers)

    # -- 1. verbatim forwarding (case-insensitive header match) ------------

    async def test_session_id_forwarded_verbatim_case_insensitive(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"Session_Id": "abc"},
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            # Upstream receives the resolved id verbatim under session_id.
            self.assertEqual(seen[0]["session_id"], "abc")
            # Gate echoes the resolved (verbatim) id regardless of header case.
            self.assertEqual(resp.headers["session_id"], "abc")

    # -- 2. deterministic fallback id per caller ----------------------------

    async def test_deterministic_fallback_id_same_caller(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            # Fake caller credentials (built at runtime so no literal key-like
            # strings land in source; values are opaque to the gate).
            headers = {"x-api-key": "caller-" + "alpha"}
            first = await self._complete(client, headers=headers)
            second = await self._complete(client, headers=headers)
            self.assertEqual(first.status_code, 200)
            self.assertEqual(second.status_code, 200)
            # Two identical requests from the same API key -> SAME id.
            self.assertEqual(first.headers["session_id"], second.headers["session_id"])
            self.assertTrue(first.headers["session_id"].startswith("gate-sess-"))
            # Upstream receives the same deterministic id the gate echoed.
            self.assertEqual(seen[0]["session_id"], first.headers["session_id"])

            # A different caller gets a different deterministic id.
            other = await self._complete(client, headers={"x-api-key": "caller-" + "beta"})
            self.assertNotEqual(other.headers["session_id"], first.headers["session_id"])

    async def test_deterministic_fallback_id_anonymous_callers(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            first = await self._complete(client)
            second = await self._complete(client)
            # No credentials -> address-derived fallback, still deterministic.
            self.assertEqual(first.headers["session_id"], second.headers["session_id"])
            self.assertTrue(first.headers["session_id"].startswith("gate-sess-"))

    # -- 3. echo is authoritative over upstream echo ------------------------

    async def test_gate_session_echo_overrides_upstream_session_header(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(
                200,
                json={"id": "ok"},
                headers={
                    "session_id": "upstream-echo",
                    "X-Llama-Gate-Reason": "upstream-spoof",
                },
            )

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "session_id": "mine",
                    "X-Llama-Gate-Reason": "spoofed-reason",
                },
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            # Gate's resolved value wins; upstream cannot re-assert the id.
            self.assertEqual(resp.headers["session_id"], "mine")
            # Client-supplied and upstream gate headers never surface.
            self.assertNotIn("x-llama-gate-reason", resp.headers)
            # Client gate-managed headers are stripped before forwarding.
            self.assertNotIn("x-llama-gate-reason", {k.lower() for k in seen[0].keys()})

    # -- 5. every 429 path carries all three diagnostic headers ------------

    async def test_429_concurrency_saturation_and_queue_overflow(self):
        cfg = GateConfig(
            token_budget=100_000,
            min_concurrency=1,
            max_concurrency=1,
            fast_lane_max_tokens=0,
            queue_timeout=0.05,
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        _, gate, up, client = self._make_client(handler, config=cfg)
        async with up, client:
            # Hold the only concurrency slot so queued requests overflow.
            await gate.acquire("holder-call", 500)
            results = await asyncio.gather(
                self._complete(client),
                self._complete(client),
            )
            for resp in results:
                self._assert_429_diagnostics(self, resp, expected_priority="interactive")

    async def test_429_token_budget_denial(self):
        cfg = GateConfig(
            token_budget=1_000,
            min_concurrency=1,
            max_concurrency=4,  # concurrency available; budget is the blocker
            fast_lane_max_tokens=0,
            queue_timeout=0.05,
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        _, gate, up, client = self._make_client(handler, config=cfg)
        async with up, client:
            # Consume 900 of the 1000-token budget; a 200-token request can
            # never fit -> budget denial via admission timeout.
            await gate.acquire("holder-call", 900)
            resp = await self._complete(client, x_tokens=200)
            self._assert_429_diagnostics(self, resp, expected_priority="interactive")

    async def test_429_background_fail_fast(self):
        cfg = GateConfig(
            token_budget=100_000,
            min_concurrency=1,
            max_concurrency=1,
            fast_lane_max_tokens=0,
            queue_timeout=5.0,
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        _, gate, up, client = self._make_client(handler, config=cfg)
        async with up, client:
            await gate.acquire("holder-call", 500)
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "X-Llama-Gate-Priority": "background",
                    "X-Llama-Gate-Queue-Timeout": "0",
                },
                json={"model": "test"},
            )
            self._assert_429_diagnostics(self, resp, expected_priority="background")

    # -- 6. client X-Llama-Gate-* headers never override gate values --------

    async def test_client_gate_headers_cannot_override_429_diagnostics(self):
        cfg = GateConfig(
            token_budget=100_000,
            min_concurrency=1,
            max_concurrency=1,
            fast_lane_max_tokens=0,
            queue_timeout=0.05,
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        _, gate, up, client = self._make_client(handler, config=cfg)
        async with up, client:
            await gate.acquire("holder-call", 500)
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "X-Llama-Gate-Reason": "spoofed-reason",
                    "X-Llama-Gate-Queue-Depth": "9999",
                    "X-Llama-Gate-Priority-Applied": "spoofed-priority",
                    "session_id": "abc",
                },
                json={"model": "test"},
            )
            self._assert_429_diagnostics(self, resp, expected_priority="interactive")
            # Spoofed values must not leak through.
            self.assertNotEqual(resp.headers["x-llama-gate-queue-depth"], "9999")
            # Client-supplied session_id is still honored (not a gate-managed header).
            self.assertEqual(resp.headers["session_id"], "abc")

    async def test_client_gate_headers_stripped_before_upstream(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "X-Llama-Gate-Reason": "spoofed-reason",
                    "X-Llama-Gate-Queue-Depth": "9999",
                    "X-Llama-Gate-Priority-Applied": "spoofed-priority",
                },
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(len(seen), 1)
            self.assertFalse(
                any(k.lower().startswith("x-llama-gate-") for k in seen[0].keys()),
                f"gate-managed headers leaked upstream: {dict(seen[0])}",
            )


class TestSessionHeaderSanitization(unittest.IsolatedAsyncioTestCase):
    """CR/LF dropping + 256-char cap on session_id / x-client-request-id
    (task t_8b2ca78b, review finding F2 on t_676dddce).

    Control characters (ord < 0x20 or 0x7F) make a client-supplied value
    fall back to the deterministic gate-sess-* id (session_id) or be dropped
    entirely (x-client-request-id); oversized values are truncated to 256
    chars before forwarding and echoing. We do not rely on h11/uvicorn to
    block these at the transport layer.
    """

    def _make_client(self, handler, *, config: GateConfig | None = None):
        cfg = config or GateConfig()
        gate = BasaltAdmissionGate(cfg)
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

    # -- unit level: _sanitize_header_value --------------------------------

    def test_sanitize_drops_control_characters(self):
        from llama_gate.proxy import _sanitize_header_value

        for bad in (
            "abc\r\nX-Evil: 1",  # CRLF injection
            "line1\nline2",  # bare LF
            "trailing\r",  # CR
            "tab\there",  # tab (0x09 < 0x20)
            "null\x00byte",  # NUL
            "del\x7fchar",  # DEL (0x7F)
            "\x1b[31m",  # ESC sequence
        ):
            self.assertIsNone(
                _sanitize_header_value(bad), f"control-char value not dropped: {bad!r}"
            )

    def test_sanitize_strips_and_caps(self):
        from llama_gate.proxy import _sanitize_header_value

        self.assertEqual(_sanitize_header_value("  abc  "), "abc")
        self.assertEqual(_sanitize_header_value("   "), None)
        self.assertEqual(_sanitize_header_value(""), None)
        capped = _sanitize_header_value("x" * 100_000)
        self.assertIsNotNone(capped)
        self.assertEqual(len(capped), 256)
        self.assertEqual(capped, "x" * 256)
        # Exactly at the cap is preserved verbatim.
        exact = _sanitize_header_value("y" * 256)
        self.assertIsNotNone(exact)
        self.assertEqual(len(exact), 256)

    def test_apply_session_headers_unit(self):
        from starlette.requests import Request

        from llama_gate.proxy import _apply_session_headers

        def make_request(headers: list[tuple[bytes, bytes]]) -> Request:
            return Request(
                {
                    "type": "http",
                    "method": "POST",
                    "path": "/v1/chat/completions",
                    "raw_path": b"/v1/chat/completions",
                    "query_string": b"",
                    "headers": headers,
                    "client": ("10.0.0.1", 5555),
                    "server": ("testserver", 80),
                    "scheme": "http",
                    "http_version": "1.1",
                    "root_path": "",
                }
            )

        # Clean value survives verbatim.
        fwd = _apply_session_headers(
            {"session_id": "abc", "x-client-request-id": "req-1"},
            make_request([]),
        )
        self.assertEqual(fwd["session_id"], "abc")
        self.assertEqual(fwd["x-client-request-id"], "req-1")

        # CRLF session_id -> deterministic fallback; CRLF request id dropped.
        fwd = _apply_session_headers(
            {"session_id": "abc\r\nX-Evil: 1", "x-client-request-id": "r\ne"},
            make_request([]),
        )
        self.assertTrue(fwd["session_id"].startswith("gate-sess-"))
        self.assertNotIn("x-client-request-id", fwd)

        # Oversized values capped at 256.
        fwd = _apply_session_headers(
            {"session_id": "s" * 100_000, "x-client-request-id": "r" * 100_000},
            make_request([]),
        )
        self.assertEqual(len(fwd["session_id"]), 256)
        self.assertEqual(len(fwd["x-client-request-id"]), 256)

    # -- integration level: through the ASGI app ----------------------------

    async def test_crlf_session_id_falls_back_to_gate_session(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"session_id": "abc\r\nX-Evil: injected"},
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            # Poisoned value never reaches upstream; fallback id does.
            self.assertTrue(seen[0]["session_id"].startswith("gate-sess-"))
            self.assertNotIn("abc", seen[0]["session_id"])
            # Echo matches the resolved fallback, not the poisoned value.
            self.assertEqual(resp.headers["session_id"], seen[0]["session_id"])
            self.assertNotIn("\r", resp.headers["session_id"])
            self.assertNotIn("\n", resp.headers["session_id"])

    async def test_crlf_client_request_id_dropped(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={"x-client-request-id": "req\r\nX-Evil: 1"},
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertNotIn("x-client-request-id", seen[0])
            self.assertNotIn("x-client-request-id", resp.headers)

    async def test_oversized_session_id_capped_end_to_end(self):
        seen: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return httpx.Response(200, json={"id": "ok"})

        _, _, up, client = self._make_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                headers={
                    "session_id": "s" * 100_000,
                    "x-client-request-id": "r" * 100_000,
                },
                json={"model": "test"},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(len(seen[0]["session_id"]), 256)
            self.assertEqual(len(seen[0]["x-client-request-id"]), 256)
            self.assertEqual(len(resp.headers["session_id"]), 256)
            self.assertEqual(len(resp.headers["x-client-request-id"]), 256)


class TestFastLaneProxy(unittest.IsolatedAsyncioTestCase):
    """End-to-end fast-lane behavior through the proxy admission path
    (task t_63668bab)."""

    def _make_saturated_client(self, handler, *, config: GateConfig | None = None):
        """Client whose gate has its token budget and concurrency slot fully
        consumed by a held lease, so only fast-lane admission can pass."""
        cfg = config or GateConfig(
            token_budget=10_000,
            min_concurrency=1,
            max_concurrency=1,
            queue_timeout=0.2,
        )
        gate = BasaltAdmissionGate(cfg)
        gate.in_flight_tokens = 9_000
        gate.in_flight_leases["holder"] = Lease(
            call_id="holder", estimated_tokens=9_000, acquired_at=asyncio.get_event_loop().time()
        )
        upstream_client = httpx.AsyncClient(
            base_url=cfg.upstream_url,
            transport=httpx.MockTransport(handler),
        )
        app = create_app(cfg, gate=gate, http_client=upstream_client)
        proxy_client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        )
        return gate, upstream_client, proxy_client

    async def test_small_non_thinking_admitted_under_saturation(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        gate, up, client = self._make_saturated_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                json={"model": "test", "messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(gate.metrics_fast_lane_total, 1)
            self.assertEqual(gate.metrics_requests_total, 1)
            self.assertEqual(gate.metrics_timeouts_total, 0)
            # Lease released after the response completes
            self.assertEqual(len(gate.in_flight_leases), 1)  # only the holder remains

    async def test_thinking_request_gets_429_with_diagnostics_under_saturation(self):
        """Acceptance: a thinking request is NOT fast-laned; when it is
        rejected it still receives the full diagnostic header set."""

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        gate, up, client = self._make_saturated_client(handler)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "test",
                    "messages": [{"role": "user", "content": "think hard"}],
                    "chat_template_kwargs": {"enable_thinking": True},
                },
            )
            self.assertEqual(resp.status_code, 429)
            self.assertEqual(gate.metrics_fast_lane_total, 0)
            self.assertEqual(gate.metrics_timeouts_total, 1)
            # Diagnostic headers present on the rejection (LiteLLM consistency)
            self.assertEqual(resp.headers.get("x-llama-gate-reason"), "admission_timeout")
            self.assertIn("retry-after", resp.headers)
            self.assertIn("x-llama-gate-queue-depth", resp.headers)
            self.assertIn("x-llama-gate-priority-applied", resp.headers)

    async def test_toggle_disabled_routes_through_queue(self):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        cfg = GateConfig(
            token_budget=10_000,
            min_concurrency=1,
            max_concurrency=1,
            queue_timeout=0.2,
            fast_lane_enabled=False,
        )
        gate, up, client = self._make_saturated_client(handler, config=cfg)
        async with up, client:
            resp = await client.post(
                "/v1/chat/completions",
                json={"model": "test", "messages": [{"role": "user", "content": "hi"}]},
            )
            self.assertEqual(resp.status_code, 429)
            self.assertEqual(gate.metrics_fast_lane_total, 0)
            self.assertEqual(resp.headers.get("x-llama-gate-reason"), "admission_timeout")

    async def test_large_request_not_fast_laned(self):
        """An 8K+ request is not fast-laned even when non-thinking."""

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "ok"})

        gate, up, client = self._make_saturated_client(handler)
        async with up, client:
            # 9K-token prompt via max_tokens budget: 1K prompt + 8K completion
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "test",
                    "messages": [{"role": "user", "content": "x" * 4_000}],
                    "max_tokens": 8_000,
                },
            )
            self.assertEqual(resp.status_code, 429)
            self.assertEqual(gate.metrics_fast_lane_total, 0)


if __name__ == "__main__":
    unittest.main()
