"""代理服务器 — 接收客户端请求并转发"""
import asyncio
import logging

from aiohttp import web

from core.balancer import LoadBalancer

logger = logging.getLogger(__name__)


class ProxyServer:
    def __init__(self, balancer: LoadBalancer, config: dict):
        self.balancer = balancer
        self.host = config.get("host", "0.0.0.0")
        self.port = config.get("port", 8080)
        self._app = web.Application()
        self._app.router.add_route("*", "/api/stats", self._handle_stats)
        self._app.router.add_route("*", "/health", self._handle_health)
        self._app.router.add_route("*", "/api/backends", self._handle_backends)
        self._app.router.add_route("*", "/{path:.*}", self._handle_proxy)

    async def start(self):
        runner = web.AppRunner(self._app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"Proxy server started on {self.host}:{self.port}")

        while True:
            await asyncio.sleep(3600)

    async def _handle_proxy(self, request: web.Request) -> web.Response:
        method = request.method
        path = request.path_qs
        headers = dict(request.headers)
        headers.pop("Host", None)

        body = await request.read()

        try:
            result = await asyncio.wait_for(
                self.balancer.forward_request(method, path, headers, body),
                timeout=self.balancer.request_timeout,
            )
        except asyncio.TimeoutError:
            logger.warning(f"Request timeout after {self.balancer.request_timeout}s")
            return web.Response(status=504, text="Gateway Timeout")

        if result is None:
            return web.Response(status=502, text="No healthy backend available")

        status, resp_headers, resp_body = result

        response_headers = {
            k: v for k, v in resp_headers.items()
            if k.lower() not in ("transfer-encoding", "content-encoding", "content-length")
        }

        return web.Response(
            status=status,
            headers=response_headers,
            body=resp_body,
        )

    async def _handle_stats(self, request: web.Request) -> web.Response:
        stats = await self.balancer.stats()
        return web.json_response(stats)

    async def _handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _handle_backends(self, request: web.Request) -> web.Response:
        if request.method == "GET":
            stats = await self.balancer.stats()
            return web.json_response(stats["backends"])
        return web.Response(status=405)
