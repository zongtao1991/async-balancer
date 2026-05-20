"""健康检查器 — 定期探测后端可用性"""
import asyncio
import logging
import time

import aiohttp

from core.backend import Backend

logger = logging.getLogger(__name__)


class HealthChecker:
    def __init__(self, backends: list[Backend], config: dict):
        self.backends = backends
        self.interval = config.get("interval", 10)
        self.timeout = config.get("timeout", 5)
        self.healthy_threshold = config.get("healthy_threshold", 2)
        self.unhealthy_threshold = config.get("unhealthy_threshold", 3)
        self._consecutive_successes: dict[str, int] = {}
        self._consecutive_failures: dict[str, int] = {}

    async def start(self):
        while True:
            await self._check_all()
            await asyncio.sleep(self.interval)

    async def _check_all(self):
        tasks = [self._check_backend(b) for b in self.backends]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _check_backend(self, backend: Backend):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{backend.url}/health",
                    timeout=aiohttp.ClientTimeout(total=self.timeout),
                ) as resp:
                    if resp.status == 200:
                        self._handle_success(backend)
                    else:
                        self._handle_failure(backend)
        except Exception:
            self._handle_failure(backend)

    def _handle_success(self, backend: Backend):
        name = backend.name
        self._consecutive_failures[name] = 0
        count = self._consecutive_successes.get(name, 0) + 1
        self._consecutive_successes[name] = count

        if count >= self.healthy_threshold:
            backend.healthy = True
            backend._last_check_time = time.time()

    def _handle_failure(self, backend: Backend):
        name = backend.name
        self._consecutive_successes[name] = 0
        count = self._consecutive_failures.get(name, 0) + 1
        self._consecutive_failures[name] = count

        if count >= self.unhealthy_threshold:
            backend.healthy = False
            backend._last_check_time = time.time()

    def get_healthy_backends(self) -> list[Backend]:
        return [b for b in self.backends if b.healthy]
