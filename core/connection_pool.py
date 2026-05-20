"""连接池 — 管理到后端的 HTTP 连接"""
import asyncio
import logging

import aiohttp

logger = logging.getLogger(__name__)


class ConnectionPool:
    def __init__(self, max_connections: int = 100, max_connections_per_host: int = 30):
        self.max_connections = max_connections
        self.max_connections_per_host = max_connections_per_host
        self._semaphore = asyncio.Semaphore(max_connections)
        self._host_semaphores: dict[str, asyncio.Semaphore] = {}
        self._active_count = 0
        self._total_acquired = 0
        self._total_released = 0

    def _get_host_semaphore(self, host: str) -> asyncio.Semaphore:
        if host not in self._host_semaphores:
            self._host_semaphores[host] = asyncio.Semaphore(self.max_connections_per_host)
        return self._host_semaphores[host]

    async def acquire(self, host: str):
        await self._semaphore.acquire()
        host_sem = self._get_host_semaphore(host)
        await host_sem.acquire()
        self._active_count += 1
        self._total_acquired += 1

    def release(self, host: str):
        host_sem = self._get_host_semaphore(host)
        host_sem.release()
        self._semaphore.release()
        self._active_count = max(0, self._active_count - 1)
        self._total_released += 1

    async def request(self, method: str, url: str, host: str, **kwargs):
        await self.acquire(host)
        try:
            timeout = aiohttp.ClientTimeout(total=kwargs.pop("timeout", 30))
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.request(method, url, **kwargs) as resp:
                    body = await resp.read()
                    return resp.status, dict(resp.headers), body
        except Exception as e:
            logger.error(f"Pool request error for {url}: {e}")
            raise
        finally:
            self.release(host)

    def stats(self) -> dict:
        return {
            "active": self._active_count,
            "max": self.max_connections,
            "total_acquired": self._total_acquired,
            "total_released": self._total_released,
            "host_pools": len(self._host_semaphores),
        }
