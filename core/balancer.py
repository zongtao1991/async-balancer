"""负载均衡器 — 请求分发核心"""
import asyncio
import logging

from core.backend import Backend
from core.circuit_breaker import CircuitBreaker
from core.connection_pool import ConnectionPool

logger = logging.getLogger(__name__)


class LoadBalancer:
    POOL_TIMEOUT = 10

    def __init__(self, config: dict):
        self.backends: list[Backend] = []
        self.strategy = config.get("strategy", "weighted_round_robin")
        self.request_timeout = config.get("request_timeout", 30)

        self._circuit_breakers: dict[str, CircuitBreaker] = {}
        self._pool = ConnectionPool(
            max_connections=config.get("max_connections", 100),
            max_connections_per_host=config.get("max_connections_per_host", 30),
        )
        self._total_forwarded = 0
        self._total_rejected = 0
        self._backends_lock = asyncio.Lock()

        for b_cfg in config.get("backends", []):
            self._add_backend(b_cfg)

    def _add_backend(self, b_cfg: dict):
        backend = Backend(
            host=b_cfg["host"],
            port=b_cfg["port"],
            weight=b_cfg.get("weight", 1),
            name=b_cfg.get("name", ""),
        )
        self.backends.append(backend)
        self._circuit_breakers[backend.name] = CircuitBreaker(
            failure_threshold=b_cfg.get("circuit_breaker_threshold", 5),
            half_open_timeout=b_cfg.get("circuit_breaker_timeout", 30),
        )

    async def get_next_backend(self) -> Backend | None:
        async with self._backends_lock:
            backends_snapshot = list(self.backends)
        healthy = [b for b in backends_snapshot if b.healthy]
        if not healthy:
            return None

        if self.strategy == "weighted_round_robin":
            return self._weighted_round_robin(healthy)
        elif self.strategy == "least_connections":
            return self._least_connections(healthy)
        else:
            return healthy[0]

    def _weighted_round_robin(self, backends: list[Backend]) -> Backend:
        total_weight = sum(b.weight for b in backends)
        if total_weight == 0:
            return backends[0]

        selected = None
        max_current = -1
        for b in backends:
            b._current_weight += b.weight
            if b._current_weight > max_current:
                max_current = b._current_weight
                selected = b

        if selected:
            selected._current_weight -= total_weight

        return selected

    def _least_connections(self, backends: list[Backend]) -> Backend:
        return min(backends, key=lambda b: b.active_connections)

    def get_circuit_breaker(self, backend_name: str) -> CircuitBreaker:
        if backend_name not in self._circuit_breakers:
            self._circuit_breakers[backend_name] = CircuitBreaker()
        return self._circuit_breakers[backend_name]

    async def forward_request(self, method: str, path: str, headers: dict,
                               body: bytes = None) -> tuple | None:
        backend = await self.get_next_backend()
        if backend is None:
            self._total_rejected += 1
            return None

        cb = self.get_circuit_breaker(backend.name)
        if not cb.allow_request():
            self._total_rejected += 1
            return None

        backend.record_request()
        url = f"{backend.url}{path}"

        try:
            status, resp_headers, resp_body = await self._pool.request(
                method, url, backend.host,
                headers=headers, data=body, timeout=self.POOL_TIMEOUT,
            )
            success = 200 <= status < 500
            if success:
                cb.record_success()
            else:
                cb.record_failure()
            backend.record_response(success)
            self._total_forwarded += 1
            return status, resp_headers, resp_body
        except Exception as e:
            cb.record_failure()
            backend.record_response(False)
            logger.error(f"Forward to {backend.name} failed: {e}")
            return None

    async def apply_config(self, new_config: dict):
        new_backends = new_config.get("backends", [])
        async with self._backends_lock:
            existing_names = {b.name for b in self.backends}
            new_names = {b.get("name", f"{b['host']}:{b['port']}") for b in new_backends}

            self.backends[:] = [b for b in self.backends if b.name in new_names]

            for b_cfg in new_backends:
                name = b_cfg.get("name", f"{b_cfg['host']}:{b_cfg['port']}")
                if name in existing_names:
                    for b in self.backends:
                        if b.name == name:
                            b.weight = b_cfg.get("weight", b.weight)
                            break
                else:
                    backend = Backend(
                        host=b_cfg["host"],
                        port=b_cfg["port"],
                        weight=b_cfg.get("weight", 1),
                        name=b_cfg.get("name", ""),
                    )
                    self.backends.append(backend)
                    self._circuit_breakers[backend.name] = CircuitBreaker(
                        failure_threshold=b_cfg.get("circuit_breaker_threshold", 5),
                        half_open_timeout=b_cfg.get("circuit_breaker_timeout", 30),
                    )

        self.strategy = new_config.get("strategy", self.strategy)

    async def stats(self) -> dict:
        async with self._backends_lock:
            backends_snapshot = list(self.backends)
        return {
            "strategy": self.strategy,
            "backends": [b.to_dict() for b in backends_snapshot],
            "circuit_breakers": {name: cb.to_dict() for name, cb in self._circuit_breakers.items()},
            "pool": self._pool.stats(),
            "total_forwarded": self._total_forwarded,
            "total_rejected": self._total_rejected,
        }
