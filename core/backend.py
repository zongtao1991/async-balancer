"""后端服务器定义"""
import time


class Backend:
    def __init__(self, host: str, port: int, weight: int = 1, name: str = ""):
        self.host = host
        self.port = port
        self.weight = weight
        self.name = name or f"{host}:{port}"
        self.healthy = True
        self.active_connections = 0
        self.total_requests = 0
        self.total_failures = 0
        self._last_check_time = 0.0
        self._current_weight = 0

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def record_request(self):
        self.active_connections += 1
        self.total_requests += 1

    def record_response(self, success: bool):
        self.active_connections = max(0, self.active_connections - 1)
        if not success:
            self.total_failures += 1

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "url": self.url,
            "weight": self.weight,
            "healthy": self.healthy,
            "active_connections": self.active_connections,
            "total_requests": self.total_requests,
            "total_failures": self.total_failures,
        }
