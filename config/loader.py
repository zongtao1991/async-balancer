"""配置加载器 — 支持热重载"""
import asyncio
import logging
import os
import time

import yaml

logger = logging.getLogger(__name__)


class ConfigLoader:
    def __init__(self, config_path: str):
        self.config_path = config_path
        self._config: dict = {}
        self._last_modified = 0.0
        self._watch_interval = 5
        self._reload_lock = asyncio.Lock()

    def load(self) -> dict:
        with open(self.config_path, "r", encoding="utf-8") as f:
            self._config = yaml.safe_load(f)
        self._last_modified = os.path.getmtime(self.config_path)
        return self._config

    def get(self, key: str, default=None):
        return self._config.get(key, default)

    async def watch_changes(self, on_change):
        while True:
            await asyncio.sleep(self._watch_interval)
            try:
                current_mtime = os.path.getmtime(self.config_path)
                if current_mtime > self._last_modified:
                    logger.info("Config file changed, reloading...")
                    async with self._reload_lock:
                        new_config = self.load()
                        if on_change:
                            await on_change(new_config)
            except Exception as e:
                logger.error(f"Config watch error: {e}")


DEFAULT_CONFIG = {
    "server": {
        "host": "0.0.0.0",
        "port": 8080,
    },
    "strategy": "weighted_round_robin",
    "max_queue_size": 1000,
    "request_timeout": 30,
    "max_connections": 100,
    "max_connections_per_host": 30,
    "health_check": {
        "interval": 10,
        "timeout": 5,
        "healthy_threshold": 2,
        "unhealthy_threshold": 3,
    },
    "backends": [
        {"host": "127.0.0.1", "port": 9001, "weight": 5, "name": "backend-1"},
        {"host": "127.0.0.1", "port": 9002, "weight": 3, "name": "backend-2"},
        {"host": "127.0.0.1", "port": 9003, "weight": 2, "name": "backend-3"},
    ],
}


def create_default_config(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        yaml.dump(DEFAULT_CONFIG, f, default_flow_style=False, allow_unicode=True)
