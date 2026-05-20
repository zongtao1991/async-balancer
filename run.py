"""异步负载均衡器 — 入口"""
import asyncio
import signal
import sys

from config.loader import ConfigLoader
from core.balancer import LoadBalancer
from core.health_checker import HealthChecker
from core.proxy import ProxyServer


def main():
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config/balancer.yaml"
    loader = ConfigLoader(config_path)
    config = loader.load()

    balancer = LoadBalancer(config)
    health_checker = HealthChecker(balancer.backends, config.get("health_check", {}))
    proxy = ProxyServer(balancer, config.get("server", {}))

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    shutdown_event = asyncio.Event()

    def handle_signal():
        shutdown_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_signal)

    async def run():
        checker_task = loop.create_task(health_checker.start())
        server_task = loop.create_task(proxy.start())
        config_task = loop.create_task(loader.watch_changes(balancer.apply_config))

        await shutdown_event.wait()
        checker_task.cancel()
        server_task.cancel()
        config_task.cancel()

    loop.run_until_complete(run())
    loop.close()


if __name__ == "__main__":
    main()
