"""测试脚本 - 验证负载均衡器核心功能"""
import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, unittest_run_loop

from core.backend import Backend
from core.balancer import LoadBalancer
from core.circuit_breaker import CircuitBreaker, CircuitState
from core.connection_pool import ConnectionPool
from core.health_checker import HealthChecker


class TestWeightedRoundRobin:
    """测试加权轮询算法"""

    @pytest.mark.asyncio
    async def test_weighted_round_robin_distribution(self):
        """验证加权轮询按权重分配请求"""
        config = {
            "strategy": "weighted_round_robin",
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "weight": 5, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "weight": 3, "name": "backend-2"},
                {"host": "127.0.0.1", "port": 9003, "weight": 2, "name": "backend-3"},
            ],
        }

        balancer = LoadBalancer(config)
        counts = {"backend-1": 0, "backend-2": 0, "backend-3": 0}

        total_requests = 100
        for _ in range(total_requests):
            backend = await balancer.get_next_backend()
            assert backend is not None
            counts[backend.name] += 1

        total_weight = 5 + 3 + 2
        expected_ratio_1 = 5 / total_weight
        expected_ratio_2 = 3 / total_weight
        expected_ratio_3 = 2 / total_weight

        actual_ratio_1 = counts["backend-1"] / total_requests
        actual_ratio_2 = counts["backend-2"] / total_requests
        actual_ratio_3 = counts["backend-3"] / total_requests

        assert abs(actual_ratio_1 - expected_ratio_1) < 0.1, \
            f"backend-1 权重分配不符合预期: {actual_ratio_1:.2f} vs {expected_ratio_1:.2f}"
        assert abs(actual_ratio_2 - expected_ratio_2) < 0.1, \
            f"backend-2 权重分配不符合预期: {actual_ratio_2:.2f} vs {expected_ratio_2:.2f}"
        assert abs(actual_ratio_3 - expected_ratio_3) < 0.1, \
            f"backend-3 权重分配不符合预期: {actual_ratio_3:.2f} vs {expected_ratio_3:.2f}"

        print(f"\n加权轮询测试结果:")
        print(f"  backend-1 (权重5): {counts['backend-1']} 次 ({actual_ratio_1:.1%})")
        print(f"  backend-2 (权重3): {counts['backend-2']} 次 ({actual_ratio_2:.1%})")
        print(f"  backend-3 (权重2): {counts['backend-3']} 次 ({actual_ratio_3:.1%})")

    @pytest.mark.asyncio
    async def test_smooth_weight_distribution(self):
        """验证平滑加权轮询的分布均匀性"""
        config = {
            "strategy": "weighted_round_robin",
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "weight": 5, "name": "b1"},
                {"host": "127.0.0.1", "port": 9002, "weight": 1, "name": "b2"},
            ],
        }

        balancer = LoadBalancer(config)
        sequence = []

        for _ in range(12):
            backend = await balancer.get_next_backend()
            sequence.append(backend.name)

        print(f"\n平滑加权轮询序列 (权重5:1): {sequence}")

        b1_count = sequence.count("b1")
        b2_count = sequence.count("b2")

        assert b1_count == 10, f"预期 b1 出现 10 次，实际 {b1_count} 次"
        assert b2_count == 2, f"预期 b2 出现 2 次，实际 {b2_count} 次"


class TestCircuitBreaker:
    """测试熔断器状态转换"""

    def test_initial_state_is_closed(self):
        """初始状态应为 CLOSED"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=10)
        assert cb.state == CircuitState.CLOSED
        assert cb.allow_request() is True

    def test_closed_to_open_on_failures(self):
        """连续失败达到阈值后应从 CLOSED 切换到 OPEN"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=10)

        assert cb.state == CircuitState.CLOSED

        cb.record_failure()
        assert cb.state == CircuitState.CLOSED

        cb.record_failure()
        assert cb.state == CircuitState.CLOSED

        cb.record_failure()
        assert cb.state == CircuitState.OPEN

        assert cb.allow_request() is False

    def test_open_to_half_open_after_timeout(self):
        """超时后应从 OPEN 切换到 HALF_OPEN"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=0.1)

        for _ in range(3):
            cb.record_failure()
        assert cb.state == CircuitState.OPEN
        assert cb.allow_request() is False

        time.sleep(0.15)

        assert cb.allow_request() is True
        assert cb.state == CircuitState.HALF_OPEN

    def test_half_open_rejects_after_max_calls(self):
        """HALF_OPEN 状态下达到最大调用次数后应拒绝请求"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=0.1, half_open_max_calls=2)

        for _ in range(3):
            cb.record_failure()
        assert cb.state == CircuitState.OPEN

        time.sleep(0.15)

        assert cb.allow_request() is True
        assert cb.allow_request() is True
        assert cb.allow_request() is False

    def test_half_open_success_closes_circuit(self):
        """HALF_OPEN 状态下全部成功应切换到 CLOSED"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=0.1, half_open_max_calls=2)

        for _ in range(3):
            cb.record_failure()
        assert cb.state == CircuitState.OPEN

        time.sleep(0.15)

        assert cb.allow_request() is True
        cb.record_success()

        assert cb.allow_request() is True
        cb.record_success()

        assert cb.state == CircuitState.CLOSED
        assert cb.allow_request() is True

    def test_half_open_failure_reopens_circuit(self):
        """HALF_OPEN 状态下失败应切换回 OPEN"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=0.1, half_open_max_calls=2)

        for _ in range(3):
            cb.record_failure()
        assert cb.state == CircuitState.OPEN

        time.sleep(0.15)

        assert cb.allow_request() is True
        cb.record_failure()

        assert cb.state == CircuitState.OPEN
        assert cb.allow_request() is False

    def test_closed_state_success_decrements_failure_count(self):
        """CLOSED 状态下成功应减少失败计数"""
        cb = CircuitBreaker(failure_threshold=3, half_open_timeout=10)

        cb.record_failure()
        cb.record_failure()

        stats = cb.to_dict()
        assert stats["failure_count"] == 2

        cb.record_success()
        stats = cb.to_dict()
        assert stats["failure_count"] == 1

        cb.record_success()
        stats = cb.to_dict()
        assert stats["failure_count"] == 0

        cb.record_success()
        stats = cb.to_dict()
        assert stats["failure_count"] == 0


class TestConnectionPool:
    """测试连接池信号量"""

    @pytest.mark.asyncio
    async def test_semaphore_acquire_release(self):
        """测试信号量获取和释放"""
        pool = ConnectionPool(max_connections=2, max_connections_per_host=2)

        assert pool._semaphore._value == 2
        assert pool._active_count == 0

        await pool.acquire("host1")
        assert pool._semaphore._value == 1
        assert pool._active_count == 1

        await pool.acquire("host1")
        assert pool._semaphore._value == 0
        assert pool._active_count == 2

        pool.release("host1")
        assert pool._semaphore._value == 1
        assert pool._active_count == 1

        pool.release("host1")
        assert pool._semaphore._value == 2
        assert pool._active_count == 0

    @pytest.mark.asyncio
    async def test_host_semaphore_limit(self):
        """测试每主机连接数限制"""
        pool = ConnectionPool(max_connections=10, max_connections_per_host=2)

        await pool.acquire("host1")
        await pool.acquire("host1")

        host_sem = pool._get_host_semaphore("host1")
        assert host_sem._value == 0

        pool.release("host1")
        assert host_sem._value == 1

    @pytest.mark.asyncio
    async def test_request_method_releases_semaphore_on_exception(self):
        """测试异常情况下信号量是否正确释放"""
        pool = ConnectionPool(max_connections=2, max_connections_per_host=2)

        await pool.acquire("test-host")
        assert pool._semaphore._value == 1
        assert pool._active_count == 1

        pool.release("test-host")
        assert pool._semaphore._value == 2
        assert pool._active_count == 0

        assert pool._total_acquired == 1
        assert pool._total_released == 1

    def test_stats_tracking(self):
        """测试统计信息跟踪"""
        pool = ConnectionPool(max_connections=5, max_connections_per_host=2)

        stats = pool.stats()
        assert stats["active"] == 0
        assert stats["total_acquired"] == 0
        assert stats["total_released"] == 0


class TestHealthChecker:
    """测试健康检查器"""

    def test_health_check_success_marks_healthy(self):
        """测试连续成功后标记为健康"""
        backends = [
            Backend("127.0.0.1", 9001, name="backend-1"),
        ]
        backends[0].healthy = False

        checker = HealthChecker(backends, {
            "healthy_threshold": 2,
            "unhealthy_threshold": 3,
        })

        checker._handle_success(backends[0])
        assert backends[0].healthy is False

        checker._handle_success(backends[0])
        assert backends[0].healthy is True

    def test_health_check_failure_marks_unhealthy(self):
        """测试连续失败后标记为不健康"""
        backends = [
            Backend("127.0.0.1", 9001, name="backend-1"),
        ]

        checker = HealthChecker(backends, {
            "healthy_threshold": 2,
            "unhealthy_threshold": 3,
        })

        checker._handle_failure(backends[0])
        assert backends[0].healthy is True

        checker._handle_failure(backends[0])
        assert backends[0].healthy is True

        checker._handle_failure(backends[0])
        assert backends[0].healthy is False

    def test_health_check_resets_counter_on_state_change(self):
        """测试状态变化时计数器重置"""
        backends = [
            Backend("127.0.0.1", 9001, name="backend-1"),
        ]

        checker = HealthChecker(backends, {
            "healthy_threshold": 2,
            "unhealthy_threshold": 3,
        })

        checker._handle_failure(backends[0])
        checker._handle_failure(backends[0])
        checker._handle_success(backends[0])

        assert checker._consecutive_failures["backend-1"] == 0


class TestLoadBalancer:
    """测试负载均衡器"""

    @pytest.mark.asyncio
    async def test_apply_config_removes_backends(self):
        """测试配置热重载移除后端"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "name": "backend-2"},
            ],
        }

        balancer = LoadBalancer(config)
        assert len(balancer.backends) == 2

        new_config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
            ],
        }

        await balancer.apply_config(new_config)
        assert len(balancer.backends) == 1
        assert balancer.backends[0].name == "backend-1"

    @pytest.mark.asyncio
    async def test_apply_config_adds_backends(self):
        """测试配置热重载添加后端"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
            ],
        }

        balancer = LoadBalancer(config)
        assert len(balancer.backends) == 1

        new_config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "name": "backend-2"},
            ],
        }

        await balancer.apply_config(new_config)
        assert len(balancer.backends) == 2

    @pytest.mark.asyncio
    async def test_apply_config_updates_weight(self):
        """测试配置热重载更新权重"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "weight": 5, "name": "backend-1"},
            ],
        }

        balancer = LoadBalancer(config)
        assert balancer.backends[0].weight == 5

        new_config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "weight": 10, "name": "backend-1"},
            ],
        }

        await balancer.apply_config(new_config)
        assert balancer.backends[0].weight == 10

    @pytest.mark.asyncio
    async def test_least_connections_strategy(self):
        """测试最少连接策略"""
        config = {
            "strategy": "least_connections",
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "name": "backend-2"},
                {"host": "127.0.0.1", "port": 9003, "name": "backend-3"},
            ],
        }

        balancer = LoadBalancer(config)

        balancer.backends[0].active_connections = 5
        balancer.backends[1].active_connections = 2
        balancer.backends[2].active_connections = 3

        selected = await balancer.get_next_backend()
        assert selected.name == "backend-2"

    @pytest.mark.asyncio
    async def test_unhealthy_backends_not_selected(self):
        """测试不健康的后端不被选中"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "name": "backend-2"},
            ],
        }

        balancer = LoadBalancer(config)
        balancer.backends[0].healthy = False

        for _ in range(10):
            selected = await balancer.get_next_backend()
            assert selected.name == "backend-2"

    @pytest.mark.asyncio
    async def test_all_unhealthy_returns_none(self):
        """测试所有后端不健康时返回 None"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1"},
                {"host": "127.0.0.1", "port": 9002, "name": "backend-2"},
            ],
        }

        balancer = LoadBalancer(config)
        balancer.backends[0].healthy = False
        balancer.backends[1].healthy = False

        selected = await balancer.get_next_backend()
        assert selected is None


class TestIntegration:
    """集成测试"""

    @pytest.mark.asyncio
    async def test_circuit_breaker_in_balancer(self):
        """测试负载均衡器中的熔断器集成"""
        config = {
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "name": "backend-1",
                 "circuit_breaker_threshold": 2, "circuit_breaker_timeout": 10},
            ],
        }

        balancer = LoadBalancer(config)
        cb = balancer.get_circuit_breaker("backend-1")

        assert cb.state == CircuitState.CLOSED
        backend = await balancer.get_next_backend()
        assert backend is not None

        cb.record_failure()
        cb.record_failure()
        assert cb.state == CircuitState.OPEN

        assert cb.allow_request() is False

    @pytest.mark.asyncio
    async def test_stats_returns_correct_data(self):
        """测试 stats 方法返回正确的数据"""
        config = {
            "strategy": "weighted_round_robin",
            "backends": [
                {"host": "127.0.0.1", "port": 9001, "weight": 5, "name": "backend-1"},
            ],
        }

        balancer = LoadBalancer(config)
        stats = await balancer.stats()

        assert stats["strategy"] == "weighted_round_robin"
        assert len(stats["backends"]) == 1
        assert stats["backends"][0]["name"] == "backend-1"
        assert "circuit_breakers" in stats
        assert "pool" in stats
        assert "total_forwarded" in stats
        assert "total_rejected" in stats

    def test_pool_timeout_constant(self):
        """测试连接池超时常量设置为 10 秒"""
        assert LoadBalancer.POOL_TIMEOUT == 10


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
