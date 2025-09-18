"""
Prometheus метрики для COA Consumer
"""

import time
from prometheus_client import (
    Counter,
    Histogram,
    Gauge,
    Info,
    CollectorRegistry,
    generate_latest,
)
import logging

logger = logging.getLogger(__name__)


class COAMetrics:
    """Класс для управления Prometheus метриками COA Consumer"""

    def __init__(self, registry: CollectorRegistry = None):
        self.registry = registry or CollectorRegistry()

        # Счетчики сообщений
        self.messages_received_total = Counter(
            "coa_messages_received_total",
            "Общее количество полученных COA сообщений",
            ["message_type", "nas_ip"],
            registry=self.registry,
        )

        self.messages_processed_total = Counter(
            "coa_messages_processed_total",
            "Общее количество обработанных COA сообщений",
            ["message_type", "nas_ip", "status"],
            registry=self.registry,
        )

        self.messages_dlq_total = Counter(
            "coa_messages_dlq_total",
            "Общее количество сообщений отправленных в DLQ",
            ["reason", "nas_ip"],
            registry=self.registry,
        )

        # Время выполнения операций
        self.message_processing_duration = Histogram(
            "coa_message_processing_duration_seconds",
            "Время обработки COA сообщений в секундах",
            ["message_type", "nas_ip", "status"],
            buckets=[0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, float("inf")],
            registry=self.registry,
        )

        self.radius_request_duration = Histogram(
            "coa_radius_request_duration_seconds",
            "Время выполнения RADIUS запросов в секундах",
            ["request_type", "nas_ip", "status"],
            buckets=[0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, float("inf")],
            registry=self.registry,
        )

        # Активные соединения и очереди
        self.active_connections = Gauge(
            "coa_active_connections",
            "Количество активных соединений с RabbitMQ",
            registry=self.registry,
        )

        self.queue_size = Gauge(
            "coa_queue_size",
            "Размер очереди COA сообщений",
            ["queue_name"],
            registry=self.registry,
        )

        # Информация о приложении
        self.app_info = Info(
            "coa_application_info",
            "Информация о приложении COA Consumer",
            registry=self.registry,
        )

        # Ошибки
        self.errors_total = Counter(
            "coa_errors_total",
            "Общее количество ошибок",
            ["error_type", "nas_ip"],
            registry=self.registry,
        )

        # Скорость обработки (сообщений в секунду)
        self.messages_per_second = Gauge(
            "coa_messages_per_second",
            "Скорость обработки сообщений (сообщений в секунду)",
            ["message_type"],
            registry=self.registry,
        )

        # Инициализируем информацию о приложении
        self.app_info.info(
            {
                "version": "0.1.0",
                "service": "coa-consumer",
                "description": "RabbitMQ Consumer для обработки COA сообщений",
            }
        )

    def record_message_received(self, message_type: str, nas_ip: str = "unknown"):
        """Записывает получение сообщения"""
        self.messages_received_total.labels(
            message_type=message_type, nas_ip=nas_ip
        ).inc()

    def record_message_processed(self, message_type: str, nas_ip: str, status: str):
        """Записывает обработку сообщения"""
        self.messages_processed_total.labels(
            message_type=message_type, nas_ip=nas_ip, status=status
        ).inc()

    def record_message_dlq(self, reason: str, nas_ip: str = "unknown"):
        """Записывает отправку сообщения в DLQ"""
        self.messages_dlq_total.labels(reason=reason, nas_ip=nas_ip).inc()

    def record_processing_duration(
        self, message_type: str, nas_ip: str, status: str, duration: float
    ):
        """Записывает время обработки сообщения"""
        self.message_processing_duration.labels(
            message_type=message_type, nas_ip=nas_ip, status=status
        ).observe(duration)

    def record_radius_request_duration(
        self, request_type: str, nas_ip: str, status: str, duration: float
    ):
        """Записывает время выполнения RADIUS запроса"""
        self.radius_request_duration.labels(
            request_type=request_type, nas_ip=nas_ip, status=status
        ).observe(duration)

    def set_active_connections(self, count: int):
        """Устанавливает количество активных соединений"""
        self.active_connections.set(count)

    def set_queue_size(self, queue_name: str, size: int):
        """Устанавливает размер очереди"""
        self.queue_size.labels(queue_name=queue_name).set(size)

    def record_error(self, error_type: str, nas_ip: str = "unknown"):
        """Записывает ошибку"""
        self.errors_total.labels(error_type=error_type, nas_ip=nas_ip).inc()

    def set_messages_per_second(self, message_type: str, rate: float):
        """Устанавливает скорость обработки сообщений"""
        self.messages_per_second.labels(message_type=message_type).set(rate)

    def get_metrics(self) -> str:
        """Возвращает метрики в формате Prometheus"""
        return generate_latest(self.registry).decode("utf-8")

    def get_registry(self) -> CollectorRegistry:
        """Возвращает реестр метрик"""
        return self.registry


# Глобальный экземпляр метрик
metrics = COAMetrics()


class MetricsTimer:
    """Контекстный менеджер для измерения времени выполнения операций"""

    def __init__(
        self, metrics: COAMetrics, operation_type: str, nas_ip: str = "unknown"
    ):
        self.metrics = metrics
        self.operation_type = operation_type
        self.nas_ip = nas_ip
        self.start_time = None
        self.status = "success"

    def __enter__(self):
        self.start_time = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.start_time is not None:
            duration = time.time() - self.start_time

            if exc_type is not None:
                self.status = "error"
                self.metrics.record_error("processing_error", self.nas_ip)

            self.metrics.record_processing_duration(
                self.operation_type, self.nas_ip, self.status, duration
            )


class RadiusMetricsTimer:
    """Контекстный менеджер для измерения времени выполнения RADIUS запросов"""

    def __init__(self, metrics: COAMetrics, request_type: str, nas_ip: str):
        self.metrics = metrics
        self.request_type = request_type
        self.nas_ip = nas_ip
        self.start_time = None
        self.status = "success"

    def __enter__(self):
        self.start_time = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.start_time is not None:
            duration = time.time() - self.start_time

            if exc_type is not None:
                self.status = "error"
                self.metrics.record_error("radius_error", self.nas_ip)

            self.metrics.record_radius_request_duration(
                self.request_type, self.nas_ip, self.status, duration
            )
