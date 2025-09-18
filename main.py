"""
RabbitMQ Consumer для обработки COA (Change of Authorization) сообщений.
"""

import asyncio
import json
import logging
import sys
import time
from typing import Dict, Any

import aio_pika
from aiohttp import web
from dotenv import load_dotenv
from pyrad.client import Client
from pyrad import dictionary
from pyrad import packet

from config import config
from metrics import metrics, MetricsTimer, RadiusMetricsTimer

# Настройка логирования
logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S,%f"[:-3],
)
logger = logging.getLogger(__name__)


class RADIUSClient:
    """Клиент для работы с RADIUS CoA пакетами"""

    def __init__(self, server: str, secret: str, timeout: int = 30):
        self.server = server
        self.secret = secret
        self.timeout = timeout
        self.client = None
        self._init_client()

    def _init_client(self):
        """Инициализация RADIUS клиента"""
        try:
            self.client = Client(
                server=self.server,
                secret=self.secret,
                dict=dictionary.Dictionary("dictionary.pyrad"),
            )
            self.client.timeout = self.timeout
            logger.info("RADIUS клиент инициализирован для сервера %s", self.server)
        except Exception as e:
            logger.error("Ошибка инициализации RADIUS клиента: %s", e)
            raise

    def send_coa_request(self, attributes: Dict[str, str]) -> tuple[bool, str]:
        """Отправка CoA-Request пакета

        Returns:
            tuple[bool, str]: (success, reason) - успех операции и причина (при неуспехе)
        """
        with RadiusMetricsTimer(metrics, "coa_request", self.server):
            try:
                # Преобразуем атрибуты в формат pyrad (заменяем дефисы на подчеркивания)
                pyrad_attributes = {
                    k.replace("-", "_"): v for k, v in attributes.items()
                }

                logger.info("Отправка CoA-Request с атрибутами: %s", pyrad_attributes)

                # Создаем CoA пакет
                request = self.client.CreateCoAPacket(**pyrad_attributes)

                # Отправляем пакет
                result = self.client.SendPacket(request)

                logger.info("CoA-Request отправлен, результат: %s", result.code)

                # Проверяем код ответа (44 = успех)
                if result.code == 44 or result.code == 41:
                    return True, "CoA-Request успешно выполнен"
                else:
                    return False, f"CoA-Request неуспешен, код ответа: {result.code}"

            except Exception as e:
                logger.error("Ошибка отправки CoA-Request: %s", e)
                return False, f"Исключение при отправке CoA-Request: {str(e)}"

    def send_disconnect_request(self, attributes: Dict[str, str]) -> tuple[bool, str]:
        """Отправка Disconnect-Request пакета

        Returns:
            tuple[bool, str]: (success, reason) - успех операции и причина (при неуспехе)
        """
        with RadiusMetricsTimer(metrics, "disconnect_request", self.server):
            try:
                # Преобразуем атрибуты в формат pyrad
                pyrad_attributes = {
                    k.replace("-", "_"): v for k, v in attributes.items()
                }

                logger.info(
                    "Отправка Disconnect-Request с атрибутами: %s", pyrad_attributes
                )

                # Создаем Disconnect пакет
                request = self.client.CreateCoAPacket(
                    code=packet.DisconnectRequest, **pyrad_attributes
                )

                # Отправляем пакет
                result = self.client.SendPacket(request)

                logger.info("Disconnect-Request отправлен, результат: %s", result.code)

                if result.code == 44 or result.code == 41:
                    return True, "Disconnect-Request успешно выполнен"
                else:
                    return (
                        False,
                        f"Disconnect-Request неуспешен, код ответа: {result.code}",
                    )

            except Exception as e:
                logger.error("Ошибка отправки Disconnect-Request: %s", e)
                return False, f"Исключение при отправке Disconnect-Request: {str(e)}"


class COAConsumer:
    """Консьюмер для обработки COA сообщений из RabbitMQ"""

    def __init__(
        self,
        amqp_url: str,
        exchange_name: str = "coa_exchange",
        dlq_exchange_name: str = "coa_dlq_exchange",
        queue_name: str = "coa_requests",
        dlq_name: str = "dlq_coa_requests",
    ):
        self.amqp_url = amqp_url
        self.exchange_name = exchange_name
        self.dlq_exchange_name = dlq_exchange_name
        self.queue_name = queue_name
        self.dlq_name = dlq_name
        self.connection = None
        self.channel = None
        self.exchange = None
        self.dlq_exchange = None
        self.queue = None
        self.dlq_queue = None
        # Разрешенные NAS IP адреса для обработки
        self.allowed_nas_ips = {"10.10.1.12", "10.10.15.212"}
        # Счетчики для расчета скорости обработки
        self._message_counts = {"kill": 0, "update": 0}
        self._last_reset_time = time.time()

    def is_nas_allowed(self, session_data: Dict[str, Any]) -> bool:
        """Проверяет, разрешен ли NAS IP для обработки"""
        nas_ip = session_data.get("NAS-IP-Address", "")
        return nas_ip in self.allowed_nas_ips

    def _update_processing_rate(self, message_type: str):
        """Обновляет скорость обработки сообщений"""
        self._message_counts[message_type] += 1

        current_time = time.time()
        time_diff = current_time - self._last_reset_time

        # Обновляем скорость каждые 10 секунд
        if time_diff >= 10:
            for msg_type, count in self._message_counts.items():
                rate = count / time_diff if time_diff > 0 else 0
                metrics.set_messages_per_second(msg_type, rate)

            # Сбрасываем счетчики
            self._message_counts = {"kill": 0, "update": 0}
            self._last_reset_time = current_time

    async def send_to_dlq(self, original_message: Dict[str, Any], error_reason: str):
        """Отправляет сообщение в мертвую очередь с описанием ошибки"""
        try:
            # Добавляем информацию об ошибке к оригинальному сообщению
            dlq_message = original_message.copy()
            dlq_message["dlq_info"] = {
                "error_reason": error_reason,
                "timestamp": asyncio.get_event_loop().time(),
                "original_queue": self.queue_name,
            }

            # Отправляем в мертвую очередь через DLQ exchange
            await self.dlq_exchange.publish(
                aio_pika.Message(
                    json.dumps(dlq_message, ensure_ascii=False).encode("utf-8"),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="dlq.coa",
            )

            logger.info("Сообщение отправлено в мертвую очередь: %s", error_reason)

        except Exception as e:
            logger.error("Ошибка отправки в мертвую очередь: %s", e)

    async def connect(self):
        """Подключение к RabbitMQ"""
        try:
            self.connection = await aio_pika.connect_robust(self.amqp_url)
            self.channel = await self.connection.channel()
            await self.channel.set_qos(prefetch_count=1)

            # Создаем COA exchange (topic для гибкой маршрутизации)
            self.exchange = await self.channel.declare_exchange(
                self.exchange_name, aio_pika.ExchangeType.TOPIC, durable=True
            )

            # Создаем DLQ exchange (direct для простой маршрутизации)
            self.dlq_exchange = await self.channel.declare_exchange(
                self.dlq_exchange_name, aio_pika.ExchangeType.DIRECT, durable=True
            )

            # Создаем мертвую очередь и привязываем к DLQ exchange
            self.dlq_queue = await self.channel.declare_queue(
                self.dlq_name, durable=True
            )
            await self.dlq_queue.bind(
                self.dlq_exchange,
                routing_key="dlq.coa",  # Простой routing key для DLQ
            )

            # Создаем основную очередь с настройками для мертвой очереди
            self.queue = await self.channel.declare_queue(
                self.queue_name,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": self.dlq_exchange_name,  # Используем DLQ exchange
                    "x-dead-letter-routing-key": "dlq.coa",  # Маршрутизируем в DLQ
                },
            )

            # Привязываем основную очередь к exchange с routing key
            await self.queue.bind(
                self.exchange,
                routing_key="coa.request.*",  # Принимаем все COA запросы
            )

            logger.info(
                "Подключен к RabbitMQ, exchange: %s, DLQ exchange: %s, очередь: %s, DLQ: %s",
                self.exchange_name,
                self.dlq_exchange_name,
                self.queue_name,
                self.dlq_name,
            )

            # Обновляем метрики соединений
            metrics.set_active_connections(1)

        except Exception as e:
            logger.error("Ошибка подключения к RabbitMQ: %s", e)
            raise

    def get_radius_client(self, nas_ip: str) -> RADIUSClient:
        """Получение RADIUS клиента для конкретного NAS"""
        try:
            radius_secret = config.RADIUS_SECRET
            return RADIUSClient(nas_ip, radius_secret)
        except Exception as e:
            logger.error("Ошибка создания RADIUS клиента для %s: %s", nas_ip, e)
            raise

    async def disconnect(self):
        """Отключение от RabbitMQ"""
        if self.connection:
            await self.connection.close()
            # Обновляем метрики соединений
            metrics.set_active_connections(0)
            logger.info("Отключен от RabbitMQ")

    async def process_message(self, message: aio_pika.IncomingMessage):
        """Обработка входящего сообщения"""
        async with message.process():
            request_type = "unknown"
            nas_ip = "unknown"

            try:
                # Декодируем сообщение
                body = message.body.decode("utf-8")
                data = json.loads(body)

                logger.info(
                    "Получено COA сообщение: %s",
                    json.dumps(data, indent=4, ensure_ascii=False),
                )

                # Обрабатываем сообщение в зависимости от типа
                request_type = data.get("type", "unknown")
                session_data = data.get("session_data", {})
                attributes = data.get("attributes", {})
                nas_ip = session_data.get("NAS-IP-Address", "unknown")

                # Записываем получение сообщения
                metrics.record_message_received(request_type, nas_ip)

                # Проверяем, разрешен ли NAS IP для обработки
                if not self.is_nas_allowed(session_data):
                    error_reason = f"NAS IP '{nas_ip}' не разрешен для обработки"
                    logger.info(
                        "Сообщение для NAS %s отправлено в мертвую очередь", nas_ip
                    )
                    metrics.record_message_dlq("nas_not_allowed", nas_ip)
                    await self.send_to_dlq(data, error_reason)
                    return

                # Обрабатываем с измерением времени
                with MetricsTimer(metrics, request_type, nas_ip):
                    if request_type == "kill":
                        await self.handle_kill_request(session_data, data)
                    elif request_type == "update":
                        await self.handle_update_request(session_data, attributes, data)
                    else:
                        error_reason = f"Неизвестный тип COA запроса: {request_type}"
                        logger.warning(error_reason)
                        metrics.record_message_dlq("unknown_request_type", nas_ip)
                        await self.send_to_dlq(data, error_reason)
                        return

                # Обновляем скорость обработки
                self._update_processing_rate(request_type)

                # Записываем успешную обработку
                metrics.record_message_processed(request_type, nas_ip, "success")

                logger.info(
                    "COA сообщение %s обработано успешно", data.get("request_id")
                )

            except json.JSONDecodeError as e:
                error_reason = f"Ошибка декодирования JSON: {str(e)}"
                logger.error(error_reason)
                metrics.record_error("json_decode_error", nas_ip)
                metrics.record_message_dlq("json_decode_error", nas_ip)
                # Для JSON ошибок пытаемся отправить в DLQ оригинальное сообщение
                try:
                    raw_body = message.body.decode("utf-8")
                    dlq_data = {"raw_message": raw_body, "error": "json_decode_error"}
                    await self.send_to_dlq(dlq_data, error_reason)
                except Exception as dlq_error:
                    logger.error(
                        "Не удалось отправить в DLQ после JSON ошибки: %s", dlq_error
                    )
            except Exception as e:
                error_reason = f"Ошибка обработки сообщения: {str(e)}"
                logger.error(error_reason, exc_info=True)
                metrics.record_error("processing_error", nas_ip)
                metrics.record_message_dlq("processing_error", nas_ip)
                # Для других ошибок пытаемся отправить в DLQ
                try:
                    raw_body = message.body.decode("utf-8")
                    dlq_data = {"raw_message": raw_body, "error": "processing_error"}
                    await self.send_to_dlq(dlq_data, error_reason)
                except Exception as dlq_error:
                    logger.error(
                        "Не удалось отправить в DLQ после ошибки обработки: %s",
                        dlq_error,
                    )

    async def handle_kill_request(
        self, session_data: Dict[str, Any], original_message: Dict[str, Any]
    ):
        """Обработка запроса на завершение сессии"""
        session_id = session_data.get("Acct-Session-Id", "unknown")
        nas_ip = session_data.get("NAS-IP-Address")

        if not nas_ip:
            error_reason = f"NAS-IP-Address не найден в данных сессии {session_id}"
            logger.error(error_reason)
            await self.send_to_dlq(original_message, error_reason)
            return

        logger.info(
            "Отправка CoA Disconnect-Request для сессии %s на NAS %s",
            session_id,
            nas_ip,
        )

        # Формируем атрибуты для завершения сессии
        attributes = self._build_kill_attributes(session_data)

        try:
            # Создаем RADIUS клиент для конкретного NAS
            radius_client = self.get_radius_client(nas_ip)
            success, reason = radius_client.send_disconnect_request(attributes)
            if success:
                logger.info(
                    "Disconnect-Request успешно отправлен для сессии %s", session_id
                )
            else:
                # Неуспешный kill - отправляем в мертвую очередь
                error_reason = (
                    f"Disconnect-Request неуспешен для сессии {session_id}: {reason}"
                )
                logger.error(error_reason)
                metrics.record_error("radius_disconnect_failed", nas_ip)
                metrics.record_message_dlq("radius_disconnect_failed", nas_ip)
                await self.send_to_dlq(original_message, error_reason)
        except Exception as e:
            error_reason = f"Ошибка при отправке Disconnect-Request для сессии {session_id}: {str(e)}"
            logger.error(error_reason)
            metrics.record_error("radius_disconnect_exception", nas_ip)
            metrics.record_message_dlq("radius_disconnect_exception", nas_ip)
            await self.send_to_dlq(original_message, error_reason)

    def _build_kill_attributes(self, session_data: Dict[str, Any]) -> Dict[str, str]:
        """Формирование атрибутов для завершения сессии"""
        session_id = session_data.get("Acct-Session-Id", "")

        # Минимальные атрибуты для Disconnect-Request
        attributes = {
            "Acct-Session-Id": session_id,
        }

        return attributes

    async def handle_update_request(
        self,
        session_data: Dict[str, Any],
        attributes: Dict[str, Any],
        original_message: Dict[str, Any],
    ):
        """Обработка запроса на обновление атрибутов сессии"""
        session_id = session_data.get("Acct-Session-Id", "unknown")
        nas_ip = session_data.get("NAS-IP-Address")

        if not nas_ip:
            error_reason = f"NAS-IP-Address не найден в данных сессии {session_id}"
            logger.error(error_reason)
            await self.send_to_dlq(original_message, error_reason)
            return

        logger.info("Отправка CoA-Request для сессии %s на NAS %s", session_id, nas_ip)
        logger.info("Атрибуты для обновления: %s", attributes)

        # Формируем атрибуты для CoA-Request
        coa_attributes = {
            "Acct-Session-Id": session_id,
        }

        # Добавляем пользовательские атрибуты
        coa_attributes.update(attributes)

        try:
            # Создаем RADIUS клиент для конкретного NAS
            radius_client = self.get_radius_client(nas_ip)
            success, reason = radius_client.send_coa_request(coa_attributes)
            if success:
                logger.info("CoA-Request успешно отправлен для сессии %s", session_id)
            else:
                # Неуспешный update - отправляем в мертвую очередь
                error_reason = (
                    f"CoA-Request неуспешен для сессии {session_id}: {reason}"
                )
                logger.error(error_reason)
                metrics.record_error("radius_coa_failed", nas_ip)
                metrics.record_message_dlq("radius_coa_failed", nas_ip)
                await self.send_to_dlq(original_message, error_reason)
        except Exception as e:
            error_reason = (
                f"Ошибка при отправке CoA-Request для сессии {session_id}: {str(e)}"
            )
            logger.error(error_reason)
            metrics.record_error("radius_coa_exception", nas_ip)
            metrics.record_message_dlq("radius_coa_exception", nas_ip)
            await self.send_to_dlq(original_message, error_reason)

    async def start_consuming(self):
        """Начало потребления сообщений"""
        try:
            # Начинаем потребление
            await self.queue.consume(self.process_message)
            logger.info("Начато потребление COA сообщений")

            # Держим соединение активным
            await asyncio.Future()  # Бесконечное ожидание

        except Exception as e:
            logger.error("Ошибка при потреблении сообщений: %s", e)
            raise


async def create_metrics_app():
    """Создает HTTP приложение для Prometheus метрик"""
    app = web.Application()

    async def metrics_handler(_request):
        """Обработчик для /metrics endpoint"""
        return web.Response(
            text=metrics.get_metrics(),
            content_type="text/plain; version=0.0.4",
            charset="utf-8",
        )

    async def health_handler(_request):
        """Обработчик для health check"""
        return web.json_response(
            {"status": "healthy", "service": "coa-consumer", "version": "0.1.0"}
        )

    # Добавляем маршруты
    app.router.add_get("/metrics", metrics_handler)
    app.router.add_get("/health", health_handler)
    app.router.add_get("/", health_handler)  # Корневой путь тоже health check

    return app


async def start_metrics_server():
    """Запускает HTTP сервер для метрик"""
    if not config.PROMETHEUS_ENABLED:
        logger.info("Prometheus метрики отключены")
        return None

    app = await create_metrics_app()

    # Запускаем сервер
    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, host=config.PROMETHEUS_HOST, port=config.PROMETHEUS_PORT)

    await site.start()
    logger.info(
        "HTTP сервер для метрик запущен на %s:%s%s",
        config.PROMETHEUS_HOST,
        config.PROMETHEUS_PORT,
        config.PROMETHEUS_PATH,
    )

    return runner


async def main():
    """Главная функция"""
    # Загружаем переменные окружения
    load_dotenv()

    # Проверяем корректность конфигурации
    if not config.validate():
        logger.error("Некорректная конфигурация приложения")
        sys.exit(1)

    # Получаем настройки
    amqp_url = config.AMQP_URL
    exchange_name = config.AMQP_COA_EXCHANGE
    dlq_exchange_name = config.AMQP_DLQ_EXCHANGE
    queue_name = config.AMQP_COA_QUEUE
    dlq_name = config.AMQP_DLQ_QUEUE

    if not amqp_url:
        logger.error("AMQP_URL не задан в переменных окружения")
        sys.exit(1)

    consumer = COAConsumer(
        amqp_url, exchange_name, dlq_exchange_name, queue_name, dlq_name
    )

    # Запускаем HTTP сервер для метрик
    metrics_runner = await start_metrics_server()

    try:
        # Подключаемся к RabbitMQ
        await consumer.connect()

        # Начинаем потребление
        await consumer.start_consuming()

    except KeyboardInterrupt:
        logger.info("Получен сигнал завершения")
    except Exception as e:
        logger.error("Критическая ошибка: %s", e, exc_info=True)
    finally:
        # Отключаемся от RabbitMQ
        await consumer.disconnect()

        # Останавливаем HTTP сервер
        if metrics_runner:
            await metrics_runner.cleanup()
            logger.info("HTTP сервер для метрик остановлен")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Программа завершена пользователем")
    except Exception as e:
        logger.error("Неожиданная ошибка: %s", e, exc_info=True)
        sys.exit(1)
