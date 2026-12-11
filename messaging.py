import json
import os
from uuid import UUID

import pika
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from pika.adapters.utils.connection_workflow import AMQPConnectorStackTimeout
from pika.exceptions import UnroutableError

from tracing import TRACE_CONTEXT


REQUESTS_QUEUE = "requests.create"
EQUIPMENT_QUEUE = "equipment.search"
EQUIPMENT_RESULTS_QUEUE = "equipment.results"
MAX_SQLITE_INTEGER = 2**63 - 1
TRACER = trace.get_tracer(__name__)


def decode_json(body):
    try:
        payload = json.loads(body.decode("utf-8"))
    except ValueError as error:
        raise ValueError("Ожидается корректный JSON в UTF-8") from error
    if not isinstance(payload, dict):
        raise ValueError("Ожидается JSON-объект")
    return payload


def text_field(payload, field):
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} должно быть непустой строкой")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError(f"{field} содержит недопустимые символы") from error
    return value.strip()


def integer_field(payload, field, minimum=1, maximum=MAX_SQLITE_INTEGER):
    value = payload.get(field)
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{field} должно быть целым числом от {minimum} до {maximum}")
    return value


def list_page(payload):
    limit = integer_field(payload, "limit", maximum=100) if "limit" in payload else 20
    offset = integer_field(payload, "offset", minimum=0) if "offset" in payload else 0
    return limit, offset


def request_id_field(payload):
    value = payload.get("request_id")
    if not isinstance(value, str):
        raise ValueError("Отсутствует идентификатор заявки")
    try:
        return str(UUID(value))
    except ValueError as error:
        raise ValueError("request_id должен содержать UUID") from error


def equipment_fields(payload):
    return {
        "equipment_type": text_field(payload, "equipment_type"),
        "quantity": integer_field(payload, "quantity"),
    }


def connect():
    url = os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672/%2F")
    parameters = pika.URLParameters(url)
    parameters.socket_timeout = 3
    parameters.stack_timeout = 5
    parameters.blocked_connection_timeout = 5
    try:
        return pika.BlockingConnection(parameters)
    except AMQPConnectorStackTimeout as error:
        # Тайм-аут согласования AMQP не входит в иерархию AMQPError
        raise TimeoutError("Не удалось вовремя установить соединение с RabbitMQ") from error


def prepare_publisher(channel, queue):
    # Объявляем очередь до публикации, чтобы получатель мог подключиться позднее
    channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()


def publish(channel, queue, payload, *, correlation_id=None, reply_to=None, is_reply=False):
    attributes = {
        "messaging.system": "rabbitmq",
        "messaging.operation.name": "send",
        "messaging.operation.type": "send",
    }
    if not is_reply:
        attributes["messaging.destination.name"] = queue

    with TRACER.start_as_current_span(
        "send reply" if is_reply else f"send {queue}",
        kind=SpanKind.PRODUCER,
        attributes=attributes,
    ) as span:
        request_id = payload.get("request_id")
        if request_id is not None:
            span.set_attribute("app.request.id", request_id)
        headers = {}
        TRACE_CONTEXT.inject(headers)
        channel.basic_publish(
            exchange="",
            routing_key=queue,
            body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=request_id,
                correlation_id=correlation_id,
                reply_to=reply_to,
                headers=headers or None,
            ),
            mandatory=True,
        )


def register_request_consumer(channel, queue, process, *, respond=None):
    def on_delivery(channel, method, properties, body):
        span = trace.get_current_span()
        request_id = None
        try:
            payload = decode_json(body)
            request_id = request_id_field(payload)
            span.set_attribute("app.request.id", request_id)
            request = {"request_id": request_id, **equipment_fields(payload)}
        except ValueError as error:
            span.set_status(StatusCode.ERROR)
            span.set_attribute("app.result.status", "invalid_request")
            print(f"Отклонено некорректное сообщение из {queue}. {error}", flush=True)
            if respond is not None and properties.reply_to:
                respond({
                    "request_id": request_id,
                    "status": "invalid_request",
                    "error": str(error),
                }, properties)
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        result = process(request)
        if respond is not None:
            respond(result, properties)
        # Подтверждаем сообщение после обработки, чтобы RabbitMQ мог доставить его повторно при сбое
        channel.basic_ack(delivery_tag=method.delivery_tag)

    register_consumer(channel, queue, on_delivery)


def register_query(channel, queue, process):
    def on_delivery(channel, method, properties, body):
        span = trace.get_current_span()
        if not properties.reply_to or not properties.correlation_id:
            span.set_status(StatusCode.ERROR)
            span.set_attribute("app.result.status", "invalid_request")
            print(f"Отклонён запрос из {queue} без reply_to или correlation_id", flush=True)
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        invalid = False
        try:
            result = process(decode_json(body))
        except ValueError as error:
            invalid = True
            result = {"status": "invalid_request", "error": str(error)}

        span.set_attribute("app.result.status", result["status"])
        if invalid:
            span.set_status(StatusCode.ERROR)

        try:
            publish(channel, properties.reply_to, result, correlation_id=properties.correlation_id, is_reply=True)
        except UnroutableError:
            # Временная очередь клиента может исчезнуть до окончания обработки
            print(f"Очередь ответа {properties.reply_to!r} недоступна", flush=True)

        if invalid:
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        else:
            channel.basic_ack(delivery_tag=method.delivery_tag)

    register_consumer(channel, queue, on_delivery)


def register_consumer(channel, queue, on_delivery):
    def handle_delivery(channel, method, properties, body):
        # Заголовки AMQP могут содержать значения других типов
        headers = {
            key: value for key, value in (properties.headers or {}).items() if isinstance(value, str)
        }
        with TRACER.start_as_current_span(
            f"process {queue}",
            context=TRACE_CONTEXT.extract(headers),
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": "rabbitmq",
                "messaging.destination.name": queue,
                "messaging.operation.name": "process",
                "messaging.operation.type": "process",
            },
        ):
            on_delivery(channel, method, properties, body)

    channel.queue_declare(queue=queue, durable=True)
    channel.basic_consume(queue=queue, on_message_callback=handle_delivery)
    print(f"Ожидание сообщений из {queue}")
