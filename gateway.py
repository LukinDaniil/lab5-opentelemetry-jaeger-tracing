import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from pika.exceptions import AMQPError

from messaging import (
    REQUESTS_QUEUE,
    connect,
    decode_json,
    equipment_fields,
    prepare_publisher,
    publish,
)
from tracing import TRACE_CONTEXT, run_service


MAX_BODY_SIZE = 64 * 1024
TRACER = trace.get_tracer(__name__)


class RequestHandler(BaseHTTPRequestHandler):
    timeout = 10

    def send_json(self, status, payload):
        span = trace.get_current_span()
        span.set_attribute("http.response.status_code", int(status))
        if status >= 500:
            span.set_status(StatusCode.ERROR)
            span.set_attribute("error.type", str(int(status)))

        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        is_request_route = self.path.partition("?")[0] == "/requests"
        attributes = {"http.request.method": "POST"}
        if is_request_route:
            attributes["http.route"] = "/requests"

        with TRACER.start_as_current_span(
            "POST /requests" if is_request_route else "POST",
            context=TRACE_CONTEXT.extract(self.headers),
            kind=SpanKind.SERVER,
            attributes=attributes,
        ):
            self.handle_post(is_request_route)

    def handle_post(self, is_request_route):
        if not is_request_route:
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "Маршрут не найден"})
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY_SIZE:
                raise ValueError("Размер тела запроса должен быть от 1 до 65536 байт")
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("Тело запроса получено не полностью")
            fields = equipment_fields(decode_json(body))
        except ValueError as error:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": str(error)})
            return

        request = {"request_id": str(uuid4()), **fields}
        trace.get_current_span().set_attribute("app.request.id", request["request_id"])
        try:
            # У каждого обработчика своё соединение, поскольку Pika не делит его между потоками
            with connect() as connection:
                channel = connection.channel()
                prepare_publisher(channel, REQUESTS_QUEUE)
                publish(channel, REQUESTS_QUEUE, request)
        except (AMQPError, OSError) as error:
            self.log_error("Ошибка публикации заявки %s. %s", request["request_id"], error)
            self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Публикация заявки не подтверждена"})
            return

        self.send_json(HTTPStatus.ACCEPTED, {"request_id": request["request_id"]})


def main():
    with ThreadingHTTPServer(("0.0.0.0", 8080), RequestHandler) as server:
        print("HTTP-шлюз запущен на порту 8080")
        server.serve_forever()


if __name__ == "__main__":
    run_service("gateway", main)
