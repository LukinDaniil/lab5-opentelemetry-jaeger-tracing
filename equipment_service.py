import os
import sqlite3
from contextlib import closing

from opentelemetry import trace
from pika.exceptions import UnroutableError

from equipment_catalog import find_equipment, get_equipment, initialize_catalog, list_equipment
from messaging import (
    EQUIPMENT_QUEUE,
    EQUIPMENT_RESULTS_QUEUE,
    connect,
    integer_field,
    list_page,
    prepare_publisher,
    publish,
    register_query,
    register_request_consumer,
    text_field,
)
from tracing import run_service


TRACER = trace.get_tracer(__name__)


def send_result(channel, result, properties):
    if properties.reply_to:
        try:
            publish(channel, properties.reply_to, result, correlation_id=properties.correlation_id, is_reply=True)
            return
        except UnroutableError:
            # Временная очередь клиента может исчезнуть до окончания обработки
            print(f"Очередь ответа {properties.reply_to!r} недоступна", flush=True)

    if result["status"] != "invalid_request":
        publish(channel, EQUIPMENT_RESULTS_QUEUE, result, correlation_id=properties.correlation_id)


def get_item(database, payload):
    item = get_equipment(database, integer_field(payload, "equipment_id"))
    if item is None:
        return {"status": "not_found"}
    return {"status": "ok", "equipment": dict(item)}


def list_items(database, payload):
    equipment_type = text_field(payload, "equipment_type") if "equipment_type" in payload else None
    room = text_field(payload, "room") if "room" in payload else None
    limit, offset = list_page(payload)
    rows = list_equipment(database, equipment_type, room, limit, offset)
    return {"status": "ok", "items": [dict(row) for row in rows]}


def check_availability(database, payload):
    equipment_id = integer_field(payload, "equipment_id")
    quantity = integer_field(payload, "quantity")
    item = get_equipment(database, equipment_id)
    if item is None:
        return {"status": "not_found"}
    available_quantity = item["available_quantity"]
    return {
        "status": "ok",
        "equipment_id": equipment_id,
        "quantity": quantity,
        "available_quantity": available_quantity,
        "available": available_quantity >= quantity,
    }


def main():
    path = os.environ.get("EQUIPMENT_DB", "equipment.sqlite3")
    with closing(sqlite3.connect(path)) as database:
        database.row_factory = sqlite3.Row
        initialize_catalog(database)
        with connect() as connection:
            channel = connection.channel()
            prepare_publisher(channel, EQUIPMENT_RESULTS_QUEUE)

            def search(request):
                with TRACER.start_as_current_span(
                    "select equipment", attributes={"db.system.name": "sqlite"}
                ) as span:
                    result = find_equipment(database, request)
                    span.set_attribute("app.result.status", result["status"])
                    if "equipment_id" in result:
                        span.set_attribute("app.equipment.id", result["equipment_id"])
                    return result

            def respond(result, properties):
                send_result(channel, result, properties)
                print(f"Результат подбора по заявке {result['request_id']}: {result['status']}")

            channel.basic_qos(prefetch_count=1)
            register_request_consumer(channel, EQUIPMENT_QUEUE, search, respond=respond)
            register_query(channel, "equipment.get", lambda payload: get_item(database, payload))
            register_query(channel, "equipment.list", lambda payload: list_items(database, payload))
            register_query(channel, "equipment.availability", lambda payload: check_availability(database, payload))
            channel.start_consuming()


if __name__ == "__main__":
    run_service("equipment", main)
