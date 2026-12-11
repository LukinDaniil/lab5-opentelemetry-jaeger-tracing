import os
import sqlite3
from contextlib import closing

from opentelemetry import trace

from messaging import (
    EQUIPMENT_QUEUE,
    REQUESTS_QUEUE,
    connect,
    list_page,
    prepare_publisher,
    publish,
    register_query,
    register_request_consumer,
    request_id_field,
    text_field,
)
from tracing import run_service


TRACER = trace.get_tracer(__name__)


def create_table(database):
    with database:
        database.execute("""
            CREATE TABLE IF NOT EXISTS requests (
                request_id TEXT PRIMARY KEY NOT NULL,
                equipment_type TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)


def save_request(database, request):
    with database:
        # Повторная доставка сообщения не создаёт вторую запись заявки
        database.execute("""
            INSERT INTO requests (request_id, equipment_type, quantity)
            VALUES (:request_id, :equipment_type, :quantity)
            ON CONFLICT(request_id) DO NOTHING
        """, request)


def get_request(database, payload):
    request_id = request_id_field(payload)
    request = database.execute("""
        SELECT request_id, equipment_type, quantity, created_at
        FROM requests
        WHERE request_id = ?
    """, (request_id,)).fetchone()
    if request is None:
        return {"status": "not_found"}
    return {"status": "ok", "request": dict(request)}


def list_requests(database, payload):
    equipment_type = text_field(payload, "equipment_type") if "equipment_type" in payload else None
    limit, offset = list_page(payload)
    rows = database.execute("""
        SELECT request_id, equipment_type, quantity, created_at
        FROM requests
        WHERE (:equipment_type IS NULL OR equipment_type = :equipment_type)
        ORDER BY created_at DESC, request_id
        LIMIT :limit OFFSET :offset
    """, {"equipment_type": equipment_type, "limit": limit, "offset": offset})
    return {"status": "ok", "items": [dict(row) for row in rows]}


def summarize_requests(database):
    rows = database.execute("""
        SELECT equipment_type, COUNT(*) AS request_count
        FROM requests
        GROUP BY equipment_type
        ORDER BY request_count DESC, equipment_type
    """)
    return {"status": "ok", "items": [dict(row) for row in rows]}


def main():
    path = os.environ.get("REQUESTS_DB", "requests.sqlite3")
    with closing(sqlite3.connect(path)) as database:
        database.row_factory = sqlite3.Row
        create_table(database)
        with connect() as connection:
            channel = connection.channel()
            prepare_publisher(channel, EQUIPMENT_QUEUE)

            def register_request(request):
                with TRACER.start_as_current_span(
                    "save request", attributes={"db.system.name": "sqlite"}
                ):
                    save_request(database, request)
                publish(channel, EQUIPMENT_QUEUE, request)
                print(f"Заявка {request['request_id']} сохранена, задание на подбор отправлено")

            channel.basic_qos(prefetch_count=1)
            register_request_consumer(channel, REQUESTS_QUEUE, register_request)
            register_query(channel, "requests.get", lambda payload: get_request(database, payload))
            register_query(channel, "requests.list", lambda payload: list_requests(database, payload))
            register_query(channel, "requests.summary", lambda _: summarize_requests(database))
            channel.start_consuming()


if __name__ == "__main__":
    run_service("requests", main)
