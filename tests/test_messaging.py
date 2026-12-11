import pika
import pytest
from pika.adapters.utils.connection_workflow import AMQPConnectorStackTimeout

from messaging import connect


def test_amqp_handshake_timeout_is_reported_as_timeout_error(monkeypatch):
    def time_out(_):
        raise AMQPConnectorStackTimeout("Время ожидания истекло")

    monkeypatch.setattr(pika, "BlockingConnection", time_out)
    with pytest.raises(TimeoutError):
        connect()
