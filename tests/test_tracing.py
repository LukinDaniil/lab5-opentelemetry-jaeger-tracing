import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest


def send_request(quantity):
    trace_id = uuid4().hex
    parent_span_id = uuid4().hex[:16]
    request = Request(
        "http://gateway:8080/requests",
        data=json.dumps({"equipment_type": "проектор", "quantity": quantity}).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "traceparent": f"00-{trace_id}-{parent_span_id}-01",
        },
    )
    return request, trace_id, parent_span_id


def attributes(item):
    return {entry["key"]: next(iter(entry["value"].values())) for entry in item["attributes"]}


def wait_for_spans(trace_id, expected_names):
    jaeger_url = os.environ.get("JAEGER_URL", "http://jaeger:16686")
    deadline = time.monotonic() + 15
    spans = {}
    while time.monotonic() < deadline:
        try:
            with urlopen(f"{jaeger_url}/api/v3/traces/{trace_id}", timeout=3) as response:
                for line in response:
                    for resource in json.loads(line)["result"]["resourceSpans"]:
                        service = attributes(resource["resource"])["service.name"]
                        for scope in resource["scopeSpans"]:
                            for span in scope["spans"]:
                                spans[span["name"]] = (service, span)
        except HTTPError as error:
            if error.code != 404:
                raise
        except URLError:
            pass

        if expected_names <= spans.keys():
            return spans
        time.sleep(0.25)

    pytest.fail(f"В трейсе {trace_id} отсутствуют спаны {expected_names - spans.keys()}")


@pytest.mark.parametrize(("quantity", "result_status"), [(4, "matched"), (9, "insufficient_stock")])
def test_request_trace_crosses_services(quantity, result_status, query_service):
    request, trace_id, parent_span_id = send_request(quantity)
    with urlopen(request, timeout=5) as response:
        assert response.status == 202
        request_id = json.load(response)["request_id"]

    chain = {
        "POST /requests": ("gateway", None),
        "send requests.create": ("gateway", "POST /requests"),
        "process requests.create": ("requests", "send requests.create"),
        "save request": ("requests", "process requests.create"),
        "send equipment.search": ("requests", "process requests.create"),
        "process equipment.search": ("equipment", "send equipment.search"),
        "select equipment": ("equipment", "process equipment.search"),
        "send equipment.results": ("equipment", "process equipment.search"),
    }
    spans = wait_for_spans(trace_id, set(chain))
    for name, (service, parent) in chain.items():
        actual_service, span = spans[name]
        assert actual_service == service
        assert span["traceId"] == trace_id
        assert span["parentSpanId"] == (spans[parent][1]["spanId"] if parent else parent_span_id)

    gateway_attributes = attributes(spans["POST /requests"][1])
    assert gateway_attributes["app.request.id"] == request_id
    assert int(gateway_attributes["http.response.status_code"]) == 202
    assert attributes(spans["select equipment"][1])["app.result.status"] == result_status
    assert attributes(spans["send equipment.results"][1])["app.request.id"] == request_id
    stored = query_service("requests.get", {"request_id": request_id})
    assert stored["request"]["quantity"] == quantity


def test_rejected_http_request_has_no_amqp_span():
    request, trace_id, _ = send_request(0)
    with pytest.raises(HTTPError) as error:
        urlopen(request, timeout=5)
    assert error.value.code == 400
    error.value.close()

    spans = wait_for_spans(trace_id, {"POST /requests"})
    assert set(spans) == {"POST /requests"}
    assert int(attributes(spans["POST /requests"][1])["http.response.status_code"]) == 400
