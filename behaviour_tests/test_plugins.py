"""The state and metrics plugins, and plugins of others"""

import json

import pytest

from harness import wait_for
from test_events import LISTENER, fire

COMMON = {"service_name", "process_name", "api_name", "timestamp"}


def with_plugin(service, name, **options):
    config = service.config()
    config["plugins"] = {name: {"enabled": True, **options}}
    return config


def stored_events(redis_client, api):
    return [
        (
            fields[b"event_name"].decode(),
            {k[1:].decode(): json.loads(v) for k, v in fields.items() if k.startswith(b":")},
        )
        for _, fields in redis_client.xrange(f"{api}.*:stream")
        if b"event_name" in fields
    ]


@pytest.mark.questionable
def test_state_plugin(service):
    """A worker with this plugin does not start"""
    config = with_plugin(service, "internal_state")
    worker = service.start_worker(LISTENER, config=config)
    assert worker.wait() == 1
    assert "'Namespace' object has no attribute 'no_ping'" in worker.output


@pytest.mark.questionable
def test_metrics_plugin(service, redis_client, wait_until_listening):
    """Works, but the `event_id` of each event is the text "event_id\" """
    config = with_plugin(service, "internal_metrics")
    service.start_worker(LISTENER, config=config)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1) + "\nbus.my.shop.add(a=1, b=2)")
    wait_for(lambda: len(stored_events(redis_client, "internal.metrics")) == 7)
    events = dict(stored_events(redis_client, "internal.metrics"))
    assert {name: set(event) - COMMON for name, event in events.items()} == {
        "event_fired": {"event_id", "event_name", "kwargs"},
        "event_received": {"event_id", "event_name", "kwargs"},
        "event_processed": {"event_id", "event_name", "kwargs"},
        "rpc_call_sent": {"id", "procedure_name", "kwargs"},
        "rpc_call_received": {"id", "procedure_name"},
        "rpc_response_sent": {"id", "procedure_name", "result"},
        "rpc_response_received": {"id", "procedure_name"},
    }
    assert events["event_received"]["event_id"] == "event_id"
    assert events["event_received"]["process_name"] == "worker_1"
