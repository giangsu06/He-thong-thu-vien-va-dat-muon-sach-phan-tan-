import json
from types import SimpleNamespace

from app.services import ReservationNotFound
from worker import consumer


class FakeChannel:
    def __init__(self):
        self.acknowledgements = []
        self.rejections = []
        self.published_events = []

    def basic_ack(self, delivery_tag):
        self.acknowledgements.append(delivery_tag)

    def basic_nack(self, delivery_tag, requeue):
        self.rejections.append((delivery_tag, requeue))

    def exchange_declare(self, exchange, exchange_type, durable):
        self.exchange = (exchange, exchange_type, durable)

    def basic_publish(self, exchange, routing_key, body, properties):
        self.published_events.append((exchange, routing_key, json.loads(body)))


class FakeSession:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False


def test_worker_requeues_message_after_transient_processing_failure(monkeypatch):
    monkeypatch.setattr(consumer, "SessionLocal", FakeSession)

    def fail_processing(session, reservation_id):
        raise RuntimeError("database temporarily unavailable")

    monkeypatch.setattr(consumer, "process_reservation", fail_processing)
    channel = FakeChannel()

    consumer.handle_message(channel, SimpleNamespace(delivery_tag=7), None, b'{"reservation_id":1}')

    assert channel.rejections == [(7, True)]
    assert channel.acknowledgements == []


def test_worker_acknowledges_successfully_processed_message(monkeypatch):
    monkeypatch.setattr(consumer, "SessionLocal", FakeSession)
    monkeypatch.setattr(consumer, "process_reservation", lambda session, reservation_id: "Reserved")
    channel = FakeChannel()

    consumer.handle_message(channel, SimpleNamespace(delivery_tag=10), None, b'{"reservation_id":1}')

    assert channel.acknowledgements == [10]
    assert channel.rejections == []
    assert channel.published_events[0][2]["reservation_id"] == 1
    assert channel.published_events[0][2]["status"] == "Reserved"


def test_worker_drops_invalid_or_missing_reservation_messages(monkeypatch):
    channel = FakeChannel()

    consumer.handle_message(channel, SimpleNamespace(delivery_tag=8), None, b'{"reservation_id":"1"}')
    consumer.handle_message(channel, SimpleNamespace(delivery_tag=9), None, b"\xff")
    assert channel.rejections == [(8, False), (9, False)]

    monkeypatch.setattr(consumer, "SessionLocal", FakeSession)
    monkeypatch.setattr(
        consumer,
        "process_reservation",
        lambda session, reservation_id: (_ for _ in ()).throw(ReservationNotFound()),
    )
    consumer.handle_message(channel, SimpleNamespace(delivery_tag=10), None, b'{"reservation_id":99}')
    assert channel.rejections == [(8, False), (9, False), (10, False)]
    assert channel.acknowledgements == []


def test_status_event_is_published_to_topic_exchange():
    channel = FakeChannel()

    consumer.publish_status_event(channel, 1, "Reserved")

    assert channel.exchange == (
        "library.events",
        "topic",
        True,
    )
    assert channel.published_events[0][0] == "library.events"
    assert channel.published_events[0][1] == "reservation.status_changed"
    assert channel.published_events[0][2]["reservation_id"] == 1
