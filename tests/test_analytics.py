from types import SimpleNamespace

from analytics import consumer


class FakeChannel:
    def __init__(self):
        self.acknowledgements = []
        self.rejections = []

    def basic_ack(self, delivery_tag):
        self.acknowledgements.append(delivery_tag)

    def basic_nack(self, delivery_tag, requeue):
        self.rejections.append((delivery_tag, requeue))


def test_analytics_accepts_both_supported_event_shapes():
    channel = FakeChannel()

    consumer.handle_message(
        channel,
        SimpleNamespace(delivery_tag=1, routing_key="reservation.received"),
        None,
        b'{"reservation_id":1,"occurred_at":"2026-12-27T00:00:00+00:00"}',
    )
    consumer.handle_message(
        channel,
        SimpleNamespace(delivery_tag=2, routing_key="reservation.status_changed"),
        None,
        b'{"reservation_id":1,"status":"Reserved","updated_at":"2026-12-27T00:00:01+00:00"}',
    )

    assert channel.acknowledgements == [1, 2]
    assert channel.rejections == []


def test_analytics_drops_malformed_event():
    channel = FakeChannel()

    consumer.handle_message(
        channel,
        SimpleNamespace(delivery_tag=3, routing_key="reservation.received"),
        None,
        b'{"reservation_id":"1"}',
    )

    assert channel.acknowledgements == []
    assert channel.rejections == [(3, False)]
