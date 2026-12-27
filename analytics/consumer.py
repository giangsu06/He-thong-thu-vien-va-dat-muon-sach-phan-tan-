import json
import logging
import time

import pika

from app.config import (
    ANALYTICS_QUEUE,
    RABBITMQ_URL,
    RESERVATION_EVENT_EXCHANGE,
)


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def decode_event(body: bytes) -> dict:
    event = json.loads(body)
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")
    reservation_id = event.get("reservation_id")
    if type(reservation_id) is not int or reservation_id < 1:
        raise ValueError("reservation_id must be a positive integer")
    return event


def handle_message(channel, method, properties, body) -> None:
    try:
        event = decode_event(body)
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
        logger.warning("Bo qua event khong hop le; no_ack: %s", error)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    try:
        routing_key = method.routing_key
        logger.info(
            "Analytics event: routing_key=%s reservation_id=%s payload=%s",
            routing_key,
            event["reservation_id"],
            json.dumps(event, ensure_ascii=False),
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
    except Exception:
        logger.exception("Analytics ghi log that bai; thu lai")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def consume_forever() -> None:
    while True:
        connection = None
        try:
            connection = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
            channel = connection.channel()
            channel.exchange_declare(
                exchange=RESERVATION_EVENT_EXCHANGE,
                exchange_type="topic",
                durable=True,
            )
            channel.queue_declare(queue=ANALYTICS_QUEUE, durable=True)
            channel.queue_bind(
                exchange=RESERVATION_EVENT_EXCHANGE,
                queue=ANALYTICS_QUEUE,
                routing_key="reservation.received",
            )
            channel.queue_bind(
                exchange=RESERVATION_EVENT_EXCHANGE,
                queue=ANALYTICS_QUEUE,
                routing_key="reservation.status_changed",
            )
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=ANALYTICS_QUEUE, on_message_callback=handle_message)
            logger.info("Analytics dang lang nghe queue %s", ANALYTICS_QUEUE)
            channel.start_consuming()
        except Exception:
            logger.exception("Mat ket noi RabbitMQ; se ket noi lai")
            time.sleep(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    consume_forever()
