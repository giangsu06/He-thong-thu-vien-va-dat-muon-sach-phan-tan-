import json
import logging
import threading
import time

import pika
from sqlalchemy import select

from app.config import (
    RABBITMQ_URL,
    RESERVATION_EVENT_EXCHANGE,
    RESERVATION_QUEUE,
    RESERVATION_RECEIVED_ROUTING_KEY,
    RESERVATION_STATUS_ROUTING_KEY,
)
from app.db import Base, SessionLocal, engine
from app.models import OutboxEvent
from app.realtime import create_status_message
from app.services import ReservationNotFound, process_reservation


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def connect_rabbitmq():
    parameters = pika.URLParameters(RABBITMQ_URL)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_declare(queue=RESERVATION_QUEUE, durable=True)
    return connection, channel


def publish_event(channel, routing_key: str, event: dict) -> None:
    channel.exchange_declare(
        exchange=RESERVATION_EVENT_EXCHANGE,
        exchange_type="topic",
        durable=True,
    )
    channel.basic_publish(
        exchange=RESERVATION_EVENT_EXCHANGE,
        routing_key=routing_key,
        body=json.dumps(event),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )


def publish_status_event(channel, reservation_id: int, status: str) -> None:
    publish_event(
        channel,
        RESERVATION_STATUS_ROUTING_KEY,
        create_status_message(reservation_id, status),
    )


def dispatch_outbox() -> None:
    while True:
        try:
            with SessionLocal() as session:
                events = session.scalars(
                    select(OutboxEvent).where(OutboxEvent.dispatched.is_(False)).order_by(OutboxEvent.id).limit(50)
                ).all()
                for event in events:
                    connection, channel = connect_rabbitmq()
                    channel.confirm_delivery()
                    channel.exchange_declare(
                        exchange=RESERVATION_EVENT_EXCHANGE,
                        exchange_type="topic",
                        durable=True,
                    )
                    channel.basic_publish(
                        exchange=RESERVATION_EVENT_EXCHANGE,
                        routing_key=RESERVATION_RECEIVED_ROUTING_KEY,
                        body=json.dumps({
                            "reservation_id": event.reservation_id,
                            "occurred_at": event.created_at.isoformat(),
                        }),
                        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
                    )
                    channel.basic_publish(
                        exchange="",
                        routing_key=RESERVATION_QUEUE,
                        body=json.dumps({"reservation_id": event.reservation_id}),
                        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
                    )
                    connection.close()
                    event.dispatched = True
                if events:
                    session.commit()
        except Exception:
            logger.exception("Khong the day outbox vao RabbitMQ; se thu lai")
        time.sleep(1)


def handle_message(channel, method, properties, body) -> None:
    try:
        payload = json.loads(body)
        reservation_id = payload["reservation_id"]
        if type(reservation_id) is not int or reservation_id < 1:
            raise ValueError("reservation_id phai la so nguyen duong")
    except (json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError, ValueError) as error:
        logger.warning("Message dat muon khong hop le; bo qua: %s", error)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    try:
        with SessionLocal() as session:
            result = process_reservation(session, reservation_id)
        publish_status_event(channel, reservation_id, result)
    except ReservationNotFound:
        logger.warning("Khong tim thay yeu cau #%s; bo qua message", reservation_id)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    except Exception:
        logger.exception("Xu ly yeu cau #%s that bai; dua message vao hang doi lai", reservation_id)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    else:
        logger.info("Yeu cau #%s duoc xu ly: %s", reservation_id, result)
        channel.basic_ack(delivery_tag=method.delivery_tag)


def consume_forever() -> None:
    while True:
        connection = None
        try:
            connection, channel = connect_rabbitmq()
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=RESERVATION_QUEUE, on_message_callback=handle_message)
            logger.info("Worker dang lang nghe queue %s", RESERVATION_QUEUE)
            channel.start_consuming()
        except Exception:
            logger.exception("Mat ket noi RabbitMQ; se ket noi lai")
            time.sleep(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()


def main() -> None:
    Base.metadata.create_all(bind=engine)
    threading.Thread(target=dispatch_outbox, daemon=True).start()
    consume_forever()


if __name__ == "__main__":
    main()