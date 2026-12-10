import asyncio
import json
import logging
import threading
from datetime import datetime, timezone

import pika
from fastapi import WebSocket

from app.config import RABBITMQ_URL, RESERVATION_STATUS_EXCHANGE


logger = logging.getLogger(__name__)
VALID_RESERVATION_STATUSES = {"Pending", "Reserved", "Rejected", "Borrowed", "Returned"}


def create_status_message(reservation_id: int, status: str) -> dict:
    return {
        "reservation_id": reservation_id,
        "status": status,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }


class ReservationStatusHub:
    def __init__(self) -> None:
        self._subscribers: dict[int, set[asyncio.Queue]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None

    def subscribe(self, reservation_id: int) -> asyncio.Queue:
        loop = asyncio.get_running_loop()
        if self._loop is None or self._loop.is_closed():
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("Reservation status subscribers must share one event loop")
        queue = asyncio.Queue()
        self._subscribers.setdefault(reservation_id, set()).add(queue)
        return queue

    def unsubscribe(self, reservation_id: int, queue: asyncio.Queue) -> None:
        subscribers = self._subscribers.get(reservation_id)
        if subscribers is None:
            return
        subscribers.discard(queue)
        if not subscribers:
            del self._subscribers[reservation_id]
        if not self._subscribers:
            self._loop = None

    def publish(self, message: dict) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(self._deliver, message)

    def _deliver(self, message: dict) -> None:
        for queue in tuple(self._subscribers.get(message["reservation_id"], ())):
            queue.put_nowait(message)


reservation_status_hub = ReservationStatusHub()


async def send_status_updates(websocket: WebSocket, queue: asyncio.Queue) -> None:
    while True:
        await websocket.send_json(await queue.get())


def _decode_status_message(body: bytes) -> dict:
    message = json.loads(body)
    if not isinstance(message, dict):
        raise ValueError("Status event must be a JSON object")
    reservation_id = message.get("reservation_id")
    if type(reservation_id) is not int or reservation_id < 1:
        raise ValueError("reservation_id must be a positive integer")
    status = message.get("status")
    if not isinstance(status, str) or status not in VALID_RESERVATION_STATUSES:
        raise ValueError("status is invalid")
    if not isinstance(message.get("updated_at"), str):
        raise ValueError("updated_at must be a string")
    return message


def consume_status_events(
    loop: asyncio.AbstractEventLoop,
    stop_event: threading.Event,
    ready_event: threading.Event,
) -> None:
    while not stop_event.is_set():
        connection = None
        try:
            connection = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
            channel = connection.channel()
            channel.exchange_declare(
                exchange=RESERVATION_STATUS_EXCHANGE,
                exchange_type="fanout",
                durable=True,
            )
            queue_name = channel.queue_declare(queue="", exclusive=True, auto_delete=True).method.queue
            channel.queue_bind(exchange=RESERVATION_STATUS_EXCHANGE, queue=queue_name)
            ready_event.set()

            def on_message(channel, method, properties, body):
                try:
                    message = _decode_status_message(body)
                except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
                    logger.warning("Bo qua status event khong hop le: %s", error)
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return

                try:
                    loop.call_soon_threadsafe(reservation_status_hub.publish, message)
                except RuntimeError:
                    logger.exception("Khong the gui status event vao event loop")
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    return
                channel.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=queue_name, on_message_callback=on_message)
            logger.info("API dang lang nghe exchange %s", RESERVATION_STATUS_EXCHANGE)
            while not stop_event.is_set() and connection.is_open:
                connection.process_data_events(time_limit=1)
        except Exception:
            if not stop_event.is_set():
                logger.exception("Mat ket noi status events; se ket noi lai")
                stop_event.wait(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()
