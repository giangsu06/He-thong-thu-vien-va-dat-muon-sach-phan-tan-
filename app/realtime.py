import asyncio
import json
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path

import pika
from fastapi import WebSocket

from app.config import (
    NOTIFICATION_QUEUE,
    RABBITMQ_URL,
    RESERVATION_EVENT_EXCHANGE,
    RESERVATION_STATUS_ROUTING_KEY,
)


logger = logging.getLogger(__name__)
VALID_RESERVATION_STATUSES = {"Pending", "Reserved", "Rejected", "Borrowed", "Returned"}
NOTIFICATION_HISTORY = Path(__file__).resolve().parent / "notification_history.json"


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


class NotificationStore:
    def __init__(self) -> None:
        self._items: dict[int, dict] = {}

    def save(self, message: dict) -> None:
        reservation_id = message["reservation_id"]
        try:
            history = []
            if NOTIFICATION_HISTORY.exists():
                history = json.loads(NOTIFICATION_HISTORY.read_text(encoding="utf-8"))
            history.append(message)
            NOTIFICATION_HISTORY.write_text(
                json.dumps(history, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except (OSError, json.JSONDecodeError) as error:
            logger.error("Khong the ghi lich su thong bao: %s", error)
            raise
        self._items[reservation_id] = message

    def get(self, reservation_id: int) -> dict | None:
        return self._items.get(reservation_id)


notification_store = NotificationStore()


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
                exchange=RESERVATION_EVENT_EXCHANGE,
                exchange_type="topic",
                durable=True,
            )
            channel.queue_declare(queue=NOTIFICATION_QUEUE, durable=True)
            channel.queue_bind(
                exchange=RESERVATION_EVENT_EXCHANGE,
                queue=NOTIFICATION_QUEUE,
                routing_key=RESERVATION_STATUS_ROUTING_KEY,
            )
            channel.basic_qos(prefetch_count=1)
            ready_event.set()

            def on_message(channel, method, properties, body):
                try:
                    message = _decode_status_message(body)
                except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
                    logger.warning("Bo qua status event khong hop le: %s", error)
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    return

                try:
                    notification_store.save(message)
                except Exception:
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    return
                try:
                    loop.call_soon_threadsafe(reservation_status_hub.publish, message)
                except RuntimeError:
                    logger.exception("Khong the gui status event vao event loop")
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    return
                channel.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=NOTIFICATION_QUEUE, on_message_callback=on_message)
            logger.info("API dang lang nghe notification queue %s", NOTIFICATION_QUEUE)
            while not stop_event.is_set() and connection.is_open:
                connection.process_data_events(time_limit=1)
        except Exception:
            if not stop_event.is_set():
                logger.exception("Mat ket noi status events; se ket noi lai")
                stop_event.wait(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()
