import os


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://library:library@localhost:5432/library",
)
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F")
RESERVATION_QUEUE = "reservation_requests"
RESERVATION_EVENT_EXCHANGE = "library.events"
RESERVATION_STATUS_EXCHANGE = "reservation_status"  # Backward-compatible alias
RESERVATION_RECEIVED_ROUTING_KEY = "reservation.received"
RESERVATION_STATUS_ROUTING_KEY = "reservation.status_changed"
NOTIFICATION_QUEUE = "library.notifications.reservation-status"
ANALYTICS_QUEUE = "library.analytics.reservation-events"