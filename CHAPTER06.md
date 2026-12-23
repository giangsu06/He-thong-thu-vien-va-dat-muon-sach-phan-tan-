# CHƯƠNG 6 - Xử lý bất đồng bộ với hàng đợi và dịch vụ xử lý nền

## Mục tiêu chương

Sau khi học xong chương này, người học có thể:

- Nhận diện mẫu trao đổi thông điệp bất đồng bộ dựa trên hàng đợi và phân biệt nó với REST, gRPC và các mẫu đồng bộ đã học.
- Phân tích ba hạn chế chủ yếu của xử lý đồng bộ và giải thích cách hàng đợi khắc phục từng hạn chế.
- Giải thích vai trò của producer, consumer, broker và cơ chế nhiều consumer cạnh tranh.
- Thiết kế luồng: API nhận yêu cầu, ghi trạng thái ban đầu, đưa công việc vào hàng đợi, worker xử lý và thông báo kết quả.
- Triển khai RabbitMQ bằng Python/Pika trong dự án thư viện này.
- Chạy thử trường hợp worker hoạt động bình thường, worker dừng đột ngột, nhiều worker cạnh tranh và broker tạm mất kết nối.

## 6.1 Xử lý bất đồng bộ với hàng đợi

### 6.1.1 Mẫu trao đổi thông điệp bất đồng bộ

Trong REST và gRPC, client gửi yêu cầu và thường chờ phản hồi. Mẫu này là liên kết chặt về mặt thời gian: client và server cần hoạt động cùng lúc và cần thỏa thuận về tốc độ xử lý.

Với hàng đợi, producer không gọi trực tiếp consumer mà gửi một thông điệp đến một broker trung gian. Consumer lấy thông điệp ra khi sẵn sàng xử lý.

```text
Client
  |
  | POST /reservations
  v
FastAPI  ---> RabbitMQ queue: reservation_requests ---> Worker
  |                                                        |
  | trạng thái Pending trong PostgreSQL                    | Reserved / Rejected
  |                                                        v
  +---------------- RabbitMQ fanout exchange ---------------+
                              |
                              v
                       API / WebSocket
```

Mô hình hàng đợi cung cấp bộ đệm thời gian. Producer có thể gửi công việc nhanh hơn hoặc ngay cả khi consumer chưa khởi động. Consumer có thể xử lý sau đó mà không cần yêu cầu producer trực tiếp chờ.

Các thao tác cơ bản:

| Thao tác | Ý nghĩa |
| --- | --- |
| `put/publish` | Đưa thông điệp vào hàng đợi |
| `get` | Lấy thông điệp theo chế độ chặn |
| `poll` | Kiểm tra và lấy thông điệp theo chế độ không chặn |
| `notify/consume` | Đăng ký nhận thông điệp và xử lý bằng callback |

Thông điệp có thể là tạm thời hoặc bền vững:

- Thông điệp tạm thời chỉ nằm trong bộ nhớ. Broker khởi động lại có thể làm mất thông điệp.
- Thông điệp bền vững được ghi xuống đĩa. Kết hợp với durable queue, hệ thống có thể giữ công việc qua lần khởi động lại broker.

Trong dự án này:

- Queue `reservation_requests` là hàng đợi công việc, durable.
- Exchange `reservation_status` là fanout exchange dùng phát thông báo trạng thái cho API.
- API đóng vai trò producer khi ghi và đưa yêu cầu đặt mượn vào hàng đợi.
- Worker đóng vai trò consumer xử lý yêu cầu.
- WebSocket là kênh trạng thái thời gian thực, nhưng không thay thế REST để truy vấn lại dữ liệu.

### 6.1.2 Ba hạn chế của xử lý đồng bộ

#### Hạn chế 1: Liên kết chặt về thời gian

Trong RPC truyền thống, client và server phải hoạt động cùng thời điểm. Nếu server đang sập hoặc khởi động lại, yêu cầu có thể thất bại.

Hàng đợi khắc phục bằng cách lưu công việc trong broker. Producer nhận phản hồi “đã tiếp nhận” khi công việc được ghi vào hệ thống, còn xử lý thực tế diễn ra sau.

Trong dự án, `POST /reservations` tạo yêu cầu với trạng thái `Pending`, ghi `OutboxEvent` trong cùng giao dịch PostgreSQL rồi trả `202 Accepted`. Worker sau đó có thể xử lý khi sẵn sàng.

#### Hạn chế 2: Khác biệt tốc độ xử lý

Server đồng bộ có thể bị quá tải khi nhiều client gửi yêu cầu cùng lúc. Chỉ tăng số worker đứng sau một hàng đợi, hệ thống có thể hấp thụ số công việc tăng đột biến.

Hàng đợi không loại bỏ tải xử lý; nó dời thời điểm xử lý và tạo khả năng điều chỉnh số consumer theo tải.

#### Hạn chế 3: Phụ thuộc và lan truyền lỗi

Luồng đồng bộ nối API với nhiều dịch vụ phụ thuộc có thể lan truyền lỗi theo chuỗi. Một dịch vụ chậm cũng làm API chậm.

Hàng đợi giảm mức độ liên kết trực tiếp: API không chờ kết quả xử lý từ worker. Tuy nhiên, hệ thống vẫn cần cơ chế theo dõi, thử lại, dead-letter và truy vết để xử lý các công việc thất bại.

### 6.1.3 Producer, broker, consumer và cơ chế cạnh tranh

- Producer tạo thông điệp và xuất bản nó.
- Broker quản lý exchange, queue, định tuyến, lưu trữ và xác nhận.
- Consumer đăng ký queue, nhận thông điệp và xử lý nghiệp vụ.

Nếu nhiều consumer cùng đăng ký một queue trong chế độ work queue:

- RabbitMQ phân công thông điệp theo cơ chế round-robin tương đối.
- Một thông điệp chỉ được giao cho một consumer trong một lần xử lý.
- Consumer dùng `prefetch_count=1` để không nhận công việc mới trước khi xử lý xong công việc đang có.
- Có thể chia tải bằng cách chạy nhiều replica của worker.

## 6.2 Kỹ thuật lập trình cơ bản với RabbitMQ

Dự án dùng Pika 1.3.2. Tất cả cấu hình RabbitMQ tập trung trong `app/config.py`.

### 6.2.1 Thiết lập kết nối và channel

Pika có kết nối TCP lâu dài và channel logic bên trong kết nối:

```python
import pika
from app.config import RABBITMQ_URL

parameters = pika.URLParameters(RABBITMQ_URL)
connection = pika.BlockingConnection(parameters)
channel = connection.channel()
```

Trong worker, kết nối được tạo lại sau khi mất kết nối để hệ thống tự hồi phục:

```python
while True:
    connection = None
    try:
        connection = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
        channel = connection.channel()
        channel.start_consuming()
    except Exception:
        time.sleep(3)
    finally:
        if connection is not None and connection.is_open:
            connection.close()
```

Không nên mở một kết nối TCP mới cho mỗi thông điệp. Trong Pika blocking API, có thể tái sử dụng một kết nối và một channel trong vòng đời worker.

### 6.2.2 Khai báo queue bền vững

```python
channel.queue_declare(queue="reservation_requests", durable=True)
channel.basic_qos(prefetch_count=1)
```

- `durable=True` giữ queue sau khi RabbitMQ khởi động lại.
- `prefetch_count=1` giới hạn mỗi consumer còn tối đa một thông điệp đang xử lý chưa xác nhận.
- Hàng đợi và exchange đều phải được khai báo lại ở producer và consumer để không phụ thuộc thứ tự khởi động.

### 6.2.3 Tuần tự hóa và publish thông điệp

Thông điệp công việc trong dự án là JSON:

```json
{"reservation_id": 1}
```

Publisher đặt `delivery_mode=2` để đánh dấu message bền vững và `content_type="application/json"` để mô tả định dạng dữ liệu:

```python
channel.basic_publish(
    exchange="",
    routing_key="reservation_requests",
    body=json.dumps({"reservation_id": event.reservation_id}),
    properties=pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json",
    ),
)
channel.confirm_delivery()
```

`channel.confirm_delivery()` bật publisher confirm. Sau `basic_publish`, Pika có thể phát hiện broker không chấp nhận thông điệp. Tuyến tin cậy của dự án còn dùng transactional outbox để tránh mất yêu cầu nếu RabbitMQ tạm thời không hoạt động.

### 6.2.4 Transactional outbox

Trong `POST /reservations`, API tạo `Reservation(status="Pending")` và `OutboxEvent(reservation_id=...)` trong cùng một transaction:

```python
reservation = Reservation(
    user_id=payload.user_id,
    book_id=payload.book_id,
    status="Pending",
)
session.add(reservation)
session.flush()
session.add(OutboxEvent(reservation_id=reservation.id))
session.commit()
```

Nếu commit thành công, outbox ghi nhận công việc cần gửi. Nếu RabbitMQ sập, worker dispatcher có thể thử lại các event có `dispatched=False` mỗi giây.

Luồng này tránh lỗi hai general cases:

1. Không ghi database nhưng quên gửi queue.
2. Gửi queue nhưng giao dịch database chưa commit.

Outbox không tự đảm bảo exactly-once. Worker vẫn cần xử lý idempotent để phòng trường hợp publish hoặc ACK trùng.

### 6.2.5 Consume và xác nhận message

Worker đăng ký callback:

```python
channel.basic_consume(
    queue="reservation_requests",
    on_message_callback=handle_message,
)
```

Khi xử lý thành công:

```python
channel.basic_ack(delivery_tag=method.delivery_tag)
```

ACK báo cho broker biết có thể xóa thông điệp.

Khi dữ liệu hỏng:

```python
channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
```

Thông điệp bị loại bỏ vì đưa lại sẽ làm vòng lặp lỗi vô hạn.

Khi lỗi tạm thời:

```python
channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
```

Thông điệp được đưa lại queue để thử lần sau.

Luồng quyết định trong `worker/consumer.py`:

```text
Nhận message
   |
   +-- JSON không hợp lệ / reservation_id không hợp lệ -> NACK(requeue=False)
   |
   +-- Reservation không tồn tại -> NACK(requeue=False)
   |
   +-- Lỗi database hoặc lỗi tạm thời -> NACK(requeue=True)
   |
   +-- Xử lý thành công -> publish status event -> ACK
```

Không nên gửi ACK trước khi xử lý xong và publish trạng thái. Không nên requeue dữ liệu hỏng vì điều đó không sửa dữ liệu.

### 6.2.6 Cơ chế at-least-once và idempotency

ACK đảm bảo ít nhất một lần xử lý theo nghĩa kinh điển: broker chỉ xóa message sau ACK. Nếu worker dừng trước khi ACK, broker có thể giao lại message cho worker khác.

Hậu quả là message có thể được xử lý lặp. Worker phải idempotent:

```python
def process_reservation(session, reservation_id):
    reservation = ...
    if reservation.status != "Pending":
        return reservation.status

    # Xử lý chỉ khi trạng thái đang Pending
```

`process_reservation` kiểm tra trạng thái trong transaction và khóa hàng bằng `with_for_update()`. Vì vậy:

- Một message xử lý lần đầu có thể chuyển `Pending` sang `Reserved`.
- Message trùng lần sau đọc trạng thái `Reserved` và không trừ tồn kho thêm.
- Giá trị tồn kho không bị giảm hai lần.

Idempotency của worker là bắt buộc trong hệ thống bất đồng bộ dù mỗi queue message thường chỉ được giao một consumer duy nhất.

## 6.3 Ứng dụng Chương 6 trong hệ thống thư viện

### 6.3.1 Kiến trúc luồng đặt mượn

1. Client gọi `POST /reservations`.
2. API kiểm tra user và book tồn tại.
3. API tạo reservation với trạng thái `Pending`.
4. API tạo outbox event trong cùng transaction.
5. Outbox dispatcher đưa `{"reservation_id": ...}` đến queue `reservation_requests`.
6. Worker nhận message, kiểm tra tồn kho và cập nhật trạng thái:
   - còn bản: `Reserved`, giảm `available_copies`;
   - hết bản: `Rejected`;
   - đã xử lý trước đó: trả lại trạng thái hiện tại.
7. Worker phát status event đến fanout exchange `reservation_status`.
8. API status listener nhận event và chuyển đến WebSocket của reservation tương ứng.

Trạng thái hợp lệ:

```text
Pending -> Reserved -> Borrowed -> Returned
Pending -> Rejected
```

Tính hợp lệ của chuyển trạng thái được bảo vệ trong `app/services.py`.

### 6.3.2 Chạy hệ thống bằng Docker Compose

Cần Docker Desktop và Docker Engine.

```bash
docker compose up --build
```

Các thành phần:

- API: `http://localhost:8000`
- Swagger: `http://localhost:8000/docs`
- PostgreSQL: cổng nội bộ `5432`
- RabbitMQ: `amqp://library:library@rabbitmq:5672/%2F`
- RabbitMQ Management: `http://localhost:15672`
- Tài khoản Management: `library` / `library`

Đợi healthcheck của PostgreSQL và RabbitMQ hoàn tất trước khi chạy thử.

### 6.3.3 Tạo yêu cầu đặt mượn

```bash
curl -X POST http://localhost:8000/reservations \
  -H "Content-Type: application/json" \
  -d '{"user_id":1,"book_id":1}'
```

Phản hồi mong đợi:

```json
{
  "id": 1,
  "user_id": 1,
  "book_id": 1,
  "status": "Pending"
}
```

Theo dõi:

```bash
curl http://localhost:8000/reservations/1
```

Sau khi worker xử lý, kết quả sẽ là `Reserved` hoặc `Rejected`.

### 6.3.4 Theo dõi trạng thái qua WebSocket

```javascript
const reservationId = 1;
const socket = new WebSocket(
  `ws://localhost:8000/ws/reservations/${reservationId}`
);

socket.onmessage = (event) => {
  console.log(JSON.parse(event.data));
};
```

Thông điệp đầu tiên là trạng thái hiện tại đọc từ PostgreSQL. Các thông điệp sau đến từ `reservation_status` fanout exchange.

Nếu mất WebSocket, client dùng `GET /reservations/{id}` để đọc trạng thái mới nhất. Đây là cơ chế phục hồi dữ liệu mà worker không thể thay thế bằng một thông báo thời gian thực.

### 6.3.5 Trường hợp worker hoạt động bình thường

1. Tạo một reservation.
2. Quan sát log worker.
3. Worker nhận message.
4. Worker cập nhật reservation.
5. Worker publish status event và ACK message.

Trong RabbitMQ Management, queue `reservation_requests` sau xử lý nên trở về trạng thái rỗng.

### 6.3.6 Trường hợp worker ngừng đột ngột

Dừng container worker:

```bash
docker compose stop worker
```

Tạo một reservation mới và quan sát trạng thái vẫn là `Pending`. Khởi động lại worker:

```bash
docker compose start worker
```

Worker tiếp tục nhận và xử lý message. Đây là minh họa temporal decoupling.

Nếu worker dừng sau khi thay đổi database nhưng trước khi ACK, message có thể được giao lại. `process_reservation` kiểm tra trạng thái để không xử lý trùng:

- worker lần đầu xử lý `Pending` và đổi sang `Reserved`;
- worker lần sau nhận lại message, thấy trạng thái không còn `Pending` và không trừ tồn kho lần hai;
- worker ACK message.

### 6.3.7 Trường hợp nhiều worker cạnh tranh

Chạy thêm worker bằng Docker Compose:

```bash
docker compose up --build --scale worker=3 -d
```

Tạo nhiều reservation liên tiếp. Ba worker cùng đăng ký `reservation_requests`, một consumer nhận tối đa một message nhờ `prefetch_count=1`.

Quan sát log của cả ba container:

```bash
docker compose logs -f worker
```

RabbitMQ phân công các message cho các consumer khác nhau. Khi worker kết thúc công việc, worker đó có thể nhận message tiếp theo.

Trong trường hợp nhiều yêu cầu đặt cùng một cuốn sách:

- PostgreSQL `with_for_update()` khóa reservation hoặc book khi xử lý.
- Một worker xử lý reservation đầu tiên có thể giữ bản cuối.
- Worker còn lại chuyển reservation sang `Rejected`.
- Không cho số `available_copies` giảm xuống dưới 0.

### 6.3.8 Trường hợp RabbitMQ tạm thời mất kết nối

Dừng RabbitMQ:

```bash
docker compose stop rabbitmq
```

Tạo reservation mới bằng API. Outbox dispatcher không thể publish message; outbox event vẫn ở trạng thái `dispatched=False` và worker vẫn có cơ chế kết nối lại.

Khởi động lại RabbitMQ:

```bash
docker compose start rabbitmq
```

Dispatcher gửi lại các event chưa phân phối. Worker cũ hoặc mới xử lý các công việc trong queue.

### 6.3.9 Kiểm tra bằng test tự động

Chạy toàn bộ test:

```bash
python -m pip install -r requirements.txt
python -m pytest -q
```

Các test liên quan chương 6 bao gồm:

- worker giảm tồn kho khi còn bản;
- worker chuyển `Rejected` khi hết bản;
- xử lý lại không trừ tồn kho hai lần;
- lỗi tạm thời làm message requeue;
- dữ liệu hỏng hoặc reservation không tồn tại làm message bị NACK không requeue;
- chuyển trạng thái `Reserved -> Borrowed -> Returned` hợp lệ.

Để lặp lại kiểm thử Docker sau khi thay đổi, dùng:

```bash
docker compose down -v
docker compose up --build
```

Lệnh `down -v` xóa PostgreSQL volume; chỉ dùng khi muốn reset dữ liệu thử nghiệm.

## 6.4 So sánh REST/gRPC và hàng đợi

| Tiêu chí | REST/gRPC | RabbitMQ queue |
| --- | --- | --- |
| Kiểu liên hệ | Yêu cầu - phản hồi | Gửi message - xử lý sau |
| Liên kết thời gian | Chặt | Lỏng |
| Phản hồi cho client | Kết quả hoặc lỗi gần thời gian thực | Xác nhận đã tiếp nhận; kết quả đọc sau |
| Mất kết nối | Yêu cầu có thể thất bại | Broker có thể giữ message |
| Tác vụ nặng | Chặn hoặc làm worker pool đồng bộ | Đẩy vào queue và worker xử lý nền |
| Nỗ lực cạnh tranh | Cần thiết kế autoscaling và load balancer | Thêm consumer cạnh tranh cùng queue |
| Dữ liệu trả lại | Response trực tiếp | REST/Polling/WebSocket sau xử lý |

REST vẫn phù hợp để tạo và truy vấn reservation. Hàng đợi phù hợp để tách giai đoạn xử lý nặng hoặc không cần phản hồi ngay.

## 6.5 Bài tập thực hành

1. Giải thích khác biệt giữa `Pending`, `processing`, `Reserved` và `Rejected` trong luồng đặt mượn.
2. Thêm hai worker bằng Docker Compose và tạo 10 reservation cùng một lúc. Ghi lại worker nào nhận từng reservation.
3. Dừng worker trước khi gọi `basic_ack`, sau đó khởi động lại. Quan sát cơ chế at-least-once.
4. Gửi một JSON có `reservation_id` là chuỗi. Quan sát worker NACK message với `requeue=False`.
5. Dừng RabbitMQ 10 giây trong khi tạo reservation. Kiểm tra outbox event và trạng thái sau khi broker hồi phục.
6. Chứng minh xử lý lại cùng một reservation không giảm tồn kho hai lần.
7. Mở RabbitMQ Management và quan sát ready/unacked messages, consumer và prefetch.

## 6.6 Câu hỏi ôn tập

1. Temporal decoupling khác temporal coupling như thế nào?
2. Durable queue khác persistent message ra sao?
3. ACK và NACK phục vụ mục đích gì?
4. Vì sao `requeue=False` phù hợp cho dữ liệu hỏng?
5. Khi nào nên dùng `requeue=True`?
6. Giải thích cơ chế nhiều consumer cạnh tranh.
7. At-least-once có nghĩa là gì và điều kiện khiến message xử lý trùng?
8. Vì sao chỉ dùng ACK không đủ để xây dựng hệ thống tin cậy?
9. Transactional outbox giải quyết vấn đề gì?
10. Fanout exchange trong dự án được dùng để làm gì?
11. Vì sao hệ thống vẫn cần REST để truy vấn reservation dù đã có WebSocket?

## 6.7 Tóm tắt

Chương 6 xây dựng luồng xử lý bất đồng bộ bằng RabbitMQ:

- API tiếp nhận yêu cầu và trả `202 Accepted` với trạng thái `Pending`.
- Transactional outbox ghi công việc trong PostgreSQL để không mất yêu cầu khi broker tạm sập.
- Worker nhận công việc qua queue durable và xử lý kho tồn một cách idempotent.
- ACK/NACK xác định khi broker được phép xóa hoặc giao lại message.
- Fanout exchange truyền trạng thái đến API và WebSocket.
- Nhiều worker có thể chia tải; worker dừng đột ngột không làm kết quả mất vĩnh viễn nếu cơ chế broker ACK và outbox được thiết lập đúng.
