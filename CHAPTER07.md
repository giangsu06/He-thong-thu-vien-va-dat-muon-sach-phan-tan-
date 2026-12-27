# CHƯƠNG 7 - Hoàn thiện luồng hệ thống với kiến trúc hướng sự kiện và pub/sub

## Mục tiêu

Chương này hoàn thiện hệ thống thư viện bằng mô hình pub/sub:

- API ghi yêu cầu đặt mượn và outbox event `reservation.received`.
- Worker xử lý yêu cầu rồi phát `reservation.status_changed`.
- Notification subscriber lưu thông báo, gửi cập nhật qua WebSocket và xác nhận message sau cùng.
- Analytics subscriber nhận cùng event nhưng qua một queue riêng.
- RabbitMQ topic exchange định tuyến event theo routing key.

## Kiến trúc

```text
POST /reservations
  -> PostgreSQL + Outbox
  -> Outbox Dispatcher
       -> exchange library.events [reservation.received]
       -> reservation_requests queue

Worker
  -> exchange library.events [reservation.status_changed]
       |
       +-> library.notifications.reservation-status -> API/WebSocket
       |
       +-> library.analytics.reservation-events -> log Analytics
```

Mỗi subscriber có queue durable riêng. Notification queue chỉ bind `reservation.status_changed`; Analytics queue bind cả `reservation.received` và `reservation.status_changed`.

Trong mã nguồn:

- `app/config.py`: tên exchange, routing key và queue.
- `worker/consumer.py`: phát event sau khi worker xử lý.
- `app/realtime.py`: Notification subscriber, lưu file JSON và gửi WebSocket theo mã yêu cầu.
- `analytics/consumer.py`: subscriber ghi log cho Analytics.
- `docker-compose.yml`: chạy Analytics cùng toàn bộ hệ thống.

## 7.1 Routing event và pub/sub

Topic exchange phù hợp khi nhiều subscriber quan tâm các loại event khác nhau. Ví dụ binding của Analytics:

```python
channel.queue_bind(exchange="library.events",
                   queue="library.analytics.reservation-events",
                   routing_key="reservation.received")
channel.queue_bind(exchange="library.events",
                   queue="library.analytics.reservation-events",
                   routing_key="reservation.status_changed")
```

Mỗi event được sao chép tới mọi queue phù hợp. Trong mỗi queue, RabbitMQ chỉ giao một bản ghi cho một consumer trong một nhóm worker cạnh tranh.

## 7.2 Xác nhận xử lý

Notification subscriber lưu thông báo, sau đó mới đẩy WebSocket và cuối cùng ACK:

```python
notification_store.save(message)
loop.call_soon_threadsafe(reservation_status_hub.publish, message)
channel.basic_ack(delivery_tag=method.delivery_tag)
```

Không ACK trước khi xử lý. Nếu lưu file hoặc gửi cập nhật thất bại, NACK với `requeue=True` để retry. Với dữ liệu hỏng, dùng `requeue=False` để tránh vòng lặp vô hạn.

## Câu hỏi lý thuyết

### 6. Lợi ích khả năng mở rộng của EDA

EDA cho phép bổ sung behavior mà không thay đổi producer. Mỗi subscriber tạo queue và binding của riêng mình. Khi thêm phát hiện đạo văn:

- Submission.Api không cần gọi trực tiếp dịch vụ mới.
- Grading.Worker không cần gọi REST hoặc chờ kết quả.
- Khi worker hoàn tất chấm điểm, nó vẫn phát `submission.graded`.
- Dịch vụ đạo văn tạo queue riêng và bind routing key liên quan.

Trong dự án EduSubmit mẫu, nếu phát hiện đạo văn chạy độc lập sau nộp bài, cần thêm event `submission.received` hoặc `submission.submitted_for_review`; không bắt buộc sửa model REST hiện có. Nếu phát hiện đạo văn chỉ sau khi chấm điểm, worker có thể publish thêm `submission.plagiarism_check_requested` cho service phụ trách. Chỉ thêm binding hoặc consumer mới; không sửa luồng submit cũ.

### 7. Bốn mức phụ thuộc

| Mức | Bên gửi cần biết | Cần chạy đồng thời | Công nghệ |
| --- | --- | --- | --- |
| RPC trực tiếp | Địa chỉ, contract, operation của receiver | Có | REST/gRPC |
| RPC qua API gateway | Gateway và contract; ít phụ thuộc hơn receiver cụ thể | Có | REST/gRPC + gateway |
| Hàng đợi công việc | Tên queue và schema công việc | Không nhất thiết | RabbitMQ work queue |
| Pub/sub | Exchange, routing key và schema event | Không nhất thiết | RabbitMQ topic exchange, Kafka |

Giảm phụ thuộc không phải lúc nào cũng tốt hơn. Pub/sub làm tăng chi phí vận hành, khó truy vết và đòi hỏi thiết kế retry, duplicate, DLQ, ordering. Dùng mức thấp nhất đủ cho yêu cầu, không thấp hơn mức cần thiết.

### 8. Ba lợi ích và ba chi phí của EDA

**Lợi ích:**

1. Producer không cần biết danh sách consumer.
2. Subscriber có thể tạm dừng hoặc mở rộng độc lập.
3. Có bộ đệm thời gian và khả năng chịu tải biến động.

**Chi phí:**

1. Khả năng quan sát, truy vết và debug phức tạp hơn.
2. Cần xử lý retry, poison message, duplicate và out-of-order event.
3. Mô hình nhất quán cuối cùng thay thế phản hồi giao dịch đồng bộ.

Nguyên tắc chỉ đạo: giảm coupling chỉ đến mức tương ứng với tính chất bất đồng thời, độ tin cậy và khả năng mở rộng của tương tác; nếu client cần kết quả xác thực ngay, REST/gRPC có thể phù hợp hơn pub/sub.

### 9. Vì sao ACK sau publish

Worker phải publish `submission.graded` trước khi ACK job chấm. Nếu ACK trước rồi broker mất kết nối giữa publish và ACK, job đã bị xóa nhưng event có thể chưa được phát; hệ thống không còn job để xử lý lại.

Luồng hiện tại cũng chưa tránh hoàn toàn duplicate: nếu publish thành công nhưng ACK thất bại, worker có thể nhận lại job và publish lại event. Consumer phải idempotent và có `submissionId + eventType + version` để deduplicate.

### 10. Queue riêng trong pub/sub

Competing consumers cùng đọc một queue chỉ để chia công việc. Một message chỉ giao cho một consumer, nên Notification.Api đọc mất event thì Analytics không nhận được bản sao.

Trong pub/sub, RabbitMQ sao chép một event tới mọi queue có binding phù hợp. Notification và Analytics có queue riêng và bind cùng `submission.graded`; mỗi queue nhận một bản copy độc lập. Queue durable giữ event khi subscriber ngừng. Hệ thống có thể khởi động lại subscriber và tiêu thụ phần còn lại.

## Bài tập thực hành

### 1. Analytics.Api

Trong dự án hiện tại, chạy:

```bash
docker compose up --build
docker compose logs -f analytics
```

Analytics đã tạo `library.analytics.reservation-events`, bind cả `reservation.received` và `reservation.status_changed`, rồi ghi log event.

### 2. Mô phỏng subscriber ngừng hoạt động

```bash
docker compose stop api
# gửi reservation qua API không khả dụng nếu API dừng; có thể dùng cấu hình test khác
docker compose start api
```

Vì notification queue durable, event phát trong lúc API ngừng được RabbitMQ lưu trong queue. Khi API tái khởi động và bind lại queue, nó nhận các event còn tồn đọng. Sự kiện chỉ mất nếu queue không durable, message không persistent, hoặc queue bị xóa.

### 3. Ghi JSON và handling lỗi file

Notification subscriber ghi `app/notification_history.json`. Khi ghi thất bại:

- NACK `requeue=True` là hợp lý nếu lỗi tạm thời như lỗi I/O, disk đầy có thể tạm thời sau khi admin giải phóng dung lượng.
- Không nên retry liên tục không giới hạn nếu disk đầy hoặc lỗi vĩnh viễn. Cần backoff và DLQ.
- ACK trước khi ghi file là sai; event có thể bị mất.

### 4. So sánh pub/sub với REST trực tiếp

| Tiêu chí | Pub/sub | REST trực tiếp |
| --- | --- | --- |
| Thêm subscriber thứ ba | Tạo queue và binding; producer không đổi | Worker gọi thêm endpoint hoặc Notification.Api multicast |
| Notification tạm dừng | Event được lưu trong queue | Lỗi/lost call tùy retry |
| Phụ thuộc | Worker phụ thuộc exchange/schema | Worker phụ thuộc URL và contract mỗi receiver |
| Retry | Broker/consumer ACK, DLQ | Worker/Nhiều HTTP retry, circuit breaker |

## Câu hỏi thảo luận

### 1. Chuỗi phản ứng thất bại

Các chiến lược:

- **Dead letter queue:** giữ message poison hoặc event đã retry quá ngưỡng để kiểm tra và replay thủ công.
- **Retry with backoff:** xử lý lỗi tạm thời, tránh tải lại broker liên tục.
- **Saga:** điều phối từng bước và compensation nếu quy trình dài có nhiều dịch vụ.
- **Event sourcing:** lưu event đầy đủ để tái hiện/tái xây dựng trạng thái.

Cho bài chấm điểm tự động, kết hợp retry với backoff, durable queue, ACK/NACK và DLQ là phù hợp nhất ban đầu. Saga được thêm khi quy trình gồm nhiều bước nghiệp vụ có compensation; event sourcing chỉ cần nếu yêu cầu audit/replay toàn diện.

### 2. Broker đơn cho job và event bus

Một broker có thể đáp ứng mức hàng trăm nghìn sinh viên nếu fanout, queue và consumer được tách thích hợp, nhưng cần phân vùng tài nguyên và giám sát:

- Tách queue job xử lý và event bus bằng exchange/virtual host hoặc cluster chuyên biệt khi tải/mức ưu tiên khác nhau.
- Dùng RabbitMQ cho công việc định tuyến phức tạp, acknowledgment ngắn hạn, work queue.
- Dùng Kafka khi cần lưu event lâu dài, replay, partition scale, throughput và xử lý stream.
- **Message queue:** message thường được tiêu thụ và loại bỏ sau ACK.
- **Event stream:** log event có offset; nhiều consumer có thể đọc lại cùng lịch sử.

### 3. Đánh giá ranh giới giao tiếp

| Ranh giới | MEP hiện tại | Đánh giá |
| --- | --- | --- |
| Client–API | REST/WebSocket | Phù hợp: REST cho command, WebSocket cho notification |
| API–worker | Queue công việc + outbox | Phù hợp: tách thời gian, chống mất job |
| Worker–Notification/Analytics | Topic pub/sub | Phù hợp: producer không biết subscriber |
| Notification–client | WebSocket theo mã reservation | Phù hợp: push real-time, REST vẫn là nguồn sự thật |

Không nên đổi queue thành RPC. Cần thêm correlation ID, schema/version cho event, retry/DLQ và metrics. Nếu yêu cầu replay lịch sử dài hoặc analytics nặng, Kafka có thể thay thế hoặc bổ sung cho topic exchange.
