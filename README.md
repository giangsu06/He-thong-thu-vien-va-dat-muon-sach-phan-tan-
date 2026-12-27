# He thong thu vien va dat muon sach phan tan

Du an mau theo De tai 20, gom REST API (FastAPI), PostgreSQL, RabbitMQ va worker xu ly yeu cau dat muon bat dong bo. WebSocket gui cap nhat trang thai dat muon theo thoi gian thuc; RabbitMQ fanout exchange chuyen su kien tu worker sang API.

## Chay toan bo bang Docker

Can cai Docker Desktop va bat Docker Engine. Tai thu muc du an, chay:

```bash
docker compose up --build
```

API: <http://localhost:8000>  
Swagger UI: <http://localhost:8000/docs>  
RabbitMQ Management: <http://localhost:15672> (tai khoan `library`, mat khau `library`)

Giao dien thu vien: <http://localhost:8000/>

Du lieu thu nghiem duoc tao khi API khoi dong: hai nguoi dung (ID 1, 2) va ba dau sach (ID 1-3). API va worker dung chung PostgreSQL. Yeu cau dat muon duoc ghi cung outbox trong mot giao dich, sau do worker day vao RabbitMQ va cap nhat trang thai.

## Chuc nang

- Tim danh sach sach theo ten, tac gia, ISBN; xem chi tiet va so ban con.
- Tao sach va nguoi dung.
- Gui yeu cau dat muon; trang thai ban dau la `Pending`.
- Worker kiem tra ton kho, giam so ban con va chuyen sang `Reserved`, hoac chuyen sang `Rejected` neu het sach.
- Theo doi thay doi trang thai qua WebSocket tai `/ws/reservations/{reservation_id}`; khi ket noi, client nhan trang thai hien tai, sau do nhan cac cap nhat `Reserved`, `Rejected`, `Borrowed` va `Returned`.
- Message loi du lieu bi loai bo; loi xu ly tam thoi duoc dua lai vao queue de thu lai, tranh mat yeu cau.
- Tra cuu trang thai yeu cau va danh sach yeu cau cua mot nguoi dung.
- Chuyen `Reserved` sang `Borrowed`; chuyen `Borrowed` sang `Returned` va cong lai ton kho.
- Outbox giup khong that lac yeu cau neu RabbitMQ tam thoi mat ket noi; xu ly message co tinh idempotent.

Trang thai hop le: `Pending`, `Reserved`, `Rejected`, `Borrowed`, `Returned`.

## API chinh

| Method | Endpoint | Mo ta |
| --- | --- | --- |
| GET | `/books?q=clean` | Tim sach |
| GET | `/books/{id}` | Chi tiet sach va ton kho |
| GET | `/books/{id}/availability` | Kiem tra kha dung |
| POST | `/books` | Them sach |
| POST | `/users` | Tao nguoi dung |
| POST | `/reservations` | Gui yeu cau dat muon (202 Accepted) |
| GET | `/reservations/{id}` | Xem trang thai yeu cau |
| GET | `/users/{userId}/reservations` | Danh sach yeu cau cua nguoi dung |
| POST | `/reservations/{id}/borrow` | Xac nhan da muon |
| POST | `/reservations/{id}/return` | Xac nhan da tra |

## Thu nhanh

Tao yeu cau dat sach dau tien cho nguoi dung dau tien:

```bash
curl -X POST http://localhost:8000/reservations \
  -H "Content-Type: application/json" \
  -d '{"user_id":1,"book_id":1}'
```

Phan hoi tra ve ma yeu cau va trang thai `Pending`. Worker xu ly bat dong bo; goi `GET /reservations/{id}` de xem ket qua. Khi da `Reserved`, co the goi endpoint `/borrow`, sau do `/return`.

## Theo doi trang thai bang WebSocket

Sau khi tao yeu cau dat muon, ket noi WebSocket theo ma yeu cau:

```javascript
const reservationId = 1;
const socket = new WebSocket(`ws://localhost:8000/ws/reservations/${reservationId}`);

socket.onmessage = (event) => {
  const update = JSON.parse(event.data);
  console.log(`${update.reservation_id}: ${update.status} at ${update.updated_at}`);
};
```

Thong diep dau tien la trang thai hien tai. Cac cap nhat sau duoc worker phat qua RabbitMQ va API chuyen tiep toi cac client dang theo doi. WebSocket la kenh thong bao tam thoi; dung REST `GET /reservations/{id}` de doc lai trang thai neu client bi mat ket noi.

## Chay test nghiep vu

```bash
python -m pip install -r requirements.txt
python -m pytest -q
```

Test bao phu dat thanh cong, het ton, chuyen trang thai, du lieu can du va xu ly message lap lai.

## Tieu chi nghiep vu da dam bao

- Khong cho muon khi sach het ban.
- Xu ly trung message khong giam ton kho hai lan.
- Chi cho phep chuyen `Reserved` sang `Borrowed` va `Borrowed` sang `Returned`.
- Tra sach tu dong tang lai so ban kha dung.
- Khong them sach hoac nguoi dung khi ISBN/email da ton tai.
- Xac thuc gia tri dau vao sach va nguoi dung.
- Email nguoi dung phai dung dinh dang; ten, ten sach, tac gia va ISBN khong duoc de trong hoac chi gom khoang trang.

Docker Compose la cach chay day du ca PostgreSQL va RabbitMQ.

## Tai lieu chuong 6

Noi dung ly thuyet va huong dan thuc hanh tuy day du cua chuong 6 duoc viet tai [CHAPTER06.md](./CHAPTER06.md).

## Tai lieu chuong 7

Chuong 7 mo rong chuong 6 voi topic exchange, pub/sub va hai subscriber rieng biet:

- `library.notifications.reservation-status`: luu thong bao, day WebSocket va ACK sau khi xu ly.
- `library.analytics.reservation-events`: ghi log ca hai su kien `reservation.received` va `reservation.status_changed`.

Noi dung ly thuyet, bai tap va bai thuc hanh duoc viet tai [CHAPTER07.md](./CHAPTER07.md).