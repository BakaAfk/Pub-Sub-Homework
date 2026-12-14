# Bài tập Kiến trúc phần mềm: Publisher–Subscriber với RabbitMQ

Bài tập minh họa mẫu kiến trúc Publisher–Subscriber (Pub/Sub) bằng RabbitMQ và Python (pika) cho bài toán *Thông báo đăng ký môn học*.

---

## 1. Cài đặt và khởi chạy

### Bước 1: Chạy RabbitMQ bằng Docker
```bash
docker compose up -d
# Hoặc chạy trực tiếp:
# docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:4-management
```
- Giao diện quản trị RabbitMQ Web UI: `http://localhost:15672` (tài khoản `guest` / mật khẩu `guest`).

### Bước 2: Cài đặt thư viện Python
```bash
python3 -m venv .venv
source .venv/bin/activate.fish
pip install -r requirements.txt
```

### Bước 3: Chạy các chương trình (mỗi chương trình 1 cửa sổ terminal)
```bash
python3 email_service.py
python3 tuition_service.py
python3 schedule_service.py
python3 register_publisher.py
```

---

## 2. Trả lời câu hỏi

### Câu 1: Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

**Trả lời:**  
Có, cả 3 chương trình đều nhận được đầy đủ cùng một thông báo vì Đăng kí gửi bản tin vào exchange (course_registration), và mỗi subscriber khai báo một queue riêng (email_queue, tuition_queue, schedule_queue) được gắn (bind) vào exchange đó. RabbitMQ tự động sao chép bản tin từ exchange sang tất cả các queue đang bind.

<details>
<summary>Lệnh tái hiện</summary>

```bash
# Terminal 1–3:
python3 email_service.py
python3 tuition_service.py --reset
python3 schedule_service.py --reset

# Terminal 4:
python3 register_publisher.py --student 24020036 --course INT0036 --credits 3
```
</details>

![Câu 1 - Cả 3 service cùng nhận thông báo](images/q1.png)

---

### Câu 2: Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

**Trả lời:**  
Mỗi thông báo đăng ký môn chỉ đến duy nhất 1 trong 3 chương trình (không gửi cho cả 3). Khi gửi liên tiếp nhiều môn, các thông báo bị chia lần lượt cho từng chương trình (môn 1 vào Email, môn 2 vào Học phí, môn 3 vào TKB...).Nguyên nhân là do một queue trong RabbitMQ hoạt động theo mô hình Competing Consumers (chia tải theo cơ chế round-robin): mỗi message trong queue chỉ được giao và ack bởi một consumer duy nhất, chứ không sao chép cho tất cả consumer cùng đọc queue đó. Muốn nhiều service cùng nhận bản sao, mỗi service bắt buộc phải có queue riêng bind vào exchange.

<details>
<summary>Lệnh tái hiện</summary>

```bash
# Terminal 1–3 (cả 3 đọc chung queue "shared_queue"):
python3 email_service.py --queue shared_queue
python3 tuition_service.py --queue shared_queue --reset
python3 schedule_service.py --queue shared_queue --reset

# Terminal 4 (gửi 5 môn để thấy message bị chia rải rác):
python3 register_publisher.py --batch5
```
</details>

![Câu 2 - Cả 3 service đọc chung 1 queue](images/q2.png)

---

### Câu 3: Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

**Trả lời:**  
Nếu Học phí dùng queue tạm (`exclusive=True` / `auto_delete=True`) hoặc queue chưa từng được khai báo & bind trước khi tắt, thì khi tắt Học phí queue sẽ bị xóa khỏi RabbitMQ. 5 thông báo gửi lên exchange không có queue để chứa nên bị mất hoàn toàn.
- Cách sửa:
  1. Khai báo queue tên cố định (tuition_queue) với `durable=True`, `exclusive=False`, `auto_delete=False` và bind sẵn vào exchange.
  2. Exchange cũng khai báo `durable=True` và Publisher gửi message ở chế độ persistent (`delivery_mode=2`) để không mất kể cả khi broker khởi động lại.
  3. Dùng ack thủ công (`auto_ack=False` + basic_ack) để message chỉ bị xóa khỏi queue sau khi Học phí xử lý xong.
  
  Nhờ đó, khi Học phí tắt, 5 message vẫn nằm chờ trong tuition_queue. Khi bật lại, Học phí tự động nhận và tính tiền đủ cả 5 môn.

<details>
<summary>Lệnh tái hiện</summary>

```bash
# --- PHẦN 1: Minh họa bị mất khi dùng queue tạm (--ephemeral) ---
# 1. Chạy rồi Ctrl+C để tắt:
python3 tuition_service.py --ephemeral --reset
# 2. Gửi 5 môn khi Học phí đang tắt:
python3 register_publisher.py --batch5
# 3. Bật lại -> không nhận được môn nào:
python3 tuition_service.py --ephemeral

# --- PHẦN 2: Đã sửa với queue durable + persistent + manual ack ---
# 1. Chạy 1 lần để tạo và bind tuition_queue (durable), sau đó nhấn Ctrl+C để tắt:
python3 tuition_service.py --reset
# 2. Gửi 5 môn khi Học phí đang tắt (xem RabbitMQ Web UI thấy tuition_queue có Ready = 5):
python3 register_publisher.py --batch5
# 3. Bật lại Học phí -> nhận đủ cả 5 môn:
python3 tuition_service.py
```
</details>

![Câu 3a - Bị mất khi dùng queue tạm](images/q3_1.png)
![Câu 3b - Queue durable giữ đủ 5 message và Học phí nhận đủ khi bật lại](images/q3_2.png)

---

### Câu 4: Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

**Trả lời:**  
Không cần sửa bất kỳ dòng code nào của chương trình Đăng ký. 
Trong mẫu Publisher–Subscriber, bên gửi (Đăng ký) tách biệt hoàn toàn với bên nhận, bên gửi chỉ biết địa chỉ broker và tên exchange (course_registration). Chỉ cần viết thêm chương trình stats_service.py, khai báo một queue riêng (stats_queue) rồi bind vào đúng exchange course_registration là tự động nhận được mọi sự kiện đăng ký môn mới.

<details>
<summary>Lệnh tái hiện</summary>

```bash
# Chạy thêm service Thống kê sĩ số (không sửa và không cần khởi động lại Publisher):
python3 stats_service.py --reset

# Gửi đăng ký cho nhiều sinh viên khác nhau:
python3 register_publisher.py --student 24020036 --course INT0036 --credits 3
python3 register_publisher.py --student 24020136 --course INT0036 --credits 3
python3 register_publisher.py --student 24020136 --course INT0136 --credits 5
python3 register_publisher.py --student 24020036 --course INT1136 --credits 2
```
</details>

![Câu 4 - Thêm service Thống kê sĩ số không cần sửa Đăng ký](images/q4.png)

---

### Câu 5: Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

**Trả lời:**  
Một thông báo học phí có bị cộng 2 lần, vì RabbitMQ đảm bảo giao "ít nhất một lần" (at-least-once delivery); nếu subscriber chỉ đơn giản nhận message rồi cộng tiền thì bản tin trùng sẽ làm tăng gấp đôi học phí.
- Cách sửa: Tận dụng trường message_id duy nhất có sẵn trong mỗi thông báo. Service Học phí lưu danh sách các message_id đã xử lý (trong `data/tuition_state.json`, thực tế dùng CSDL có ràng buộc UNIQUE). Khi nhận thông báo mới, kiểm tra nếu message_id đã tồn tại thì bỏ qua không cộng tiền nữa, in cảnh báo trùng và vẫn gọi basic_ack để xóa bản tin khỏi queue. Nhờ vậy xử lý nhiều lần vẫn cho đúng một kết quả.

<details>
<summary>Lệnh tái hiện</summary>

```bash
# --- PHẦN 1: Trước khi sửa (--no-idempotent) -> bị cộng 2 lần ---
# Terminal 1:
python3 tuition_service.py --no-idempotent --reset
# Terminal 2:
python3 register_publisher.py --student 24020036 --course INT0036 --credits 3
python3 register_publisher.py --resend-last

# --- PHẦN 2: Sau khi sửa (mặc định bật idempotency) -> không cộng trùng ---
# Terminal 1:
python3 tuition_service.py --reset
# Terminal 2:
python3 register_publisher.py --student 24020036 --course INT0036 --credits 3
python3 register_publisher.py --resend-last
```
</details>

![Câu 5a - Trước khi sửa: học phí bị cộng 2 lần](images/q5_1.png)
![Câu 5b - Sau khi sửa: phát hiện trùng message_id và bỏ qua](images/q5_2.png)
