1. Mô tả ngắn gọn ý đồ thiết kế quy trình 3 bước của bạn.
   Quy trình 3 bước tương tác liên tiếp được thiết kế dựa trên chu trình chuẩn hóa để phát triển một tính năng Enterprise: Lựa chọn hạ tầng (Architecture Choice) --> Thiết kế chịu lỗi (Resilience Design) --> Thực thi mã nguồn (Clean Code Execution).
   Bước 1 (Chọn Broker): Mục tiêu là giải quyết bài toán lựa chọn công nghệ. Việc đặt Kafka và RabbitMQ lên bàn cân giúp định hình rõ mô hình phân phối tin nhắn phù hợp cho SpeedyCart (Mô hình Log phân tán bền vững vs Mô hình Định tuyến linh hoạt).
   Bước 2 (Chống trùng lặp dữ liệu): Nhắm thẳng vào điểm yếu cốt lõi của hệ thống hướng sự kiện: Giao hàng ít nhất một lần (At-least-once delivery). Khi hệ thống xảy ra sự cố sập luồng consumer, việc trùng lặp event là không thể tránh khỏi. Sử dụng Redis làm Idempotency Key Store là giải pháp tối ưu cho bài toán tốc độ và độ chính xác.
   Bước 3 (Thực thi CoT): Chuyển hóa toàn bộ blueprint kiến trúc thành mã nguồn Java thực tế thông qua suy luận từng bước (CoT), bao gồm cả việc thiết lập hàng đợi lỗi (DLQ) để cô lập các tin nhắn lỗi mà không làm nghẽn hệ thống.

2. Nội dung của 3 Prompt tương ứng với các bước trên.
   Lượt Prompt 1: Bước 1 (Tư vấn và lựa chọn Broker)
   Bạn là một Chuyên gia Kiến trúc Hệ thống Phân tán (Distributed Systems Architect). Hệ thống E-commerce SpeedyCart của chúng tôi đang chuyển đổi sang kiến trúc hướng sự kiện (Event-Driven Architecture). Khi một đơn hàng hoàn tất, hệ thống sẽ phát ra một OrderCompletedEvent để kích hoạt đồng thời 3 hành động phụ: Gửi email xác nhận, Cộng điểm thành viên, và Thông báo nhà kho đóng gói.
   Hãy phân tích và tư vấn giúp tôi lựa chọn giữa hai giải pháp Message Broker: Apache Kafka và RabbitMQ để làm xương sống cho hệ thống phân phối sự kiện này.
   Trình bày ma trận so sánh chi tiết dạng Markdown Table dựa trên các tiêu chí: Hiệu năng (Throughput/Latency), Khả năng mở rộng (Horizontal Scalability), Độ tin cậy/Bền vững dữ liệu (Data Durability), và Mô hình phân phối tin nhắn (Pub/Sub vs Smart Routing).
   Đưa ra khuyến nghị cuối cùng: Dựa trên bối cảnh của SpeedyCart, chúng tôi nên chọn công nghệ nào? Tại sao?
   Lượt Prompt 2: Bước 2 (Phân tích kịch bản sập hệ thống - What-if)
   Tiếp tục bối cảnh hệ thống hướng sự kiện của SpeedyCart từ bước trước. Giả định một kịch bản thảm họa (What-if Scenario): "Dịch vụ gửi Email (Email Service) đột ngột bị sập nguồn/mất kết nối mạng liên tục trong vòng 3 tiếng đồng hồ, trong khi các dịch vụ khác như Cộng điểm và Nhà kho vẫn chạy bình thường."
   Hãy phân tích sâu sắc các khía cạnh kỹ thuật sau và đưa ra giải pháp kiến trúc:
   Tin nhắn sự kiện OrderCompletedEvent nằm trên Broker (Kafka/RabbitMQ) có bị mất không trong thời gian 3 tiếng đó? Giải thích cơ chế lưu trữ vùng đệm (buffering) của Broker.
   Khi Email Service phục hồi và hoạt động trở lại, một lượng lớn sự kiện dồn ứ sẽ được đẩy xuống cùng lúc. Làm thế nào để đảm bảo tính Idempotency (Tính nhất quán/Chống trùng lặp) - nghĩa là hệ thống chỉ gửi duy nhất 1 email cho mỗi đơn hàng, ngay cả khi Broker vô tình redeliver (gửi lặp) một event nhiều lần?
   Hãy thiết kế một giải pháp chi tiết sử dụng Redis làm Idempotency Key Store (sử dụng lệnh nguyên tử SETNX kết hợp TTL). Hãy mô tả luồng kiểm tra dữ liệu qua mã giả hoặc sơ đồ text.
   Lượt Prompt 3: Bước 3 (Thiết kế Prompt sinh mã nguồn CoT - Code Generation)
   Bạn là một Senior Backend Developer chuyên trách mảng Hệ thống phân tán và Spring Cloud. Dựa trên giải pháp kiến trúc chống trùng lặp đã thiết kế ở Bước 2, hãy tiến hành viết mã nguồn triển khai thực tế.
   Hãy sử dụng kỹ thuật suy luận từng bước (Chain-of-Thought) để viết một class Java Spring Boot Kafka Consumer có tên là OrderEventListener.
   Cấu trúc suy luận (CoT): Hãy trình bày tường minh các bước tư duy logic bằng tiếng Việt (Bước 1, Bước 2, Bước 3...) trước khi viết mã nguồn. Các bước phải thể hiện: Trích xuất Event, Kiểm tra tính trùng lặp qua Redis, Xử lý nghiệp vụ chính, và Thiết lập giải pháp bọc lỗi.
   Ràng buộc mã nguồn:
   Sử dụng @KafkaListener để lắng nghe topic order-completed-events.
   Sử dụng StringRedisTemplate để thực hiện kiểm tra Idempotency Key theo công thức: Key = idempotency:order:email:{eventId}. Nếu key đã tồn tại, bỏ qua event (log cảnh báo). Nếu chưa, set key với TTL là 24 giờ.
   Bọc khối lệnh gọi Email Service trong cơ chế xử lý lỗi. Nếu gặp lỗi kết nối với Mail Server, cấu hình cơ chế tự động thử lại (Retry) tối đa 3 lần. Nếu sau 3 lần vẫn lỗi, tin nhắn phải được tự động chuyển hướng sang một Dead Letter Queue (DLQ) hoặc Topic lỗi tên là order-completed-events-dlq để kỹ sư vận hành xử lý thủ công, tuyệt đối không làm chết luồng của Consumer.
   Sử dụng thư viện Lombok @Slf4j để log tường minh mọi trạng thái xử lý ở cấp độ INFO và ERROR. Code viết theo tiêu chuẩn Java 17+ và Spring Boot 3.x sạch sẽ.

3. Minh chứng thực tế
   - Phần so sánh các Broker ở Bước 1.
     Chào bạn, với tư cách là một Chuyên gia Kiến trúc Hệ thống Phân tán, tôi xin đưa ra bản phân tích chuyên sâu về hai giải pháp Message Broker hàng đầu hiện nay nhằm làm xương sống (Backbone) cho hệ thống kiến trúc hướng sự kiện (Event-Driven Architecture) của **SpeedyCart**.

---

## 1. Ma trận So sánh Kiến trúc (Broker Comparison Matrix)

Để hiểu rõ sự đánh đổi, chúng ta cần so sánh trực tiếp bản chất thiết kế nội tại của **Apache Kafka** và **RabbitMQ**:

| Tiêu chí                                      | Apache Kafka (Distributed Commit Log)                                                                                                                               | RabbitMQ (Smart Broker / Dumb Consumer)                                                                                                                               |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Bản chất cốt lõi (Core Architecture)**      | Hoạt động như một **nhật ký lưu trữ phân tán (Append-only Log)** ghi tuần tự xuống đĩa cứng. Tin nhắn không bị xóa sau khi đọc.                                     | Hoạt động dựa trên **hàng đợi tin nhắn (Message Queue)** truyền thống qua giao thức AMQP. Tin nhắn bị xóa ngay sau khi Consumer xác nhận (`ACK`).                     |
| **Hiệu năng (Throughput & Latency)**          | **Throughput cực đại (Hàng triệu msg/s)**. Latency ở mức mili-giây thấp (millisecond). Tối ưu nhờ cơ chế ghi tuần tự (Sequential I/O) và Zero-Copy OS bypass.       | **Throughput trung bình (Chục ngàn msg/s)**. Tuy nhiên, mang lại **Latency cực thấp (Microsecond)** do xử lý tin nhắn trực tiếp trong RAM.                            |
| **Khả năng mở rộng (Horizontal Scalability)** | **Xuất sắc**. Thiết kế bẩm sinh để mở rộng ngang bằng cách phân mảnh dữ liệu thành các **Partition** chia đều trên cụm máy chủ (Cluster).                           | **Hạn chế hơn**. Việc mở rộng cụm dựa trên cơ chế replication/mirroring giữa các queue, dễ gặp cổ chai về RAM và network đồng bộ.                                     |
| **Độ bền vững dữ liệu (Data Durability)**     | **Tuyệt đối**. Dữ liệu được lưu vết cố định trên đĩa cứng theo cấu hình thời gian (ví dụ: 7 ngày), cho phép Consumer đọc lại dữ liệu cũ khi cần (**Event Replay**). | **Khá tốt**. Hỗ trợ `Durable Queue` để ghi xuống đĩa, nhưng nếu cấu hình không chuẩn hoặc bộ nhớ RAM bị tràn, nguy cơ mất mát dữ liệu vẫn tồn tại.                    |
| **Mô hình định tuyến (Message Routing)**      | **Pub/Sub dựa trên Consumer Group**. Định tuyến đơn giản thông qua Topic. Logic xử lý thuộc về phía Consumer (Dumb Broker / Smart Consumer).                        | **Smart Routing linh hoạt**. Sở hữu các loại **Exchange** (Direct, Fanout, Topic, Headers) cho phép lọc và chuyển hướng tin nhắn vô cùng tinh vi trước khi vào Queue. |

---

## 2. Khuyến nghị giải pháp cho SpeedyCart

Đối với bối cảnh của **SpeedyCart**, khi một sự kiện trọng yếu như `OrderCompletedEvent` được phát ra và cần kích hoạt đồng thời nhiều hành động phụ của các microservices độc lập (Email, Loyalty, Warehouse), giải pháp tối ưu nhất là **Apache Kafka**.

### Tại sao lại chọn Apache Kafka cho SpeedyCart?

- **Độc lập tuyệt đối giữa các Consumer (Decoupling):**
  Kafka sử dụng cơ chế `Consumer Group` và quản lý con trỏ đọc (`Offset`) độc lập. Khi `OrderCompletedEvent` được đẩy vào Topic, cả 3 dịch vụ (Email, Loyalty, Warehouse) sẽ đồng thời kéo sự kiện về xử lý mà không tranh chấp dữ liệu của nhau.
- **Chống chịu thảm họa bằng Event Replay:**
  Nếu dịch vụ Email hoặc dịch vụ Nhà kho bị sập trong vài tiếng (như kịch bản mất điện, lỗi code), tin nhắn của SpeedyCart vẫn nằm nguyên vẹn trên Commit Log của Kafka. Khi các dịch vụ này sống lại, chúng chỉ cần đọc tiếp từ vị trí `Offset` cũ mà không làm ảnh hưởng đến dịch vụ Loyalty vẫn đang chạy. Chúng ta hoàn toàn có thể tái xử lý dữ liệu (Replay Events) nếu có sai sót logic xảy ra.
- **Khả năng chịu tải đỉnh (Flash Sale Resilience):**
  Vào các mùa cao điểm Flash Sale, lượng đơn hàng hoàn tất tăng đột biến. Khả năng nuốt Throughput cực lớn của Kafka đóng vai trò như một chiếc "đập thủy điện", hấp thụ toàn bộ áp lực tải từ luồng Checkout, lưu giữ an toàn trên đĩa cứng và cho phép các hệ thống phía sau tiêu thụ dần dần một cách ổn định, tránh thảm họa sập toàn bộ hệ sinh thái dịch vụ.

**Kết luận:** RabbitMQ rất mạnh cho các luồng xử lý tác vụ phức tạp đòi hỏi định tuyến tinh vi và phản hồi microsecond ngay lập tức (như chat hệ thống, notify real-time). Nhưng để làm **Trục xương sống dữ liệu sự kiện (Event Backbone)** bền vững, có tính mở rộng cao và an toàn cho chuỗi giá trị e-commerce của SpeedyCart, **Apache Kafka** là người chiến thắng tuyệt đối.

- Giải pháp thiết kế chống trùng lặp với Redis ở Bước 2.
  Chào bạn, đây là bản phân tích kiến trúc chịu lỗi và giải pháp kỹ thuật chi tiết xử lý kịch bản thảm họa sập dịch vụ Email trong vòng 3 tiếng trên hệ thống **SpeedyCart**.

---

## 1. Sự cố sập nguồn 3 tiếng: Tin nhắn trên Broker có bị mất không?

Câu trả lời ngắn gọn: **Hoàn toàn KHÔNG bị mất** (khi chúng ta đã chọn Apache Kafka làm xương sống theo khuyến nghị ở Bước 1).

### Cơ chế lưu trữ vùng đệm (Buffering) của Kafka:

- **Bản chất Append-only Log:** Khi một `OrderCompletedEvent` được publish, Kafka sẽ ghi tuần tự sự kiện đó xuống đĩa cứng vật lý trong các file phân đoạn (Log segments). Dữ liệu này được lưu trữ cố định dựa trên cấu hình thời gian (Retention Policy, mặc định là 7 ngày) chứ **không bị xóa đi** sau khi có consumer đọc thành công.
- **Cơ chế Quản lý Offset độc lập:** Hai dịch vụ Cộng điểm và Nhà kho vẫn hoạt động bình thường, họ sẽ liên tục đọc sự kiện và tiến hành cập nhật con trỏ đọc (`Offset`) của riêng họ lên Kafka Cluster. Ngược lại, nhóm Consumer của `Email Service` bị sập nên con trỏ `Offset` của nhóm này sẽ đứng yên tại vị trí trước khi chết.
- **Hành vi Buffering:** Trong suốt 3 tiếng sập nguồn, Kafka đóng vai trò là một **vùng đệm bền vững (Durable Buffer)**. Nó âm thầm tích lũy toàn bộ các sự kiện đơn hàng mới đổ về. Không có bất kỳ áp lực nào làm tràn bộ nhớ của Kafka vì dữ liệu được dồn xuống đĩa cứng, sẵn sàng chờ ngày dịch vụ Email sống lại để kéo tiếp.

---

## 2. Giải pháp đảm bảo tính Nhất quán (Idempotency) khi phục hồi

Khi `Email Service` hoạt động trở lại sau 3 tiếng, nó sẽ đối mặt với tình trạng dồn ứ tin nhắn (Message Backlog). Khi consumer kéo dữ liệu ồ ạt với tốc độ cao, kết hợp với cơ chế giao hàng **At-least-once (Ít nhất một lần)** của Kafka và luồng tự động thử lại (Retry) khi mạng chập chờn, việc một `eventId` bị đẩy xuống 2 hoặc nhiều lần là điều chắc chắn xảy ra.

Nếu không xử lý, khách hàng sẽ nhận được 2-3 email trùng lặp cho cùng một đơn hàng, gây trải nghiệm cực kỳ tệ. Để giải quyết, ta bắt buộc phải biến hành động gửi email thành một **Idempotent Operation (Thao tác có tính nhất quán)** bằng cách thiết lập một màng lọc kiểm tra trước khi gửi.

---

## 3. Thiết kế Idempotency Key Store với Redis

Chúng ta sử dụng cụm **Redis** làm kho lưu trữ biểu ghi trạng thái nhờ vào hiệu năng đọc/ghi siêu tốc trên RAM ($<1ms$) và đặc biệt là tính **nguyên tử (Atomic)** của tập lệnh.

### Cơ chế kỹ thuật cốt lõi:

- **Idempotency Key:** Cấu trúc key độc bản theo định dạng: `idempotency:order:email:{eventId}`
- **Lệnh nguyên tử `SETNX` (Set if Not Exists):** Lệnh này cho phép kiểm tra và ghi dữ liệu trong cùng một chu kỳ xử lý duy nhất (Atomic operation). Nếu key chưa tồn tại, Redis sẽ tạo key và trả về `1` (Thành công). Nếu key đã tồn tại, Redis từ chối ghi và trả về `0` (Thất bại).
- **TTL (Time To Live):** Thiết lập thời gian sống cho key (ví dụ: 24 giờ). Việc này giúp tự động giải phóng bộ nhớ RAM cho Redis, vì sau 24 giờ, rủi ro Kafka gửi lặp lại các tin nhắn cũ của ngày hôm trước gần như bằng không.

### Sơ đồ Luồng Kiểm tra Dữ liệu (Workflow Text Diagram)

```
[Kafka Broker]
      │
      ▼ (Đẩy dồn dập các Event tích lũy)
[Email Service Consumer]
      │
      ├──► Tạo Key = "idempotency:order:email:EVT_999"
      │
      ├──► Gọi lệnh nguyên tử lên Redis: SETNX Key "PROCESSING" EX 86400 (24h)
      │
      └──► [Redis Phản hồi kết quả trả về?]
                 │
                 ├──► Nếu kết quả = 0 (Key đã tồn tại)
                 │          │
                 │          └──► LOG WARN: "Sự kiện trùng lặp!" ──► [Bỏ qua, Bấm ACK với Kafka]
                 │
                 └──► Nếu kết quả = 1 (Ghi thành công - Lần đầu tiên xử lý)
                            │
                            ├──► 1. Gọi Mail Server bên thứ 3 gửi Email cho khách hàng.
                            │
                            ├──► 2. Cập nhật Value của Key trong Redis thành "COMPLETED".
                            │
                            └──► 3. Hoàn tất ──► [Bấm ACK với Kafka để tịnh tiến Offset]

```

### Mã giả thuật toán xử lý tại Consumer

```java
// Giả mã minh họa logic xử lý trong Consumer
function onMessageReceived(KafkaRecord record) {
    OrderCompletedEvent event = parseJson(record.value());
    String redisKey = "idempotency:order:email:" + event.getEventId();

    // Thực hiện SETNX với TTL 24 giờ (86400 giây) một cách nguyên tử
    boolean isFirstTime = redis.executeCommand("SET", redisKey, "PROCESSING", "NX", "EX", "86400");

    if (!isFirstTime) {
        log.warn("Màng lọc Redis chặn đứng event trùng lặp ID: " + event.getEventId());
        return; // Thoát luồng, không gửi mail, không ném lỗi (Kafka tự hiểu đã xử lý xong)
    }

    try {
        // Thực hiện nghiệp vụ chính
        emailGateway.sendHtmlEmail(event.getCustomerEmail(), "Đơn hàng hoàn tất #" + event.getOrderId());

        // Cập nhật trạng thái ròng
        redis.executeCommand("SET", redisKey, "COMPLETED", "EX", "86400");
        log.info("Gửi email thành công cho đơn hàng: " + event.getOrderId());

    } catch (MailServerException ex) {
        // Nếu lỗi Mail Server, xóa key để luồng Retry lần sau có thể vào lại
        redis.executeCommand("DEL", redisKey);
        throw ex; // Ném ra ngoài để kích hoạt cơ chế Retry/DLQ của Kafka
    }
}

```

Kiến trúc này đảm bảo rằng dù `Email Service` có bị oanh tạc bởi hàng vạn tin nhắn dồn ứ sau khi tỉnh dậy, hệ thống vẫn bình tĩnh lọc sạch các tin nhắn rác, bảo vệ Mail Server khỏi bị spam và đảm bảo khách hàng chỉ nhận đúng một thông báo duy nhất.

- Mã nguồn Java Kafka Consumer tối ưu tích hợp Redis và logic xử lý ngoại lệ hoàn chỉnh ở Bước 3.
  Chào bạn, với tư cách là một Senior Backend Developer chuyên trách mảng Hệ thống phân tán, tôi xin trình bày chuỗi suy luận logic cùng mã nguồn triển khai thực tế cho Kafka Consumer của hệ thống **SpeedyCart**, đảm bảo các tiêu chuẩn vận hành Enterprise.

---

## 1. Chuỗi suy luận từng bước (Chain-of-Thought)

Để hiện thực hóa bản thiết kế kiến trúc chịu lỗi và chống trùng lặp ở Bước 2, tôi triển khai tư duy logic qua 5 bước nghiêm ngặt sau:

- **Bước 1: Tiếp nhận dữ liệu cấu trúc và trích xuất Event (Ingestion & Parsing)**
- Sử dụng `@KafkaListener` để cắm đầu lọc vào topic `order-completed-events`. Dữ liệu thô truyền qua mạng dạng JSON String sẽ được phân tách (parse) bằng `ObjectMapper` sang đối tượng `OrderCompletedEvent` để lấy ra hai thông tin cốt lõi: `eventId` (để lọc trùng) và dữ liệu đơn hàng (để gửi email).

- **Bước 2: Thiết lập và Kiểm tra Màng lọc Trùng lặp (Idempotency Check via Redis)**
- Tạo chuỗi định danh độc bản `idempotency:order:email:{eventId}`.
- Gọi hàm nguyên tử `setIfAbsent(key, value, timeout)` của `StringRedisTemplate`. Bản chất hàm này thực thi lệnh `SETNX` kết hợp `EX` trong một chu kỳ đơn (Single atomic cycle) của Redis.
- Nếu hàm trả về `false` (Key đã tồn tại), điều đó có nghĩa sự kiện này đã được xử lý trước đó hoặc đang có một thread khác gánh. Hệ thống lập tức `return` sớm để hủy luồng, tránh gửi trùng email.

- **Bước 3: Thực thi nghiệp vụ lõi (Core Business Logic Processing)**
- Nếu vượt qua màng lọc Redis (hàm trả về `true`), hệ thống chính thức sở hữu quyền xử lý độc quyền sự kiện này trong vòng 24 giờ tới. Tiến hành gọi `EmailService` để build template và bắn request sang SMTP Server/Mail Server của đối tác.

- **Bước 4: Quản lý trạng thái cuối cùng (State Finalization)**
- Sau khi `EmailService` thực hiện lệnh gửi thư thành công không xảy ra lỗi, ta cập nhật giá trị của Key trong Redis từ trạng thái tạm thời `"PROCESSING"` sang trạng thái đóng ròng `"COMPLETED"` để ghi vết tường minh phục vụ debug hoặc đối soát hệ thống.

- **Bước 5: Thiết lập cơ chế bọc bẫy lỗi toàn diện (Resilience - Retry & Dead Letter Queue)**
- Do Mail Server bên thứ ba là tác vụ có tỷ lệ lỗi mạng cao, ta bọc Consumer bằng cấu trúc `@RetryableTopic` của Spring Kafka.
- Cấu hình `attempts = "3"` để hệ thống tự động thử lại tối đa 3 lần nếu phát hiện `MailException` hoặc `IOException`.
- Nếu sau 3 lần tái nạp đều thất bại, cơ chế sẽ tự động chuyển hướng (Route) payload rác đó xuống một Topic lỗi độc lập (Dead Letter Queue - DLQ) mang tên `order-completed-events-dlq` và kích hoạt hàm `@DltHandler` để ghi log cảnh báo hệ thống mà không làm nghẽn hay treo luồng xử lý chính.

---

## 2. Implementation: Mã nguồn Java Spring Boot 3.x Chuyên Nghiệp

### Định dạng Sự kiện đầu vào (Event DTO)

```java
package com.speedycart.dto;

import java.math.BigDecimal;

public record OrderCompletedEvent(
        String eventId,
        String orderId,
        String customerEmail,
        BigDecimal totalAmount
) {}

```

---

### Lớp Listener xử lý chính (`OrderEventListener.java`)

```java
package com.speedycart.listener;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.speedycart.dto.OrderCompletedEvent;
import com.speedycart.service.EmailService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;
    private final ObjectMapper objectMapper;

    private static final String IDEMPOTENCY_KEY_PREFIX = "idempotency:order:email:";
    private static final Duration REDIS_TTL = Duration.ofHours(24);

    /**
     * Lắng nghe sự kiện hoàn tất đơn hàng và xử lý gửi email chống trùng lặp.
     *
     * [Cơ chế Chịu lỗi]:
     * - Thử lại tối đa 3 lần (attempts = "3").
     * - Khoảng thời gian giãn cách tăng dần (Exponential Backoff): Lần 1: 2s, Lần 2: 4s.
     * - Chỉ retry khi gặp lỗi hệ thống ngoại vi (IOException hoặc MailException).
     * - Nếu thất bại hoàn toàn, đẩy vào topic DLQ: order-completed-events-dlq
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            retryTopicSuffix = "-retry",
            dltTopicSuffix = "-dlq",
            include = { IOException.class, org.springframework.mail.MailException.class }
    )
    @KafkaListener(
            topics = "order-completed-events",
            groupId = "email-service-group"
    )
    public void handleOrderCompletedEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        log.info(">>>> Nhận event từ Kafka - Partition: {}, Offset: {}", record.partition(), record.offset());

        // Bước 1: Trích xuất và phân tách dữ liệu Event từ JSON String
        OrderCompletedEvent event = objectMapper.readValue(record.value(), OrderCompletedEvent.class);
        String eventId = event.eventId();
        String orderId = event.orderId();

        // Bước 2: Khởi tạo Idempotency Key bảo vệ hệ thống
        String idempotencyKey = IDEMPOTENCY_KEY_PREFIX + eventId;

        // Thực hiện lệnh nguyên tử SETNX kèm TTL 24h trên bộ nhớ RAM Redis
        Boolean isFirstTimeAccused = redisTemplate.opsForValue()
                .setIfAbsent(idempotencyKey, "PROCESSING", REDIS_TTL);

        if (Boolean.FALSE.equals(isFirstTimeAccused)) {
            log.warn("[-] PHÁT HIỆN TRÙNG LẶP: Event ID [{}] đã tồn tại trong Key Store. Huỷ luồng gửi Mail để bảo vệ khách hàng.", eventId);
            return; // Thoát sớm, xác nhận hoàn tất (ACK) với Kafka mà không chạy lại nghiệp vụ
        }

        // Bước 3: Vượt qua màng lọc, tiến hành gọi dịch vụ gửi Email lõi
        try {
            log.info("[+] Đang tiến hành build và gửi email xác nhận cho Đơn hàng: #{} | Khách hàng: {}", orderId, event.customerEmail());

            emailService.sendConfirmationEmail(event.customerEmail(), orderId, event.totalAmount());

            // Bước 4: Cập nhật trạng thái ròng sang COMPLETED sau khi gửi mail thành công tuyệt đối
            redisTemplate.opsForValue().set(idempotencyKey, "COMPLETED", REDIS_TTL);
            log.info("[✓] Đã xử lý gửi email thành công cho Event ID: {} | Đơn hàng: #{}", eventId, orderId);

        } catch (Exception ex) {
            log.error("[x] LỖI THỰC THI: Gặp sự cố khi tương tác với Mail Server tại Event ID: {}. Tiến hành giải phóng chốt chặn Redis.", eventId);

            // Giải phóng khóa tạm thời để luồng Retry tiếp theo có cơ hội được lọt vào xử lý lại
            redisTemplate.delete(idempotencyKey);

            // Ném ngoại lệ ra ngoài để kích hoạt cơ chế @RetryableTopic của Spring Kafka
            throw ex;
        }
    }

    /**
     * Điểm tiếp nhận và cô lập các thông báo lỗi nghiêm trọng (Dead Letter Queue Handler).
     * Được kích hoạt tự động sau khi bản tin đã bị nuốt và lỗi cả 3 lần liên tiếp tại luồng chính.
     */
    @DltHandler
    public void processDeadLetterQueue(
            ConsumerRecord<String, String> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String currentTopic,
            @Header(KafkaHeaders.EXCEPTION_MESSAGE) String failureReason) {

        log.error("=================================================================================");
        log.error("[THẢM HỌA] TIN NHẮN BỊ ĐẨY XUỐNG HÀNG ĐỢI LỖI (DLQ)");
        log.error("Mã hàng đợi lỗi: {}", currentTopic);
        log.error("Lý do thất bại hoàn toàn: {}", failureReason);
        log.error("Payload lỗi cần điều tra thủ công: {}", record.value());
        log.error("=================================================================================");

        // Tại đây, bạn có thể triển khai code tích hợp gửi alert trực tiếp đến các công cụ giám sát
        // như Slack Webhook, Telegram Bot hoặc ghi log đặc thù vào file ElasticSearch để Ops xử lý.
    }
}

```

Mã nguồn này giúp **SpeedyCart** giải quyết triệt để bài toán xử lý bất đồng bộ diện rộng, biến một tác vụ không ổn định như gửi email qua network thành một luồng xử lý bền vững, có màng lọc tốc độ cao và tự cô lập khi thảm họa xảy ra.
