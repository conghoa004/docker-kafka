# Docker Apache Kafka Cluster (3-Node KRaft) & Kafka UI

Cấu hình Docker Compose triển khai cụm **Apache Kafka 4.4.0** gồm **3 node KRaft** (`broker,controller` — không ZooKeeper, đạt High Availability theo chuẩn production: chịu lỗi mất bất kỳ 1 node nào không mất dữ liệu khi `acks=all`) kèm **Kafbat Kafka UI `v1.5.1`**.

## Kiến trúc dịch vụ

| Service | Container | Image mặc định | Cổng Host (hiện tại) | Volume | Vai trò |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `kafka-1` | `kafka-1` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `0.0.0.0:9092` | `kafka_data_1` | Node `1` (`broker,controller`) |
| `kafka-2` | `kafka-2` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `0.0.0.0:9094` | `kafka_data_2` | Node `2` (`broker,controller`) |
| `kafka-3` | `kafka-3` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `0.0.0.0:9096` | `kafka_data_3` | Node `3` (`broker,controller`) |
| `kafka-ui` | `kafka-ui` | `kafbat/kafka-ui:${KAFKA_UI_VERSION:-v1.5.1}` | `127.0.0.1:8082` | — | Web UI kết nối cả 3 broker (`8082->8080`) |

- **Network**: `kafka_network` (`bridge`)
- **KRaft Quorum**: `1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093` (cùng `CLUSTER_ID`).
- **Dual listeners**:
  - `PLAINTEXT://kafka-X:29092`: giao tiếp nội bộ giữa các broker và `kafka-ui` trong `kafka_network`.
  - `CONTROLLER://kafka-X:9093`: giao tiếp nội bộ của KRaft controller quorum.
  - `PLAINTEXT_HOST://<IP_MAY_THAT>:<PORT>`: địa chỉ trả về cho client bên ngoài (máy host hoặc máy khác trong mạng LAN/VPN).
- **Chuẩn độ bền dữ liệu (production defaults)**:
  - `replication.factor = 3` (cho default topic, `__consumer_offsets`, `__transaction_state`, `__share_coordinator_state`).
  - `min.insync.replicas = 2`.
  - `unclean.leader.election.enable = false` (không chọn replica lạc hậu làm leader để tránh mất dữ liệu).
  - `auto.create.topics.enable = false` ở `docker-compose.yml` và `.env.example` (có thể bật `true` trong `.env` khi test nhanh).

## Cấu trúc thư mục

```text
docker-kafka/
├── .env.example        # Mẫu biến môi trường (commit lên Git)
├── .env                # Biến môi trường thực tế (đã ignore trong .gitignore)
├── .gitignore          # Loại trừ .env, .env.*, data/, *.log, __pycache__/, producer.py, consumer.py
├── docker-compose.yml  # Cụm 3 node Kafka KRaft + Kafka UI (dùng YAML anchor)
└── README.md           # Tài liệu hướng dẫn triển khai và vận hành
```

## Yêu cầu hệ thống

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Windows/macOS) hoặc Docker Engine + Docker Compose v2 (Linux).
- Khuyến nghị còn trống tối thiểu **2GB RAM** cho 3 node Kafka (`-Xms256m -Xmx512m` mỗi node) + Kafka UI.
- Các cổng `9092`, `9094`, `9096` và `8082` chưa bị tiến trình khác chiếm dụng.

---

## Hướng dẫn triển khai

### Bước 1: Tạo file cấu hình `.env`

**Windows (PowerShell):**
```powershell
Copy-Item .env.example .env
```

**Linux / macOS (Bash):**
```bash
cp .env.example .env
```

### Bước 2: Tạo `KAFKA_CLUSTER_ID` (chỉ cần làm 1 lần trước khi khởi tạo)

**PowerShell:**
```powershell
[Convert]::ToBase64String([Guid]::NewGuid().ToByteArray()).TrimEnd('=').Replace('+','-').Replace('/','_')
```

**Bash:**
```bash
docker run --rm apache/kafka:4.4.0 /opt/kafka/bin/kafka-storage.sh random-uuid
```

#### Bảng tham số môi trường

| Biến | Mặc định trong `docker-compose.yml` | Mô tả |
| :--- | :--- | :--- |
| `KAFKA_VERSION` | `4.4.0` | Tag phiên bản cố định của image chính thức `apache/kafka` |
| `KAFKA_CLUSTER_ID` | *(22 ký tự)* | Định danh chung của cụm KRaft (giữ cố định sau lần khởi tạo đầu) |
| `KAFKA_CLUSTER_NAME` | `local` | Tên cụm hiển thị trên Kafka UI |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Tắt tự tạo topic theo chuẩn production (`.env` có thể đặt `true` khi dev) |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `3000` | Độ trễ rebalance lần đầu cho consumer group ổn định |
| `KAFKA_HEAP_OPTS` | `-Xms256m -Xmx512m` | Giới hạn JVM heap cho mỗi node Kafka |
| `KAFKA_ADVERTISED_HOST` | `127.0.0.1` | Host/IP quảng bá trong `PLAINTEXT_HOST` cho client bên ngoài (đổi sang IP LAN/VPN khi máy khác truy cập) |
| `KAFKA_1_PORT` / `KAFKA_2_PORT` / `KAFKA_3_PORT` | `9092` / `9094` / `9096` | Cổng host ánh xạ tới 3 broker |
| `KAFKA_UI_VERSION` | `v1.5.1` | Tag phiên bản cố định của `kafbat/kafka-ui` |
| `KAFKA_UI_PORT` | `8082` | Cổng web Kafka UI trên `127.0.0.1` |
| `TZ` | `Asia/Ho_Chi_Minh` | Múi giờ container |

### Bước 3: Khởi chạy cụm Kafka 3 node

```bash
docker compose config --quiet
docker compose up -d
```

### Bước 4: Kiểm tra trạng thái cụm

```bash
docker compose ps
```

Cả 3 node `kafka-1`, `kafka-2`, `kafka-3` phải ở trạng thái `Up ... (healthy)` và `kafka-ui` ở trạng thái `Up`:

```text
NAME       IMAGE                    STATUS                    PORTS
kafka-1    apache/kafka:4.4.0       Up ... (healthy)          0.0.0.0:9092->9092/tcp
kafka-2    apache/kafka:4.4.0       Up ... (healthy)          0.0.0.0:9094->9092/tcp
kafka-3    apache/kafka:4.4.0       Up ... (healthy)          0.0.0.0:9096->9092/tcp
kafka-ui   kafbat/kafka-ui:v1.5.1   Up ...                    127.0.0.1:8082->8080/tcp
```

---

## Cho phép máy khác cùng mạng LAN / VPN truy cập

### Vì sao phải cấu hình `KAFKA_ADVERTISED_LISTENERS`?

Khi client (producer/consumer) kết nối tới một broker để lấy metadata cụm, **Kafka sẽ trả về địa chỉ khai báo ở `PLAINTEXT_HOST` trong `KAFKA_ADVERTISED_LISTENERS`**, rồi client kết nối lại trực tiếp tới địa chỉ đó để gửi/nhận message.

- Nếu vẫn để `PLAINTEXT_HOST://127.0.0.1:9092`, máy khác trong LAN sẽ kết nối tới `127.0.0.1` (**chính máy của nó**), dẫn tới lỗi không gửi/nhận được message hoặc timeout.
- Vì vậy, **bắt buộc đổi `127.0.0.1` trong `PLAINTEXT_HOST` thành IP máy thật** chạy Docker (mà các máy khác trong LAN/VPN có thể ping/kết nối tới).

> **Lưu ý:** **Giữ nguyên** phần `PLAINTEXT://kafka-1:29092`, `PLAINTEXT://kafka-2:29092`, `PLAINTEXT://kafka-3:29092` để các broker và `kafka-ui` vẫn giao tiếp nội bộ bình thường.

### Bước 1: Lấy IP máy thật (máy chạy Docker)

**Windows (PowerShell):**
```powershell
ipconfig
```
Tìm dòng `IPv4 Address` của card mạng LAN/Wi-Fi đang dùng (ví dụ `192.168.1.100`) — hoặc IP VPN nội bộ/Tailscale nếu kết nối qua VPN.

**Linux / macOS:**
```bash
hostname -I   # Linux
ipconfig getifaddr en0   # macOS (Wi-Fi)
```

### Bước 2: Đặt `KAFKA_ADVERTISED_HOST` trong `.env`

Trong [docker-compose.yml](docker-compose.yml), mục `ports` của 3 broker đã mở sẵn trên mọi interface (`0.0.0.0`) và `PLAINTEXT_HOST` đã đọc từ biến `KAFKA_ADVERTISED_HOST`. Bạn **chỉ cần sửa 1 dòng duy nhất trong `.env`** (không cần sửa `docker-compose.yml`):

```env
KAFKA_ADVERTISED_HOST=192.168.1.100
```

*(Thay `192.168.1.100` bằng IP máy thật của bạn; khi chỉ chạy cục bộ trên máy này thì để `KAFKA_ADVERTISED_HOST=127.0.0.1`.)*

### Bước 3: Áp dụng lại cấu hình (không mất dữ liệu)

```bash
docker compose up -d
```

Docker Compose sẽ chỉ tạo lại các container có thay đổi cấu hình và **giữ nguyên dữ liệu** trong `kafka_data_1/2/3` (không dùng cờ `-v`).

### Bước 4: Mở Firewall trên máy chạy Docker

Nếu máy khác báo timeout hoặc không kết nối được, hãy mở cổng TCP `9092`, `9094`, `9096` trên tường lửa.

**Windows (chạy PowerShell bằng quyền Administrator):**
```powershell
New-NetFirewallRule -DisplayName "Kafka Brokers (LAN)" -Direction Inbound -Protocol TCP -LocalPort 9092,9094,9096 -Action Allow
```

### Bước 5: Kết nối từ máy khác (và kiểm tra cổng)

- Từ máy khác trong cùng LAN, kiểm tra kết nối TCP tới 3 cổng:
  ```powershell
  Test-NetConnection <IP_MAY_THAT> -Port 9092
  Test-NetConnection <IP_MAY_THAT> -Port 9094
  Test-NetConnection <IP_MAY_THAT> -Port 9096
  ```
- Cập nhật `bootstrap_servers` trong producer/consumer (cả trên máy khác **lẫn trên máy host** để khớp với địa chỉ broker quảng bá):
  ```python
  bootstrap_servers=[
      "<IP_MAY_THAT>:9092",
      "<IP_MAY_THAT>:9094",
      "<IP_MAY_THAT>:9096",
  ]
  ```
- **Nếu muốn truy cập cả Kafka UI từ máy khác trong LAN**: trong `docker-compose.yml`, đổi `"127.0.0.1:${KAFKA_UI_PORT:-8082}:8080"` thành `"${KAFKA_UI_PORT:-8082}:8080"` và mở thêm cổng TCP `8082` trên Firewall.

> **Lưu ý bảo mật:** Listener `PLAINTEXT_HOST` hiện **chưa bật xác thực (SASL) hay mã hóa (TLS)**. Chỉ mở trong mạng LAN/VPN nội bộ tin cậy — không port-forward trực tiếp các cổng `9092/9094/9096` hoặc `8082` ra Internet công cộng.

---

## Thông tin kết nối

### 1. Bootstrap Servers cho ứng dụng

- **Chỉ chạy trên máy host (khi `PLAINTEXT_HOST` là `127.0.0.1`)**:
  ```text
  127.0.0.1:9092,127.0.0.1:9094,127.0.0.1:9096
  ```
- **Qua mạng LAN / VPN (khi `PLAINTEXT_HOST` là `<IP_MAY_THAT>`)**:
  ```text
  <IP_MAY_THAT>:9092,<IP_MAY_THAT>:9094,<IP_MAY_THAT>:9096
  ```
- **Từ container khác trong cùng `kafka_network`**:
  ```text
  kafka-1:29092,kafka-2:29092,kafka-3:29092
  ```
- **Cấu hình Producer khuyến nghị (không mất dữ liệu)**:
  - `acks=all`
  - `enable.idempotence=true`
  - Kết hợp với topic có `replication-factor=3` và `min.insync.replicas=2`.

### 2. Giao diện Kafbat Kafka UI

Truy cập `http://127.0.0.1:8082` — cụm `local` đã kết nối sẵn đủ 3 broker (`Brokers: 3`).

---

## Các lệnh vận hành thường dùng

### Kiểm tra KRaft Quorum (xem leader & voters)

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:29092 describe --status
```

### Tạo topic chuẩn HA (`RF=3`, `min.insync.replicas=2`)

> Nếu `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, bạn cần tạo topic tường minh trước khi gửi message:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --create \
  --topic employee-events \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --bootstrap-server kafka-1:29092,kafka-2:29092,kafka-3:29092
```

### Kiểm tra phân bổ partition & replica (ISR)

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --describe \
  --topic employee-events \
  --bootstrap-server kafka-1:29092,kafka-2:29092,kafka-3:29092
```

### Test chịu lỗi (High Availability)

```bash
# Dừng thử 1 broker (ví dụ kafka-2)
docker compose stop kafka-2

# Cụm vẫn bầu leader và gửi/nhận bình thường (vẫn còn 2/3 node trong ISR)
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:29092 describe --status

# Bật lại kafka-2 để đồng bộ lại dữ liệu
docker compose start kafka-2
```

### Dừng, khởi động lại & xóa dữ liệu

```bash
docker compose stop      # Dừng toàn bộ cụm (giữ dữ liệu)
docker compose start     # Khởi động lại cụm
docker compose down      # Gỡ container + network (giữ 3 volume dữ liệu)
docker compose logs -f   # Xem log toàn bộ cụm

# CẢNH BÁO: Xóa vĩnh viễn cả 3 volume kafka_data_1/2/3
docker compose down -v
```

---

## Lưu ý khi đưa lên môi trường Production thực tế

1. **Bảo mật**: bật **TLS/SSL** và **SASL** (`SASL_SSL` / `SCRAM-SHA-512` hoặc mTLS), kèm ACL; bảo vệ `kafka-ui` sau VPN/reverse proxy có xác thực.
2. **Tách vai trò node (với cụm lớn 6+ node)**: dùng 3 node **dedicated controller** và N node **dedicated broker** riêng biệt.
3. **Lưu trữ & JVM**: đặt mỗi broker trên máy/disk SSD riêng, cấu hình `KAFKA_HEAP_OPTS` lớn hơn (ví dụ 4–6GB RAM heap tùy tải) cùng `log.retention.hours` / `log.retention.bytes`.
4. **Giám sát**: xuất metrics JMX sang **Prometheus + Grafana** (consumer lag, under-replicated partitions, ISR shrink).
