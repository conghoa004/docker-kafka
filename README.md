# Docker Apache Kafka Cluster (3-Node KRaft) & Kafka UI

Cấu hình Docker Compose triển khai cụm **Apache Kafka 4.4.0** gồm **3 node KRaft** (`broker,controller` — không ZooKeeper, đạt High Availability theo chuẩn production: chịu lỗi mất bất kỳ 1 node nào không mất dữ liệu khi `acks=all`) kèm **Kafbat Kafka UI `v1.5.1`**.

## Kiến trúc dịch vụ

| Service | Container | Image mặc định | Cổng Host (Localhost) | Volume | Vai trò |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `kafka-1` | `kafka-1` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `127.0.0.1:9092` | `kafka_data_1` | Node `1` (`broker,controller`) |
| `kafka-2` | `kafka-2` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `127.0.0.1:9094` | `kafka_data_2` | Node `2` (`broker,controller`) |
| `kafka-3` | `kafka-3` | `apache/kafka:${KAFKA_VERSION:-4.4.0}` | `127.0.0.1:9096` | `kafka_data_3` | Node `3` (`broker,controller`) |
| `kafka-ui` | `kafka-ui` | `kafbat/kafka-ui:${KAFKA_UI_VERSION:-v1.5.1}` | `127.0.0.1:8082` | — | Web UI kết nối cả 3 broker (`8082->8080`) |

- **Network**: `kafka_network` (`bridge`)
- **KRaft Quorum**: `1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093` (cùng `CLUSTER_ID`).
- **Chuẩn độ bền dữ liệu (production defaults)**:
  - `replication.factor = 3` (cho default topic, `__consumer_offsets`, `__transaction_state`, `__share_coordinator_state`).
  - `min.insync.replicas = 2`.
  - `unclean.leader.election.enable = false` (không chọn replica lạc hậu làm leader để tránh mất dữ liệu).
  - `auto.create.topics.enable = false` (tạo topic tường minh thay vì tự tạo ngầm).
  - Các cổng host chỉ bind về `127.0.0.1` để đảm bảo an toàn khi chạy cục bộ.

## Cấu trúc thư mục

```text
docker-kafka/
├── .env.example        # Mẫu biến môi trường (commit lên Git)
├── .env                # Biến môi trường thực tế (đã ignore trong .gitignore)
├── .gitignore          # Loại trừ .env, .env.*, data/, *.log, __pycache__/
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
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Tắt tự tạo topic theo chuẩn production |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `3000` | Độ trễ rebalance lần đầu cho consumer group ổn định |
| `KAFKA_HEAP_OPTS` | `-Xms256m -Xmx512m` | Giới hạn JVM heap cho mỗi node Kafka |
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

Tất cả 3 node `kafka-1`, `kafka-2`, `kafka-3` phải ở trạng thái `Up ... (healthy)` và `kafka-ui` ở trạng thái `Up`:

```text
NAME       IMAGE                    STATUS                    PORTS
kafka-1    apache/kafka:4.4.0       Up ... (healthy)          127.0.0.1:9092->9092/tcp
kafka-2    apache/kafka:4.4.0       Up ... (healthy)          127.0.0.1:9094->9092/tcp
kafka-3    apache/kafka:4.4.0       Up ... (healthy)          127.0.0.1:9096->9092/tcp
kafka-ui   kafbat/kafka-ui:v1.5.1   Up ...                    127.0.0.1:8082->8080/tcp
```

---

## Thông tin kết nối

### 1. Bootstrap Servers cho ứng dụng

- **Từ máy host**:
  ```text
  127.0.0.1:9092,127.0.0.1:9094,127.0.0.1:9096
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

> Do `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, bạn cần tạo topic tường minh trước khi gửi message:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --create \
  --topic orders.events \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --bootstrap-server kafka-1:29092,kafka-2:29092,kafka-3:29092
```

### Kiểm tra phân bổ partition & replica (ISR)

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --describe \
  --topic orders.events \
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

Cấu hình này áp dụng đúng **kiến trúc KRaft 3-node, RF=3, min.insync.replicas=2, tắt auto-create topic và unclean leader election**. Khi triển khai lên server production thực tế (multi-host / Kubernetes), cần bổ sung thêm:
1. **Bảo mật**: bật **TLS/SSL** và **SASL** (`SASL_SSL` / `SCRAM-SHA-512` hoặc mTLS), kèm ACL; bảo vệ `kafka-ui` sau VPN/reverse proxy có xác thực.
2. **Tách vai trò node (với cụm lớn 6+ node)**: dùng 3 node **dedicated controller** và N node **dedicated broker** riêng biệt.
3. **Lưu trữ & JVM**: đặt mỗi broker trên máy/disk SSD riêng, tách `KAFKA_HEAP_OPTS` lớn hơn (ví dụ 4–6GB RAM heap tùy tải) và cấu hình `log.retention.hours` / `log.retention.bytes`.
4. **Giám sát**: xuất metrics JMX sang **Prometheus + Grafana** (consumer lag, under-replicated partitions, ISR shrink).
