# HyperDrop — Web Chuyển Dữ Liệu Kiểu Send Anywhere Riêng Tư (100GB / Thư Mục • 0% Mất File)

Ứng dụng web truyền file & thư mục siêu tốc theo mã 6 số / link trực tiếp / QR Code — triển khai **100% MIỄN PHÍ 24/7** trên **Render (Free Tier — Python Native, không cần thẻ tín dụng, không cần Docker trả phí) + Cloudflare Worker + Cron Keep-Alive**.

## Tính năng nổi bật

1. **Truyền thẳng P2P 4 luồng song song (WebRTC DataChannel) + Read-Ahead**:
   - Đọc trực tiếp từng mảnh từ ổ cứng bằng `File.slice()` (không load vào RAM, gửi 100 GB không tốn RAM).
   - 4 luồng truyền song song + đọc trước giúp đạt tốc độ tối đa trên mạng LAN (50–120+ MB/s) và tối đa băng thông cáp quang trên Internet.
   - Khi mạng chặn P2P, tự động chuyển sang **Relay Không Lưu Đĩa (Zero-Disk Streaming Relay)** qua WebSocket với cửa sổ ~8 MB RAM, hoàn toàn phù hợp gói Render Free (512 MB RAM).
2. **100 GB / thư mục — Không cần nén ZIP (hoặc ZIP64 Streaming tùy ý)**:
   - **Lưu thẳng vào Thư mục** (`File System Access API` trên Chrome/Edge): Ghi từng file & cây thư mục con trực tiếp xuống ổ cứng.
   - **Đóng gói ZIP64 Streaming (Store mode = 0)**: Đóng gói trực tiếp ra `.zip` chuẩn ZIP64 (>4 GB/file, >100 GB/archive, giữ UTF-8 tiếng Việt, 0% tải CPU nén).
3. **Cam kết 0% mất file — Kể cả tệp 0 KB & thư mục rỗng**:
   - Mọi **thư mục rỗng** được tạo trước ở máy nhận.
   - Mọi **tệp 0 KB (0 byte)** có gói lệnh `ZERO_FILE_BATCH` tạo & xác nhận riêng.
   - Mọi tệp đều kiểm tra **đủ số byte + mã băm CRC32**, tự động gửi lại tối đa 3 lần nếu lỗi, và xuất **Biên bản kiểm tra (.json)**.

---

## Hướng dẫn Deploy 100% MIỄN PHÍ trên Render + Cloudflare Worker

### Bước 1: Đẩy code lên GitHub (miễn phí)
Tạo 1 repo GitHub (Public hoặc Private đều được), upload toàn bộ thư mục dự án `hyperdrop` (trừ `.venv/`) gồm:
- `app/`
- `static/`
- `requirements.txt`
- `render.yaml`

### Bước 2: Deploy miễn phí trên Render (`https://render.com`)
Đăng nhập Render bằng GitHub (không cần nhập thẻ tín dụng):

- **Cách A — Tự động bằng Blueprint (nhanh nhất, 1 click):**
  1. Bấm **New + → Blueprint**.
  2. Chọn repo GitHub chứa `hyperdrop` → bấm **Apply**.
  3. Render tự đọc `render.yaml`, tạo Web Service gói **Free** (Python 3.11) và build trong ~30–60 giây.

- **Cách B — Tạo thủ công Web Service:**
  1. Bấm **New + → Web Service** → chọn repo GitHub của bạn.
  2. Cấu hình:
     - **Runtime:** `Python 3`
     - **Build Command:** `pip install -r requirements.txt`
     - **Start Command:** `uvicorn app.main:app --host 0.0.0.0 --port $PORT --ws-max-size 16777216`
     - **Instance Type:** `Free` (`$0/month`)
  3. Bấm **Create Web Service**.
  4. Chờ trạng thái **Live**, copy URL dạng: `https://hyperdrop-transfer.onrender.com`

### Bước 3: Gắn URL Render vào Cloudflare Worker & KV (giữ thức 24/7 + link đẹp)
1. Vào **Cloudflare Dashboard → Storage & databases → Workers KV → `hyperdrop_url`** → bấm **Add entry**:
   - **Key:** `hyperdrop_url`
   - **Value:** `https://hyperdrop-transfer.onrender.com` *(URL Render của bạn, không có dấu `/` ở cuối)*
   - Bấm **Add entry**.
2. Vào Worker của bạn → dán code mới nhất từ `cloudflare_worker.js` → **Deploy**.
3. Vào **Settings → Bindings → Add → KV Namespace**:
   - **Variable name:** `hyperdrop`
   - **KV namespace:** chọn `hyperdrop_url` → **Save**.
4. **Giữ Render Free luôn thức 24/7 (không bị ngủ sau 15 phút):**
   - Vào Worker → **Settings → Trigger Events → Cron Triggers → Add Cron Trigger**
   - Nhập `*/10 * * * *` *(mỗi 10 phút ping `/api/health` 1 lần — Render Free tặng 750 giờ/tháng nên chạy 24/7 cả tháng hoàn toàn miễn phí!)*.
   - *(Hoặc dùng UptimeRobot miễn phí ping `https://<ten-app>.onrender.com/api/health` mỗi 5 phút).*

---

### Chạy trực tiếp trên máy tính (Mạng LAN siêu tốc)
Nháy đúp `start_local.bat` (hoặc chạy `.\start_local.ps1`), rồi mở `http://127.0.0.1:7860`.
