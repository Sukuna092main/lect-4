# Lecture 04 – Distributed Leader Election Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 4 (Lecture 04 – Processes and Coordination)
- **Nhóm bài tập:** Group 2 – Midterm Exam Labs
- **Tên bài tập:** Distributed Leader Election Simulator
- **Ngôn ngữ / Stack:** Python 3 (Multi-threaded UDP Sockets, thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** 5 socket processes (`P1..P5`) implementing Bully or Ring election with coordinator crash injection (`P5` terminated).
- **Sản phẩm bàn giao (Deliverables):** Executable simulator code, console election trace log, 2-page architectural design report.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **Election Protocol Logic (40%):** Correct Bully Algorithm or Ring Election message state machine.
  - **Automated Failure Detection (30%):** Timeout detection upon coordinator `P5` crash and automatic re-election of `P4`.
  - **Execution Trace Output (20%):** Clear console trace showing `ELECTION`, `OK`, and `COORDINATOR` messages.
  - **Design Report (10%):** 2-page architectural design report covering message complexity and edge cases.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Chạy mô phỏng bầu chọn Bully (tự động tiêm lỗi ngắt `P5` và kiểm chứng bầu `P4`):**
   ```bash
   python lect4/bully_election.py
   ```

---

## Ảnh chụp màn hình kết quả chạy chương trình

![Kết quả chạy chương trình Lecture 04](screenshots/demo.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Môn học:** Các Hệ Thống Phân Tán (Distributed Systems — INT1405)  
**Tài liệu tham khảo:** `Lect04_processes_and_coordination.pdf` (Slides 25–29, 35–39 — Tanenbaum & van Steen, Chapters 3 & 6)

---

## 1. Mục tiêu

Thiết kế và cài đặt bộ mô phỏng đa luồng **Distributed Leader Election** nhằm minh họa cơ chế tự động phát hiện lỗi và bầu chọn lại nút điều phối (*Coordinator*) trong hệ thống phân tán khi nút lãnh đạo hiện tại bị sự cố:

- **Kiến trúc đa luồng qua Socket:** Khởi tạo 5 tiến trình độc lập ($P_1 \dots P_5$, mỗi tiến trình chạy trên một luồng riêng với socket UDP cục bộ trên `127.0.0.1`).
- **Giao thức Bully Election:** Cài đặt đầy đủ quy trình trao đổi thông điệp `HEARTBEAT`, `ELECTION`, `OK` và `COORDINATOR` dựa trên thứ tự ưu tiên định danh nút ($P_5 > P_4 > P_3 > P_2 > P_1$).
- **Tiêm lỗi & Kiểm chứng tự động (Fault Injection):** Ngắt đột ngột nút lãnh đạo đang hoạt động ($P_5$), kiểm chứng các nút còn lại tự phát hiện timeout và bầu chọn chính xác nút sống sót có ID cao nhất là $P_4$.

---

## 2. Kiến trúc cài đặt & Thiết kế giao thức

### Thành phần hệ thống

| Thành phần | File | Vai trò |
| :--- | :--- | :--- |
| Simulator & Protocol | `bully_election.py` | Lớp `BullyNode(threading.Thread)` mô phỏng từng nút mạng; hàm `run_simulation()` cấp phát 5 UDP socket trên cổng ephemeral (`0`), khởi chạy cụm nút, tiêm lỗi ngắt $P_5$ sau `0.8s` và xác minh cụm hội tụ về $P_4$. |
| Báo cáo kiến trúc | `README.md` | Tài liệu mô tả thiết kế giao thức, kết quả trace thực nghiệm, phân tích độ phức tạp và trả lời câu hỏi ôn tập. |

### Thiết kế giao thức thông điệp (JSON over UDP)

Mỗi gói tin trao đổi giữa các socket có định dạng JSON `{"type": <MSG_TYPE>, "sender": <PID>}` với 4 loại thông điệp:

1. **`HEARTBEAT`:** Nút `leader_id` hiện tại phát định kỳ mỗi `HEARTBEAT_INTERVAL = 0.25s` tới toàn bộ các nút còn lại để khẳng định trạng thái hoạt động.
2. **`ELECTION`:** Khi một nút phát hiện mất nhịp tim quá ngưỡng `hb_timeout`, nút chuyển sang trạng thái bầu cử (`in_election = True`) và gửi `ELECTION` tới tất cả nút có ID cao hơn (`p > pid`).
3. **`OK`:** Nút có ID cao hơn khi nhận được `ELECTION` lập tức phản hồi `OK` để đẩy nút cấp thấp lùi lại (`got_ok = True`), đồng thời tự kích hoạt vòng bầu cử lên các nút cao hơn nữa.
4. **`COORDINATOR`:** Nút không nhận được bất kỳ phản hồi `OK` nào sau `ELECTION_TIMEOUT = 0.45s` sẽ tự phong làm lãnh đạo mới, phát `COORDINATOR` tới toàn bộ các nút có ID thấp hơn và bắt đầu gửi `HEARTBEAT`.

### Cơ chế phát hiện lỗi & Xử lý bất đồng bộ

- **Staggered Heartbeat Timeouts:** Các nút dùng ngưỡng timeout lệch nhau (`P2: 0.75s`, `P3: 1.50s`, `P1: 1.80s`, `P4: 2.00s`). Nhờ vậy, $P_2$ phát hiện $P_5$ mất kết nối sớm nhất và khởi xướng chuỗi leo thang $P_2 \to P_3 \to P_4$, trong khi $P_4$ kịp hoàn tất bầu cử sau `0.45s` trước khi $P_1$ hay $P_3$ kích hoạt bầu cử dư thừa.
- **Fallback chống treo nút cao hơn:** Nếu một nút đã nhận `OK` nhưng nút cấp cao kia lại sập trước khi kịp phát `COORDINATOR`, nút đang chờ sẽ hết hạn `COORDINATOR_WAIT_TIMEOUT = 1.0s` và tự khởi động lại bầu cử.
- **Xử lý đặc thù Windows Socket:** Trên Windows, việc gửi UDP tới cổng localhost của tiến trình $P_5$ đã đóng sẽ làm hệ điều hành trả về gói ICMP Port Unreachable và ném ngoại lệ `ConnectionResetError` (`WSAECONNRESET 10054`) tại `recvfrom()` tiếp theo. Vòng lặp nhận của `BullyNode` bắt và bỏ qua `ConnectionResetError` cùng `socket.timeout` để các nút sống sót tiếp tục hoạt động bình thường.

---

## 3. Kết quả thực nghiệm & Execution Trace

Kết quả chạy thực tế lệnh `python bully_election.py` (mã thoát `0` qua 2 lần chạy kiểm chứng độc lập):

```text
[SYSTEM] Cluster started (P1..P5). Active Leader: P5.
[SYSTEM] Active Leader P5 terminated.
[P2] Timeout detected! Initiating Election...
[P2] Send ELECTION -> P3, P4, P5
[P3] Recv ELECTION from P2 -> Reply OK
[P4] Recv ELECTION from P2 -> Reply OK
[P3] Send ELECTION -> P4, P5
[P4] Send ELECTION -> P5
[P2] Recv OK from P3 -> Stepping back
[P4] Recv ELECTION from P3 -> Reply OK
[P3] Recv OK from P4 -> Stepping back
[P4] Timeout waiting for P5 -> NEW LEADER!
[P4] Broadcast COORDINATOR victory to P1, P2, P3
[P1] Recv COORDINATOR -> New leader is P4
[P3] Recv COORDINATOR -> New leader is P4
[P2] Recv COORDINATOR -> New leader is P4
[SYSTEM] Verification PASSED: All surviving nodes (P1..P4) elected P4 as leader.
```

### Tóm tắt diễn biến theo từng pha

| Pha | Tác nhân | Hành động quan sát được |
| :--- | :--- | :--- |
| **1. Tiêm lỗi** | `[SYSTEM]` | Ngắt luồng và đóng socket của lãnh đạo hiện tại $P_5$. |
| **2. Phát hiện & Khởi xướng** | `P2` | Hết `0.75s` không nhận `HEARTBEAT`, gửi `ELECTION` tới $P_3, P_4, P_5$. |
| **3. Phản hồi & Leo thang** | `P3`, `P4` | $P_3$ và $P_4$ cùng trả `OK` về $P_2$ và gửi `ELECTION` lên các ID cao hơn; $P_4$ cũng trả `OK` cho $P_3$, khiến $P_2$ và $P_3$ lùi bước. |
| **4. Thắng cử & Thông báo** | `P4` | $P_4$ chờ $P_5$ hết `0.45s` không có phản hồi, tự xác lập làm `NEW LEADER` và phát `COORDINATOR` tới $P_1, P_2, P_3$. |
| **5. Hội tụ** | `P1..P4` | Toàn bộ các nút sống sót cập nhật `leader_id = 4` và nhận nhịp tim mới từ $P_4$. |

---

## 4. Phân tích độ phức tạp & So sánh Bully vs. Ring

| Tiêu chí | Bully Algorithm | Ring Election Protocol |
| :--- | :--- | :--- |
| **Trường hợp tốt nhất (Best Case)** | $O(N)$ thông điệp (khi nút cao thứ hai $P_{N-1}$ phát hiện lỗi trước, chỉ cần gửi `ELECTION` lên $P_N$ và phát `COORDINATOR` cho $N-2$ nút). | Luôn cố định **$2N$ thông điệp** ($N$ bước gom danh sách ID quanh vòng + $N$ bước truyền `COORDINATOR`). |
| **Trường hợp xấu nhất (Worst Case)** | **$O(N^2)$ thông điệp** (khi nút nhỏ nhất $P_1$ phát hiện lỗi trước, kích hoạt dây chuyền bầu cử ở mọi nút có ID lớn hơn). | Vẫn tuyến tính $O(N)$ ngay cả khi nhiều nút khởi xướng bầu cử đồng thời. |
| **Độ trễ hội tụ (Latency)** | Thấp hơn — các thông điệp gửi song song trực tiếp tới nút đích. | Cao hơn — thông điệp đi tuần tự qua từng chặng (*hop*) trên vòng logic. |

---

## 5. Trả lời câu hỏi ôn tập (Slide 35)

1. **Tại sao Live VM Migration cần Strong Mobility, trong khi JavaScript trên trình duyệt chỉ cần Weak Mobility?**  
   - **Live VM Migration** di chuyển một máy ảo đang chạy mà không làm gián đoạn ứng dụng bên trong (thời gian dừng *Stop-and-Copy* `< 50 ms`). Do đó hệ thống bắt buộc phải chuyển cả phân đoạn mã (*Code Segment*), trang bộ nhớ (*Memory Pages*) lẫn toàn bộ ngữ cảnh thực thi CPU (*Execution Segment*: call stack, thanh ghi, Program Counter) để tiến trình chạy tiếp đúng tại lệnh đang tạm dừng — đây là **Strong Mobility**.  
   - **JavaScript trên trình duyệt** chỉ cần máy chủ gửi mã nguồn/bytecode (và tham số khởi tạo ban đầu) xuống client rồi trình duyệt tự khởi chạy mới hoàn toàn từ đầu (*Execution Restart*), không cần kế thừa stack hay thanh ghi từ máy chủ — nên chỉ cần **Weak Mobility**.

2. **Hai chế độ lỗi chính của thuật toán loại trừ tương hỗ Token Ring là gì, và giao thức phục hồi thế nào?**  
   - **Mất Token (Token Loss):** Token bị rơi do nút đang giữ bị sập hoặc lỗi mạng. Hệ thống phát hiện thông qua bộ đếm thời gian vòng tuần hoàn $T_{\max}$ (*circulation timer*): nếu quá $T_{\max}$ không thấy token quay lại, nút giám sát sẽ kích hoạt quy trình tái tạo token mới (kèm rủi ro sinh **duplicate tokens** nếu token cũ chỉ bị trễ mạng).  
   - **Sập nút trên vòng (Ring Node Crash):** Một nút sập làm đứt liên kết chuyển tiếp token trên vòng logic. Nút tiền nhiệm (*predecessor*) phát hiện nút kế tiếp không phản hồi khi chuyển token, từ đó bỏ qua (*bypass*) nút chết và cập nhật con trỏ láng giềng trỏ thẳng sang nút sống kế tiếp trên vòng.

---

## 6. Hạn chế & Kết luận

### Hạn chế của Bully trong môi trường thực tế
- **Nhạy cảm với False Failure Detection:** Trong mạng bất đồng bộ có độ trễ biến thiên, nếu timeout quá ngắn sẽ gây ra nhiều cuộc bầu cử giả tốn kém $O(N^2)$ thông điệp.
- **Nguy cơ Split-Brain khi phân vùng mạng:** Nếu mạng bị chia cắt (*network partition*), mỗi phân vùng có thể bầu một coordinator riêng; đây là lý do các hệ thống thực tế như ZooKeeper (ZAB), etcd/Kubernetes (Raft) hay Paxos yêu cầu **đa số đại biểu (quorum)** để đảm bảo chỉ có tối đa một lãnh đạo hợp lệ tại một thời điểm.

### Kết luận
Bộ mô phỏng `bully_election.py` đã cài đặt thành công mô hình 5 tiến trình đa luồng giao tiếp qua socket, phát hiện tự động sự cố sập nút điều phối $P_5$ bằng cơ chế heartbeat/timeout và bầu chọn chính xác nút $P_4$ làm lãnh đạo mới theo đúng giao thức Bully.
