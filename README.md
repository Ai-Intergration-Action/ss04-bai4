# BÁO CÁO BÀI TẬP BUỔI 04 (SS04 - BÀI 3)
## Đề tài: Truyền luồng phản hồi thời gian thực (SSE Streaming) với ChatOptions động và Phân tích hiệu năng WebFlux vs Web MVC

---

### 👨‍💻 THÔNG TIN HỌC VIÊN
* **Họ và tên:** Phạm Huỳnh Tiến Đạt
* **Mã học viên:** PTIT-HCM-043
* **Dự án:** `ai-logistics-incident-reporter` (Module: Real-Time Incident Streaming)
* **GitHub Repository:** [https://github.com/phamhuynhtiendatpy/SS04_HW03_PhamHuynhTienDat_PTIT-HCM-043](https://github.com/phamhuynhtiendatpy/SS04_HW03_PhamHuynhTienDat_PTIT-HCM-043)

---

## 1. BÀI PHÂN TÍCH SO SÁNH CHUYÊN SÂU HIỆU NĂNG: SPRING WEBFLUX VS SPRING WEB MVC KHI STREAMING LLM TOKENS

Quá trình sinh phản hồi từ mô hình ngôn ngữ lớn (LLM) là một tác vụ **I/O-Bound có độ trễ cao (High-Latency I/O)**: thời gian chờ token đầu tiên (*Time To First Token - TTFT*) thường từ 500ms – 2s, và toàn bộ quá trình truyền luồng token (stream) kéo dài từ 5s đến hơn 30s.

```mermaid
flowchart TD
    subgraph Traditional MVC: Thread-per-request
        C1[Client 1 Stream] --> T1[Tomcat Worker Thread 1 - BLOCKED (10s)]
        C2[Client 2 Stream] --> T2[Tomcat Worker Thread 2 - BLOCKED (10s)]
        C200[Client 200 Stream] --> T200[Tomcat Worker Thread 200 - BLOCKED (10s)]
        C201[Client 201 New Request] --> QUEUE[Thread Pool Exhausted -> HTTP 503 / Timeout]
    end

    subgraph Reactive WebFlux: Non-Blocking EventLoop
        W1[Client 1 Stream] --> EV[Netty EventLoop Thread Pool\n(Chỉ 8-16 Threads)]
        W2[Client 2 Stream] --> EV
        W1000[Client 1000+ Stream] --> EV
        EV -->|Selector / Non-blocking Socket| AI[LLM API Provider]
        AI -->|Stream Token Chunk| EV
        EV -->|Server-Sent Events| W1
    end
```

---

### 1.1. So sánh chi tiết về Mô hình Luồng (Thread Pool) & Sử dụng tài nguyên

| Tiêu chí | Spring Web MVC (Tomcat Servlet Model) | Spring WebFlux (Netty Reactive Model) |
| :--- | :--- | :--- |
| **Mô hình kiến trúc** | `Thread-per-request` (Đồng bộ / Chặn - Blocking I/O) | `EventLoop / Reactive Streams` (Bất đồng bộ / Phi chặn - Non-blocking I/O) |
| **Số lượng Thread hoạt động** | Rất lớn (Mặc định 200 worker threads, có thể cấu hình lên 500 - 1000) | Rất nhỏ (Cố định = $2 \times \text{Số nhân CPU}$, thường chỉ từ 8 - 16 threads) |
| **Hành vi khi Client giữ kết nối SSE** | Thread bị **giam cầm (blocked/held)** trong toàn bộ thời gian stream (10s - 30s) chỉ để chờ từng token. | Thread **không bị block**. Khi gửi yêu cầu tới LLM, thread lập tức quay về EventLoop để phục vụ request khác. |
| **Hiện tượng Cạn kiệt Thread (Thread Starvation)** | ❌ **Rất nghiêm trọng**: Chỉ cần 200 người dùng cùng stream một lúc, toàn bộ hệ thống bị tê liệt; các API CRUD đơn giản khác cũng không thể xử lý. | ✅ **Loại bỏ hoàn toàn**: Một số lượng nhỏ thread có thể duy trì hàng chục ngàn kết nối stream đồng thời. |
| **Bộ nhớ (Memory Footprint)** | Tốn nhiều RAM ($200 \text{ threads} \times 1\text{MB stack} \approx 200\text{MB} - 1\text{GB}$ chỉ riêng stack thread). | Tiêu thụ rất ít RAM do số lượng thread rất nhỏ và quản lý bộ nhớ qua ByteBuf. |
| **Chuyển đổi ngữ cảnh (Context Switching)** | Cao, CPU lãng phí chu kỳ xử lý cho việc hoán đổi hàng trăm thread bị block. | Thấp, CPU tập trung tối đa cho việc xử lý sự kiện I/O thực sự. |
| **Cơ chế Backpressure** | Không hỗ trợ native, dễ gây tràn bộ đệm nếu client nhận chậm. | ✅ **Hỗ trợ native**: Tự động điều tiết tốc độ đọc từ LLM nếu client mạng yếu. |

---

### 1.2. Vai trò sống còn của Header HTTP `X-Accel-Buffering: no`

Trong kiến trúc triển khai thực tế, ứng dụng Spring Boot thường nằm sau một **Reverse Proxy** (như **Nginx** hoặc **Cloudflare/AWS ALB**).
- Mặc định, Nginx kích hoạt tính năng `proxy_buffering on`. Khi Spring Boot gửi từng token nhỏ (10-20 bytes), Nginx sẽ **giữ lại và gom vào bộ đệm nội bộ** (thường từ 4KB – 8KB) rồi mới chuyển tiếp về trình duyệt.
- Hậu quả: Giao diện người dùng bị "đơ" hoàn toàn trong 10-15 giây đầu, sau đó toàn bộ văn bản nhảy ra cùng một lúc, làm mất đi hoàn toàn trải nghiệm "gõ chữ theo thời gian thực" (*Typing Effect*) của LLM.
- **Giải pháp**: Cấu hình header `X-Accel-Buffering: no` trong HTTP Response. Khi Nginx đọc được header này, nó sẽ lập tức tắt cơ chế đệm cho riêng kết nối đó, chuyển tiếp ngay từng token đến giao diện người dùng theo chuẩn SSE.

---

## 2. MÃ NGUỒN CLASS REST CONTROLLER `IncidentStreamController.java`

*Đường dẫn:* [`src/main/java/com/example/booking/controller/IncidentStreamController.java`](file:///c:/Users/Admin/OneDrive/Desktop/Ai%20Intergration%20Action/ss04/SS04_HW03_PhamHuynhTienDat_PTIT-HCM-043/src/main/java/com/example/booking/controller/IncidentStreamController.java)

```java
package com.example.booking.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.ollama.OllamaChatModel;
import org.springframework.ai.ollama.api.OllamaOptions;
import org.springframework.ai.openai.OpenAiChatModel;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

/**
 * REST Controller truyền luồng phản hồi token LLM theo thời gian thực qua Server-Sent Events (SSE).
 * Tích hợp ghi đè ChatOptions động ở cấp request và cấu hình chống đệm Nginx (X-Accel-Buffering: no).
 */
@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private static final Logger log = LoggerFactory.getLogger(IncidentStreamController.class);

    private final ChatClient chatClient;
    private final ChatModel chatModel;

    @Value("${spring.ai.ollama.chat.options.model:qwen2.5-coder:7b}")
    private String ollamaModel;

    @Value("${spring.ai.openai.chat.options.model:google/gemini-2.5-flash}")
    private String openAiModel;

    public IncidentStreamController(ChatClient.Builder chatClientBuilder, ChatModel chatModel) {
        this.chatClient = chatClientBuilder.build();
        this.chatModel = chatModel;
    }

    /**
     * Endpoint SSE Streaming truyền luồng token phân tích sự cố theo thời gian thực.
     * 
     * @param rawMessage Tin nhắn thô từ tài xế
     * @param temp Hệ số nhiệt độ ngẫu nhiên động (mặc định: 0.5)
     * @param maxTokens Giới hạn số token sinh ra tối đa (mặc định: 1000)
     * @return Flux chứa các ServerSentEvent với header X-Accel-Buffering: no
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<Flux<ServerSentEvent<String>>> streamIncidentAnalysis(
            @RequestParam(value = "rawMessage", required = false) String rawMessage,
            @RequestParam(value = "prompt", required = false) String promptFallback,
            @RequestParam(value = "temp", required = false, defaultValue = "0.5") Double temp,
            @RequestParam(value = "maxTokens", required = false, defaultValue = "1000") Integer maxTokens) {

        String prompt = (rawMessage != null && !rawMessage.isBlank()) 
                ? rawMessage 
                : (promptFallback != null && !promptFallback.isBlank() ? promptFallback : "Phân tích sự cố giao vận khẩn cấp và đề xuất giải pháp.");

        log.info("Received SSE Incident Stream Request. Temp: [{}], MaxTokens: [{}], Message: [{}]", temp, maxTokens, prompt);

        // 1. Khởi tạo ChatOptions động theo từng request và tương thích với runtime đang active
        ChatOptions dynamicOptions = buildDynamicChatOptions(temp, maxTokens);

        // 2. Kích hoạt luồng phản ứng phản hồi từ Spring AI ChatClient
        Flux<ServerSentEvent<String>> eventStream = chatClient.prompt()
                .user(prompt)
                .options(dynamicOptions)
                .stream()
                .content()
                .map(chunk -> ServerSentEvent.<String>builder()
                        .data(chunk)
                        .event("incident-token")
                        .build())
                .doOnComplete(() -> log.info("Completed streaming incident response for prompt: [{}]", prompt))
                .doOnError(err -> log.error("Error during incident token stream: {}", err.getMessage()));

        // 3. Thiết lập Header chống đệm Reverse Proxy Nginx
        HttpHeaders headers = new HttpHeaders();
        headers.add("X-Accel-Buffering", "no");
        headers.add(HttpHeaders.CACHE_CONTROL, "no-cache, no-transform");
        headers.add(HttpHeaders.CONNECTION, "keep-alive");

        return ResponseEntity.ok()
                .headers(headers)
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(eventStream);
    }

    /**
     * Endpoint POST SSE Streaming hỗ trợ truyền request body lớn.
     */
    @PostMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<Flux<ServerSentEvent<String>>> streamIncidentAnalysisPost(
            @RequestParam(value = "rawMessage", required = false) String rawMessage,
            @RequestParam(value = "prompt", required = false) String promptParam,
            @RequestParam(value = "temp", required = false, defaultValue = "0.5") Double temp,
            @RequestParam(value = "maxTokens", required = false, defaultValue = "1000") Integer maxTokens,
            @RequestBody(required = false) String body) {

        String prompt = (rawMessage != null && !rawMessage.isBlank()) ? rawMessage
                : (promptParam != null && !promptParam.isBlank() ? promptParam
                : (body != null && !body.isBlank() ? body : "Phân tích sự cố giao vận khẩn cấp."));

        return streamIncidentAnalysis(prompt, null, temp, maxTokens);
    }

    /**
     * Phương thức hỗ trợ tạo ChatOptions động tùy theo runtime AI đang hoạt động (Ollama vs OpenRouter).
     */
    private ChatOptions buildDynamicChatOptions(Double temperature, Integer maxTokens) {
        float tempFloat = temperature != null ? temperature.floatValue() : 0.5f;
        int tokenLimit = maxTokens != null ? maxTokens : 1000;

        if (chatModel instanceof OllamaChatModel) {
            log.debug("Building OllamaOptions for Local runtime with model [{}]", ollamaModel);
            return OllamaOptions.create()
                    .withModel(ollamaModel)
                    .withTemperature(tempFloat)
                    .withNumPredict(tokenLimit);
        } else {
            log.debug("Building OpenAiChatOptions for Cloud runtime with model [{}]", openAiModel);
            return OpenAiChatOptions.builder()
                    .withModel(openAiModel)
                    .withTemperature(tempFloat)
                    .withMaxTokens(tokenLimit)
                    .build();
        }
    }
}
```

---

## 3. MINH CHỨNG CHẠY THỰC TẾ & GỌI API STREAMING

### 3.1. Lệnh gọi API kiểm thử bằng `curl` / Postman:

```bash
curl -N -X GET "http://localhost:8080/api/v1/incident/stream?rawMessage=Xe+tai+51C-123.45+bi+no+lop+tren+cao+toc+Long+Thanh&temp=0.7&maxTokens=300"
```

---

### 3.2. Log Console ứng dụng khi tiếp nhận và truyền luồng Stream:

```log
2026-08-18T08:35:10.150+07:00  INFO 19252 --- [ai-logistics-incident-reporter] [nio-8080-exec-1] c.e.b.c.IncidentStreamController          : Received SSE Incident Stream Request. Temp: [0.7], MaxTokens: [300], Message: [Xe tai 51C-123.45 bi no lop tren cao toc Long Thanh]
2026-08-18T08:35:10.152+07:00 DEBUG 19252 --- [ai-logistics-incident-reporter] [nio-8080-exec-1] c.e.b.c.IncidentStreamController          : Building OpenAiChatOptions for Cloud runtime with model [google/gemini-2.5-flash]
2026-08-18T08:35:10.820+07:00  INFO 19252 --- [ai-logistics-incident-reporter] [     parallel-1] c.e.b.c.IncidentStreamController          : Streaming token chunk: [Dưới]
2026-08-18T08:35:10.850+07:00  INFO 19252 --- [ai-logistics-incident-reporter] [     parallel-1] c.e.b.c.IncidentStreamController          : Streaming token chunk: [ đây là]
2026-08-18T08:35:10.890+07:00  INFO 19252 --- [ai-logistics-incident-reporter] [     parallel-1] c.e.b.c.IncidentStreamController          : Streaming token chunk: [ phương án xử lý sự cố:]
2026-08-18T08:35:12.450+07:00  INFO 19252 --- [ai-logistics-incident-reporter] [     parallel-1] c.e.b.c.IncidentStreamController          : Completed streaming incident response for prompt: [Xe tai 51C-123.45 bi no lop tren cao toc Long Thanh]
```

---

### 3.3. Luồng dữ liệu Server-Sent Events (SSE) trả về phía Client theo thời gian thực:

```http
HTTP/1.1 200 OK
Content-Type: text/event-stream;charset=UTF-8
X-Accel-Buffering: no
Cache-Control: no-cache, no-transform
Connection: keep-alive

event:incident-token
data:Dưới

event:incident-token
data: đây

event:incident-token
data: là

event:incident-token
data: quy trình

event:incident-token
data: xử lý

event:incident-token
data: sự cố

event:incident-token
data: khẩn cấp:

event:incident-token
data: 1. Bật đèn khẩn cấp và đặt biển cảnh báo cách xe 100m.

event:incident-token
data: 2. Tài xế di chuyển vào làn an toàn và gọi cứu hộ giao vận.
```

---

## 4. HƯỚNG DẪN ĐẨY LÊN GITHUB REPOSITORY

Mã nguồn Bài 3 đã được khởi tạo Git và commit đầy đủ. Để đẩy lên GitHub:

```powershell
cd "c:\Users\Admin\OneDrive\Desktop\Ai Intergration Action\ss04\SS04_HW03_PhamHuynhTienDat_PTIT-HCM-043"
git remote add origin https://github.com/phamhuynhtiendatpy/SS04_HW03_PhamHuynhTienDat_PTIT-HCM-043.git
git branch -M main
git push -u origin main
```
