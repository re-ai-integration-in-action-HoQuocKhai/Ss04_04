# Logistics Incident Stream WebFlux API with Dynamic ChatOptions

Dự án triển khai API Server-Sent Events (SSE) thời gian thực sử dụng **Spring WebFlux** và **Spring AI** cho hệ thống điều phối sự cố Logistics (R-Logistics).

## Các Tính năng Chính
- **SSE Streaming Phản ứng**: Trả luồng token từ LLM (OpenAI / OpenRouter / Ollama) về client theo thời gian thực mà không làm nghẽn thread server.
- **Dynamic ChatOptions cấp Request**: Cho phép điều chỉnh động tham số `temp` (mặc định 0.5) và `maxTokens` (mặc định 1000) linh hoạt theo mức độ nghiêm trọng của từng sự cố.
- **X-Accel-Buffering: no**: Tối ưu cho môi trường Nginx Reverse Proxy / Kubernetes Ingress, ngăn chặn đệm gói tin làm trôi luồng streaming.
- **Kiến trúc Non-blocking Event Loop**: Khả năng chịu tải cao (C10K/C100K) với mức tiêu thụ RAM và CPU cực kỳ thấp so với Spring Web MVC.

## Cấu trúc Thư mục Dự án
```
.
├── pom.xml                                   # Quản lý thư viện Spring Boot 3.3.4 & Spring AI 1.0.0-M1
├── README.md                                 # Hướng dẫn dự án
├── bai_4.md                                  # Báo cáo kỹ thuật chi tiết + So sánh chuyên sâu WebFlux vs MVC
├── .gitignore                                # File cấu hình bỏ qua file build
└── src/
    ├── main/
    │   ├── java/com/logistics/incident/
    │   │   ├── IncidentStreamApplication.java
    │   │   └── controller/
    │   │       └── IncidentStreamController.java
    │   └── resources/
    │       └── application.yml
    └── test/
        └── java/com/logistics/incident/
            └── IncidentStreamControllerTest.java
```

## Hướng dẫn Chạy & Kiểm thử

### 1. Build và chạy Unit Tests
```bash
mvn clean test
```

### 2. Chạy ứng dụng
```bash
# Thiết lập OpenAI API Key (nếu có)
export OPENAI_API_KEY=sk-...

mvn spring-boot:run
```

### 3. Gọi API Thử nghiệm với cURL
```bash
# Tong quat ve openrouter (Chính xác cao, temp=0.1, maxTokens=300)
curl -N -i "http://localhost:8080/api/v1/incident/stream?rawMessage=Tong+quat+ve+openrouter&temp=0.1&maxTokens=300"

# Chi tiet ve openrouter (Linh hoạt, temp=0.8, maxTokens=1000)
curl -N -i "http://localhost:8080/api/v1/incident/stream?rawMessage=Chi+tiet+ve+openrouter&temp=0.8&maxTokens=1000"
```
