package com.logistics.incident.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

/**
 * REST Controller cung cấp API streaming phân tích sự cố Logistics theo thời gian thực (SSE).
 * Tích hợp Spring AI ChatModel với Spring WebFlux phi đồng bộ (Non-blocking I/O).
 */
@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private static final Logger log = LoggerFactory.getLogger(IncidentStreamController.class);

    private final ChatModel chatModel;

    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * API Endpoint stream phân tích sự cố Logistics theo thời gian thực (SSE).
     *
     * @param rawMessage Tin nhắn / mô tả sự cố thô từ hệ thống logistics (bắt buộc)
     * @param temp       Tham số temperature điều chỉnh độ sáng tạo/chính xác (mặc định 0.5)
     * @param maxTokens  Giới hạn số lượng token tối đa trong phản hồi (mặc định 1000)
     * @param response   Đối tượng ServerHttpResponse của WebFlux để tiêm header tùy chỉnh
     * @return Flux<String> luồng dữ liệu Server-Sent Events (SSE)
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamIncidentAnalysis(
            @RequestParam("rawMessage") String rawMessage,
            @RequestParam(value = "temp", defaultValue = "0.5") Double temp,
            @RequestParam(value = "maxTokens", defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response) {

        log.info("Received incident stream request: rawMessage='{}', temp={}, maxTokens={}",
                rawMessage, temp, maxTokens);

        // Bổ sung header HTTP X-Accel-Buffering: no để vô hiệu hóa buffer ở tầng Nginx/Reverse Proxy
        response.getHeaders().set("X-Accel-Buffering", "no");
        response.getHeaders().set("Cache-Control", "no-cache");

        // 1. Cấu hình ghi đè ChatOptions động cấp Request (OpenAiChatOptions nhận temperature dạng Float)
        Float temperatureValue = temp != null ? temp.floatValue() : 0.5f;

        OpenAiChatOptions dynamicOptions = OpenAiChatOptions.builder()
                .withTemperature(temperatureValue)
                .withMaxTokens(maxTokens)
                .build();

        // 2. Tạo Prompt kết hợp giữa nội dung tin nhắn và cấu hình ChatOptions động
        Prompt prompt = new Prompt(rawMessage, dynamicOptions);

        // 3. Thực thi stream phản ứng qua ChatModel, trích xuất token và lọc bỏ chunk rỗng
        return chatModel.stream(prompt)
                .map(chatResponse -> {
                    if (chatResponse != null
                            && chatResponse.getResult() != null
                            && chatResponse.getResult().getOutput() != null) {
                        String content = chatResponse.getResult().getOutput().getContent();
                        return content != null ? content : "";
                    }
                    return "";
                })
                .filter(content -> !content.isEmpty())
                .doOnSubscribe(subscription -> log.debug("Started streaming incident analysis for: {}", rawMessage))
                .doOnComplete(() -> log.debug("Completed streaming incident analysis."))
                .doOnError(error -> log.error("Error occurred while streaming incident analysis: {}", error.getMessage(), error));
    }
}
