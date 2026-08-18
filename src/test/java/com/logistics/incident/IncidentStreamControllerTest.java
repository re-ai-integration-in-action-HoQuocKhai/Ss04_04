package com.logistics.incident;

import com.logistics.incident.controller.IncidentStreamController;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.FluxExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IncidentStreamControllerTest {

    @Mock
    private ChatModel chatModel;

    private WebTestClient webTestClient;

    @BeforeEach
    void setUp() {
        IncidentStreamController controller = new IncidentStreamController(chatModel);
        this.webTestClient = WebTestClient.bindToController(controller).build();
    }

    private ChatResponse createChatResponseChunk(String token) {
        Generation generation = new Generation(token);
        return new ChatResponse(List.of(generation));
    }

    @Test
    @DisplayName("Kiểm tra API SSE Stream với đầy đủ tham số động và header X-Accel-Buffering: no")
    void testStreamIncidentAnalysisWithCustomParams() {
        // Arrange
        String rawMessage = "Container C-102 bi hu hong he thong lam lanh";
        double temp = 0.2;
        int maxTokens = 500;

        Flux<ChatResponse> mockResponses = Flux.just(
                createChatResponseChunk("Báo "),
                createChatResponseChunk("cáo: "),
                createChatResponseChunk("Sự "),
                createChatResponseChunk("cố "),
                createChatResponseChunk("nghiêm "),
                createChatResponseChunk("trọng.")
        );

        when(chatModel.stream(any(Prompt.class))).thenReturn(mockResponses);

        // Act & Assert via WebTestClient
        FluxExchangeResult<String> result = webTestClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/api/v1/incident/stream")
                        .queryParam("rawMessage", rawMessage)
                        .queryParam("temp", temp)
                        .queryParam("maxTokens", maxTokens)
                        .build())
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectHeader().valueEquals("X-Accel-Buffering", "no")
                .returnResult(String.class);

        // Verify SSE content stream using StepVerifier
        StepVerifier.create(result.getResponseBody())
                .expectNext("Báo ")
                .expectNext("cáo: ")
                .expectNext("Sự ")
                .expectNext("cố ")
                .expectNext("nghiêm ")
                .expectNext("trọng.")
                .verifyComplete();

        // Verify Dynamic OpenAiChatOptions in Prompt
        ArgumentCaptor<Prompt> promptCaptor = ArgumentCaptor.forClass(Prompt.class);
        verify(chatModel).stream(promptCaptor.capture());

        Prompt capturedPrompt = promptCaptor.getValue();
        assertThat(capturedPrompt.getContents()).isEqualTo(rawMessage);

        OpenAiChatOptions capturedOptions = (OpenAiChatOptions) capturedPrompt.getOptions();
        assertThat(capturedOptions).isNotNull();
        assertThat(capturedOptions.getTemperature()).isEqualTo(0.2f);
        assertThat(capturedOptions.getMaxTokens()).isEqualTo(maxTokens);
    }

    @Test
    @DisplayName("Kiểm tra API SSE Stream với giá trị tham số mặc định (temp=0.5, maxTokens=1000)")
    void testStreamIncidentAnalysisWithDefaultParams() {
        // Arrange
        String rawMessage = "Xe van chuyen cham tien do 30 phut";

        Flux<ChatResponse> mockResponses = Flux.just(
                createChatResponseChunk("Đang "),
                createChatResponseChunk("xử "),
                createChatResponseChunk("lý...")
        );

        when(chatModel.stream(any(Prompt.class))).thenReturn(mockResponses);

        // Act & Assert
        FluxExchangeResult<String> result = webTestClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/api/v1/incident/stream")
                        .queryParam("rawMessage", rawMessage)
                        .build())
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectHeader().valueEquals("X-Accel-Buffering", "no")
                .returnResult(String.class);

        StepVerifier.create(result.getResponseBody())
                .expectNext("Đang ")
                .expectNext("xử ")
                .expectNext("lý...")
                .verifyComplete();

        // Verify Default Options
        ArgumentCaptor<Prompt> promptCaptor = ArgumentCaptor.forClass(Prompt.class);
        verify(chatModel).stream(promptCaptor.capture());

        Prompt capturedPrompt = promptCaptor.getValue();
        OpenAiChatOptions capturedOptions = (OpenAiChatOptions) capturedPrompt.getOptions();
        assertThat(capturedOptions).isNotNull();
        assertThat(capturedOptions.getTemperature()).isEqualTo(0.5f);
        assertThat(capturedOptions.getMaxTokens()).isEqualTo(1000);
    }
}
