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
 * REST Controller delivering real-time LLM token streaming via Server-Sent Events (SSE).
 * Incorporates dynamic request-level ChatOptions and X-Accel-Buffering prevention.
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
     * SSE Streaming endpoint delivering real-time incident analysis tokens.
     * 
     * @param rawMessage Driver raw incident message
     * @param temp Dynamic sampling temperature (default: 0.5)
     * @param maxTokens Dynamic maximum token limit (default: 1000)
     * @return Flux of SSE events with X-Accel-Buffering: no header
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

        // 1. Construct dynamic request-level ChatOptions
        ChatOptions dynamicOptions = buildDynamicChatOptions(temp, maxTokens);

        // 2. Stream tokens reactively using Spring AI ChatClient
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

        // 3. Configure HTTP response headers with X-Accel-Buffering: no to bypass reverse proxy buffering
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
     * POST SSE Streaming endpoint with request body support.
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
     * Helper method to build dynamic ChatOptions matching the active ChatModel runtime.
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
