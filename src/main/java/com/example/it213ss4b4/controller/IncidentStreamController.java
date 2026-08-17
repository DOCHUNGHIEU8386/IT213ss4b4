package com.example.it213ss4b4.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private static final Logger log =
            LoggerFactory.getLogger(IncidentStreamController.class);

    private final ChatClient chatClient;

    public IncidentStreamController(ChatClient.Builder chatClientBuilder) {
        this.chatClient = chatClientBuilder.build();
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> streamIncident(
            @RequestParam String rawMessage,
            @RequestParam(defaultValue = "0.5") double temp,
            @RequestParam(defaultValue = "1000") int maxTokens
    ) {

        log.info(
                "Start incident streaming. temp={}, maxTokens={}, messageLength={}",
                temp,
                maxTokens,
                rawMessage == null ? 0 : rawMessage.length()
        );

        validateParameters(temp, maxTokens);

        OpenAiChatOptions options =
                OpenAiChatOptions.builder()
                        .temperature(temp)
                        .maxTokens(maxTokens)
                        .build();

        return chatClient
                .prompt()
                .user("""
                        Phân tích sự cố logistics sau đây.

                        Hãy trả lời rõ ràng, ngắn gọn và theo từng bước.

                        Tin nhắn sự cố:
                        %s
                        """.formatted(rawMessage))
                .options(options)
                .stream()
                .content()
                .map(token ->
                        ServerSentEvent.<String>builder()
                                .data(token)
                                .build()
                )
                .doOnNext(event ->
                        log.debug(
                                "Streaming token: {}",
                                event.data()
                        )
                )
                .doOnComplete(() ->
                        log.info(
                                "Incident streaming completed"
                        )
                )
                .doOnError(error ->
                        log.error(
                                "Incident streaming failed",
                                error
                        )
                );
    }

    private void validateParameters(
            double temp,
            int maxTokens
    ) {

        if (temp < 0.0 || temp > 2.0) {
            throw new IllegalArgumentException(
                    "temp must be between 0.0 and 2.0"
            );
        }

        if (maxTokens <= 0) {
            throw new IllegalArgumentException(
                    "maxTokens must be greater than 0"
            );
        }
    }
}