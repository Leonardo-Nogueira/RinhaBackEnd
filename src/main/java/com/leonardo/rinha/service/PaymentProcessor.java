package com.leonardo.rinha.service;

import com.leonardo.rinha.model.Payment;
import com.leonardo.rinha.repository.PaymentRepository;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Map;

@Slf4j
@Service
public class PaymentProcessor {

    private final PaymentRepository paymentRepository;
    private final GatewayHealthManager gatewayHealthManager;
    private final WebClient defaultWebClient;
    private final WebClient fallbackWebClient;

    private final Sinks.Many<Payment> sink = Sinks.many().unicast().onBackpressureBuffer();

    public PaymentProcessor(
            PaymentRepository paymentRepository,
            GatewayHealthManager gatewayHealthManager,
            @Value("${processors.default.url}") String defaultUrl,
            @Value("${processors.fallback.url}") String fallbackUrl) {

        this.paymentRepository = paymentRepository;
        this.gatewayHealthManager = gatewayHealthManager;
        this.defaultWebClient = WebClient.builder().baseUrl(defaultUrl).build();
        this.fallbackWebClient = WebClient.builder().baseUrl(fallbackUrl).build();
    }

    @PostConstruct
    public void init() {
        sink.asFlux()
                .publishOn(Schedulers.boundedElastic())
                .flatMap(this::processPayment, 45)
                .subscribe();
    }

    public synchronized void enqueue(Payment payment) {
        sink.tryEmitNext(payment);
    }

    private Mono<Void> processPayment(Payment payment) {
        return gatewayHealthManager.getHealth("default")
                .flatMap(defaultHealth -> {
                    if (defaultHealth.isHealthy()) {
                        return callProcessor(defaultWebClient, payment)
                                .flatMap(success -> {
                                    if (success) {
                                        payment.setStatus("DEFAULT");
                                        return paymentRepository.save(payment).then();
                                    } else {
                                        // Default failed or timed out. Proactively trigger circuit breaking
                                        gatewayHealthManager.markUnhealthy("default");
                                        return tryFallback(payment);
                                    }
                                });
                    } else {
                        // Default is unhealthy, route directly to fallback
                        return tryFallback(payment);
                    }
                })
                .onErrorResume(error -> {
                    log.error("Error routing payment {}: {}", payment.getCorrelationId(), error.getMessage());
                    return tryFallback(payment);
                });
    }

    private Mono<Void> tryFallback(Payment payment) {
        return callProcessor(fallbackWebClient, payment)
                .flatMap(success -> {
                    if (success) {
                        payment.setStatus("FALLBACK");
                    } else {
                        payment.setStatus("FAILED");
                    }
                    return paymentRepository.save(payment).then();
                })
                .onErrorResume(error -> {
                    log.error("Fallback failed for payment {}: {}", payment.getCorrelationId(), error.getMessage());
                    payment.setStatus("FAILED");
                    return paymentRepository.save(payment).then();
                });
    }

    private Mono<Boolean> callProcessor(WebClient client, Payment payment) {
        Map<String, Object> body = Map.of(
                "correlationId", payment.getCorrelationId().toString(),
                "amount", payment.getAmount());
        return client.post()
                .uri("/payments")
                .bodyValue(body)
                .retrieve()
                .toBodilessEntity()
                .timeout(Duration.ofMillis(4000))
                .map(response -> response.getStatusCode().is2xxSuccessful())
                .onErrorReturn(false);
    }
}
