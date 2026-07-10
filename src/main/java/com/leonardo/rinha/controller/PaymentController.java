package com.leonardo.rinha.controller;

import com.leonardo.rinha.model.Payment;
import com.leonardo.rinha.repository.PaymentRepository;
import com.leonardo.rinha.service.GatewayHealthManager;
import com.leonardo.rinha.service.PaymentProcessor;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@RestController
public class PaymentController {

    private final PaymentRepository paymentRepository;
    private final PaymentProcessor paymentProcessor;
    private final GatewayHealthManager gatewayHealthManager;
    private final DatabaseClient databaseClient;

    public PaymentController(
            PaymentRepository paymentRepository,
            PaymentProcessor paymentProcessor,
            GatewayHealthManager gatewayHealthManager,
            DatabaseClient databaseClient) {
        this.paymentRepository = paymentRepository;
        this.paymentProcessor = paymentProcessor;
        this.gatewayHealthManager = gatewayHealthManager;
        this.databaseClient = databaseClient;
    }

    @PostMapping("/payments")
    public ResponseEntity<Void> pay(@RequestBody PaymentRequest request) {
        Payment payment = new Payment(request.getCorrelationId(), request.getAmount(), "PENDING", LocalDateTime.now());
        paymentProcessor.enqueue(payment);
        return ResponseEntity.status(HttpStatus.ACCEPTED).build();
    }

    @GetMapping("/payments-summary")
    public Mono<Map<String, GatewaySummary>> summary(
            @RequestParam("from") String fromStr,
            @RequestParam("to") String toStr) {
        
        LocalDateTime from = parseDateTime(fromStr);
        LocalDateTime to = parseDateTime(toStr);
        
        return databaseClient.sql(
                "SELECT status, COUNT(*) as total_requests, SUM(amount) as total_amount " +
                "FROM payments " +
                "WHERE requested_at >= :from AND requested_at <= :to AND status IN ('DEFAULT', 'FALLBACK') " +
                "GROUP BY status")
                .bind("from", from)
                .bind("to", to)
                .map((row, metadata) -> new SummaryRow(
                        row.get("status", String.class),
                        row.get("total_requests", Long.class),
                        row.get("total_amount", BigDecimal.class)
                ))
                .all()
                .collectList()
                .map(rows -> {
                    GatewaySummary def = new GatewaySummary(BigDecimal.ZERO, 0L);
                    GatewaySummary fb = new GatewaySummary(BigDecimal.ZERO, 0L);
                    
                    for (var r : rows) {
                        BigDecimal amount = r.totalAmount != null ? r.totalAmount : BigDecimal.ZERO;
                        long count = r.totalRequests != null ? r.totalRequests : 0L;
                        if ("DEFAULT".equalsIgnoreCase(r.status)) {
                            def = new GatewaySummary(amount, count);
                        } else if ("FALLBACK".equalsIgnoreCase(r.status)) {
                            fb = new GatewaySummary(amount, count);
                        }
                    }
                    return Map.of("default", def, "fallback", fb);
                });
    }

    @PostMapping("/purge-payments")
    public Mono<ResponseEntity<Void>> purge() {
        return paymentRepository.deleteAll()
                .then(gatewayHealthManager.resetHealth())
                .thenReturn(ResponseEntity.ok().build());
    }

    private LocalDateTime parseDateTime(String value) {
        try {
            return LocalDateTime.ofInstant(java.time.Instant.parse(value), java.time.ZoneOffset.UTC);
        } catch (Exception e) {
            try {
                return java.time.OffsetDateTime.parse(value).toLocalDateTime();
            } catch (Exception ex) {
                return LocalDateTime.parse(value);
            }
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PaymentRequest {
        private UUID correlationId;
        private BigDecimal amount;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class GatewaySummary {
        private BigDecimal totalAmount;
        private long totalRequests;
    }

    private static class SummaryRow {
        final String status;
        final Long totalRequests;
        final BigDecimal totalAmount;
        SummaryRow(String status, Long totalRequests, BigDecimal totalAmount) {
            this.status = status;
            this.totalRequests = totalRequests;
            this.totalAmount = totalAmount;
        }
    }
}
