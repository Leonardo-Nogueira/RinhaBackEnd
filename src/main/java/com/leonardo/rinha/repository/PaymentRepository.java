package com.leonardo.rinha.repository;

import com.leonardo.rinha.model.Payment;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Flux;

import java.time.LocalDateTime;
import java.util.UUID;

public interface PaymentRepository extends ReactiveCrudRepository<Payment, UUID> {

    @Query("SELECT status, COUNT(*) as \"totalRequests\", SUM(amount) as \"totalAmount\" " +
           "FROM payments " +
           "WHERE requested_at >= :from AND requested_at <= :to AND status IN ('DEFAULT', 'FALLBACK') " +
           "GROUP BY status")
    Flux<StatusSummaryProjection> getSummaryBetween(@Param("from") LocalDateTime from, @Param("to") LocalDateTime to);
    
    interface StatusSummaryProjection {
        String getStatus();
        Long getTotalRequests();
        java.math.BigDecimal getTotalAmount();
    }
}
