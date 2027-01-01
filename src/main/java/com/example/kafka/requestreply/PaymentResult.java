package com.example.kafka.requestreply;

public record PaymentResult(String orderId, boolean approved, String reason) {
}
