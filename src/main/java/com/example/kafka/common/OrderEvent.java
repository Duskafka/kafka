package com.example.kafka.common;

/**
 * 여러 예제에서 함께 쓰는 주문 이벤트. Kafka에는 JSON으로 저장된다.
 */
public record OrderEvent(String orderId, String customerId, String product, long amount) {
}
