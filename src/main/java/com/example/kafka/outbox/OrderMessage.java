package com.example.kafka.outbox;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Kafka로 보낼 메시지 하나. outbox 테이블의 한 줄과 같다.
 */
record OrderMessage(String messageId, String topic, String messageKey, String payload) {

	ProducerRecord<String, String> toRecord() {
		ProducerRecord<String, String> record = new ProducerRecord<>(this.topic, this.messageKey, this.payload);
		record.headers().add(OutboxConfig.MESSAGE_ID, this.messageId.getBytes(StandardCharsets.UTF_8));
		return record;
	}

}
