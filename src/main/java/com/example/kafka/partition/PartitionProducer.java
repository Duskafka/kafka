package com.example.kafka.partition;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import com.example.kafka.common.Topics;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class PartitionProducer {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public PartitionProducer(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * 키의 해시값으로 파티션이 정해지므로 키가 같으면 항상 같은 파티션에 들어간다.
	 * 순서는 파티션 안에서만 보장된다. 순서가 중요한 단위(회원, 주문 등)를 키로 써야 하는 이유다.
	 */
	public List<SentMessage> send(List<String> keys, int count) {
		List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>();
		for (int i = 1; i <= count; i++) {
			for (String key : keys) {
				futures.add(this.kafkaTemplate.send(Topics.PARTITION, key, key + "-" + i));
			}
		}
		return futures.stream().map(CompletableFuture::join).map(SentMessage::from).toList();
	}

	public record SentMessage(String key, String message, int partition, long offset) {

		static SentMessage from(SendResult<String, String> result) {
			return new SentMessage(result.getProducerRecord().key(), result.getProducerRecord().value(),
					result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
		}

	}

}
