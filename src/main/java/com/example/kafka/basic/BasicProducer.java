package com.example.kafka.basic;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class BasicProducer {

	private static final Logger log = LoggerFactory.getLogger(BasicProducer.class);

	private final KafkaTemplate<String, String> kafkaTemplate;

	public BasicProducer(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * send()는 비동기다. 메시지를 버퍼에 넣고 바로 반환하며, 전송 결과는 CompletableFuture로 받는다.
	 * 결과를 확인하지 않으면 전송에 실패해도 알 수 없다.
	 */
	public void send(String message) {
		this.kafkaTemplate.send(Topics.BASIC, message).whenComplete((result, ex) -> {
			if (ex != null) {
				log.error("[basic] 전송 실패: {}", message, ex);
				return;
			}
			RecordMetadata metadata = result.getRecordMetadata();
			log.info("[basic] 전송 성공: {} (partition={}, offset={})", message, metadata.partition(), metadata.offset());
		});
	}

}
