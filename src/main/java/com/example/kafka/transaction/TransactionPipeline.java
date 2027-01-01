package com.example.kafka.transaction;

import java.util.HashSet;
import java.util.Set;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * 소비-처리-발행(consume-process-produce)을 정확히 한 번(exactly-once) 처리하는 예제.
 * <p>
 * 여기서 "정확히 한 번"은 Kafka 안의 결과에만 해당한다. 리스너는 다시 호출될 수 있으므로 DB 저장이나 외부 API 호출은 중복될 수
 * 있다.
 */
@Component
public class TransactionPipeline {

	private static final Logger log = LoggerFactory.getLogger(TransactionPipeline.class);

	private final KafkaTemplate<String, String> transactionalKafkaTemplate;

	private final Set<Long> failedOffsets = new HashSet<>();

	public TransactionPipeline(@Qualifier(TransactionConfig.TEMPLATE) KafkaTemplate<String, String> kafkaTemplate) {
		this.transactionalKafkaTemplate = kafkaTemplate;
	}

	@KafkaListener(topics = Topics.TX_PIPELINE_INPUT, groupId = "tx-pipeline-group",
			containerFactory = TransactionConfig.LISTENER_FACTORY)
	void process(ConsumerRecord<String, String> record) {
		log.info("[transaction] 파이프라인 처리 시도: {}", record.value());
		// 컨테이너가 시작한 트랜잭션에 자동으로 참여한다.
		this.transactionalKafkaTemplate.send(Topics.TX_PIPELINE_OUTPUT, record.value().toUpperCase());

		if (record.value().contains("retry") && this.failedOffsets.add(record.offset())) {
			throw new IllegalStateException("발행 직후 실패. 방금 보낸 메시지도 취소된다");
		}
	}

	@KafkaListener(topics = Topics.TX_PIPELINE_OUTPUT, groupId = "tx-pipeline-output-group",
			properties = "isolation.level=read_committed")
	void output(String message) {
		log.info("[transaction] 파이프라인 결과 수신: {}", message);
	}

}
