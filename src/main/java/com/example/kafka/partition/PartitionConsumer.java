package com.example.kafka.partition;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PartitionConsumer {

	private static final Logger log = LoggerFactory.getLogger(PartitionConsumer.class);

	/**
	 * 같은 그룹의 컨슈머끼리는 파티션을 나눠 갖는다. concurrency = 3이면 컨슈머 스레드가 3개 생겨 파티션을 하나씩 맡는다.
	 * 파티션 수보다 크게 잡으면 남는 스레드는 일이 없다.
	 */
	@KafkaListener(id = "order", topics = Topics.PARTITION, groupId = "partition-order-group", concurrency = "3")
	void order(ConsumerRecord<String, String> record) {
		log.info("[partition] 주문 그룹: {} (key={}, partition={}, thread={})", record.value(), record.key(),
				record.partition(), Thread.currentThread().getName());
	}

	/** 그룹이 다르면 오프셋을 따로 관리하므로, 같은 메시지를 이 그룹도 처음부터 끝까지 모두 받는다. */
	@KafkaListener(topics = Topics.PARTITION, groupId = "partition-analytics-group")
	void analytics(ConsumerRecord<String, String> record) {
		log.info("[partition] 분석 그룹: {} (key={}, partition={})", record.value(), record.key(), record.partition());
	}

}
