package com.example.kafka.streams;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class StreamsResultConsumer {

	private static final Logger log = LoggerFactory.getLogger(StreamsResultConsumer.class);

	@KafkaListener(topics = Topics.STREAMS_LARGE_ORDERS, groupId = "streams-large-orders-group",
			containerFactory = JsonKafkaConfig.LISTENER_FACTORY)
	void largeOrder(OrderEvent order) {
		log.info("[streams] 고액 주문: {}", order);
	}

	@KafkaListener(topics = Topics.STREAMS_SALES, groupId = "streams-sales-group")
	void sales(ConsumerRecord<String, String> record) {
		log.info("[streams] 상품별 매출 변경: {} = {}", record.key(), record.value());
	}

}
