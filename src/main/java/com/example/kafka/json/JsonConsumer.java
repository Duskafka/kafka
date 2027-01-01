package com.example.kafka.json;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class JsonConsumer {

	private static final Logger log = LoggerFactory.getLogger(JsonConsumer.class);

	@KafkaListener(topics = Topics.JSON, groupId = "json-group", containerFactory = JsonKafkaConfig.LISTENER_FACTORY)
	void listen(OrderEvent order) {
		log.info("[json] 수신: {}", order);
	}

}
