package com.example.kafka.basic;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BasicConsumer {

	private static final Logger log = LoggerFactory.getLogger(BasicConsumer.class);

	@KafkaListener(topics = Topics.BASIC, groupId = "basic-group")
	void listen(String message) {
		log.info("[basic] 수신: {}", message);
	}

}
