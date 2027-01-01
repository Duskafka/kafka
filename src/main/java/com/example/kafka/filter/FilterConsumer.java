package com.example.kafka.filter;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FilterConsumer {

	private static final Logger log = LoggerFactory.getLogger(FilterConsumer.class);

	@KafkaListener(topics = Topics.FILTER, groupId = "filter-group", filter = FilterConfig.IMPORTANT_ONLY)
	void listen(String message) {
		log.info("[filter] 수신: {}", message);
	}

}
