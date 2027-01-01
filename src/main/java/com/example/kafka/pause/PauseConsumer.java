package com.example.kafka.pause;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PauseConsumer {

	/** 실행 중에 리스너를 찾으려면 id가 필요하다. */
	static final String LISTENER_ID = "pause-listener";

	private static final Logger log = LoggerFactory.getLogger(PauseConsumer.class);

	@KafkaListener(id = LISTENER_ID, topics = Topics.PAUSE, groupId = "pause-group")
	void listen(String message) {
		log.info("[pause] 수신: {}", message);
	}

}
