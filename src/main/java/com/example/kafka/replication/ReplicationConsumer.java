package com.example.kafka.replication;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 리더가 바뀌어도 컨슈머는 새 리더를 찾아 이어서 읽는다. 따로 처리할 코드가 없다.
 */
@Component
@Profile("cluster")
public class ReplicationConsumer {

	private static final Logger log = LoggerFactory.getLogger(ReplicationConsumer.class);

	@KafkaListener(topics = Topics.REPLICATION, groupId = "replication-group")
	void listen(String message, @Header(KafkaHeaders.OFFSET) long offset) {
		log.info("[replication] 수신: {} (offset={})", message, offset);
	}

}
