package com.example.kafka.errorhandling;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class BlockingRetryConsumer {

	private static final Logger log = LoggerFactory.getLogger(BlockingRetryConsumer.class);

	@KafkaListener(topics = Topics.BLOCKING_RETRY, groupId = "blocking-retry-group",
			containerFactory = BlockingRetryConfig.LISTENER_FACTORY)
	void listen(String message) {
		log.info("[blocking-retry] 처리 시도: {}", message);
		if (message.contains("invalid")) {
			throw new IllegalArgumentException("재시도해도 소용없는 오류");
		}
		if (message.contains("fail")) {
			throw new IllegalStateException("일시적인 오류");
		}
		log.info("[blocking-retry] 처리 성공: {}", message);
	}

	/** DLT에는 원본 메시지와 함께 실패 원인, 원본 토픽 등이 헤더로 들어 있다. */
	@KafkaListener(topics = Topics.BLOCKING_RETRY_DLT, groupId = "blocking-retry-dlt-group")
	void listenDlt(String message, @Header(KafkaHeaders.DLT_ORIGINAL_TOPIC) String originalTopic,
			@Header(KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN) String cause) {
		log.warn("[blocking-retry] DLT 수신: {} (원본 토픽={}, 원인={})", message, originalTopic, cause);
	}

}
