package com.example.kafka.errorhandling;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 실패한 메시지를 재시도 전용 토픽으로 옮기고, 원래 토픽은 다음 메시지를 바로 처리한다.
 * <p>
 * 처리가 밀리지 않는 대신 순서가 바뀔 수 있다. 순서가 중요하면 블로킹 재시도를 쓴다.
 */
@Component
public class NonBlockingRetryConsumer {

	private static final Logger log = LoggerFactory.getLogger(NonBlockingRetryConsumer.class);

	/** 총 3번 시도하고 간격은 1초, 2초로 늘어난다. 간격마다 재시도 토픽이 하나씩 자동으로 만들어진다. */
	@RetryableTopic(attempts = "3", backOff = @BackOff(delay = 1000, multiplier = 2))
	@KafkaListener(topics = Topics.NON_BLOCKING_RETRY, groupId = "non-blocking-retry-group")
	void listen(String message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
		log.info("[non-blocking-retry] 처리 시도: {} (토픽={})", message, topic);
		if (message.contains("fail")) {
			throw new IllegalStateException("일시적인 오류");
		}
		log.info("[non-blocking-retry] 처리 성공: {}", message);
	}

	@DltHandler
	void handleDlt(String message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
		log.warn("[non-blocking-retry] DLT 수신: {} (토픽={})", message, topic);
	}

}
