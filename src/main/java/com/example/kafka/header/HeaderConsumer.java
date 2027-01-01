package com.example.kafka.header;

import java.time.Instant;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class HeaderConsumer {

	static final String TRACE_ID = "trace-id";

	private static final Logger log = LoggerFactory.getLogger(HeaderConsumer.class);

	/** 직접 넣은 헤더뿐 아니라 키, 파티션, 오프셋 같은 메타데이터도 @Header로 받을 수 있다. */
	@KafkaListener(topics = Topics.HEADER, groupId = "header-group")
	void listen(@Payload String message, @Header(TRACE_ID) String traceId,
			@Header(KafkaHeaders.RECEIVED_KEY) String key, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
			@Header(KafkaHeaders.OFFSET) long offset, @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
		log.info("[header] 수신: {} (traceId={}, key={}, partition={}, offset={}, 발행시각={})", message, traceId, key,
				partition, offset, Instant.ofEpochMilli(timestamp));
	}

}
