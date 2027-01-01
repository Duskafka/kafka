package com.example.kafka.interceptor;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 보내는 쪽 인터셉터. 모든 메시지에 공통 헤더를 넣거나 전송 결과를 기록할 때 쓴다.
 */
public class AuditProducerInterceptor implements ProducerInterceptor<String, String> {

	static final String SENDER = "sender";

	private static final Logger log = LoggerFactory.getLogger(AuditProducerInterceptor.class);

	@Override
	public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
		record.headers().add(SENDER, "kafka-examples".getBytes(StandardCharsets.UTF_8));
		log.info("[interceptor] 전송 직전: {}", record.value());
		return record;
	}

	@Override
	public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
		if (exception != null) {
			log.error("[interceptor] 브로커 응답: 실패", exception);
			return;
		}
		log.info("[interceptor] 브로커 응답: 저장됨 (offset={})", metadata.offset());
	}

	@Override
	public void close() {
	}

	@Override
	public void configure(Map<String, ?> configs) {
	}

}
