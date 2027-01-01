package com.example.kafka.outbox;

import java.util.List;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * outbox 테이블에 쌓인 메시지를 1초마다 읽어 Kafka로 보낸다.
 * <p>
 * 보내고 나서 "보냄"으로 표시하기 전에 애플리케이션이 죽으면 다음에 같은 메시지를 또 보낸다. 그래서 Outbox는 메시지를 잃지 않게 해
 * 주지만 중복은 막지 못한다. 중복은 받는 쪽에서 막는다. ({@link PointService} 참고)
 */
@Component
@Profile("outbox")
public class OutboxPublisher {

	private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

	private final JdbcClient jdbc;

	private final KafkaTemplate<String, String> kafkaTemplate;

	public OutboxPublisher(JdbcClient jdbc,
			@Qualifier(OutboxConfig.TEMPLATE) KafkaTemplate<String, String> kafkaTemplate) {
		this.jdbc = jdbc;
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * {@code for update}로 읽은 줄을 잠근다. 애플리케이션이 여러 대여도 한 대가 보내는 동안 나머지는 기다리므로, 같은 메시지를 함께
	 * 보내거나 순서가 바뀌지 않는다.
	 */
	@Scheduled(fixedDelay = 1000)
	@Transactional
	public void publish() {
		List<OrderMessage> messages = this.jdbc
			.sql("select message_id, topic, message_key, payload from outbox where sent_at is null order by id limit 100 for update")
			.query(OrderMessage.class)
			.list();
		for (OrderMessage message : messages) {
			try {
				this.kafkaTemplate.send(message.toRecord()).join();
			}
			catch (KafkaException | CompletionException ex) {
				// 순서를 지키려고 다음 메시지로 넘어가지 않는다. 지금까지 보낸 것만 표시하고, 나머지는 1초 뒤에 다시 보낸다.
				log.warn("[outbox] 발행 실패, 잠시 뒤 다시 시도: {} ({})", message.messageKey(), ex.getMessage());
				return;
			}
			this.jdbc.sql("update outbox set sent_at = current_timestamp where message_id = ?")
				.param(message.messageId())
				.update();
			log.info("[outbox] 발행: {} (messageId={})", message.messageKey(), message.messageId());
		}
	}

}
