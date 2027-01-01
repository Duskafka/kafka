package com.example.kafka.outbox;

import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * 같은 주문 메시지를 두 그룹이 각각 받아 포인트를 적립한다. 중복을 막지 않는 그룹과 막는 그룹의 결과를 비교한다.
 */
@Component
@Profile("outbox")
public class PointConsumer {

	static final String NAIVE_GROUP = "points-naive-group";

	static final String IDEMPOTENT_GROUP = "points-idempotent-group";

	private static final Logger log = LoggerFactory.getLogger(PointConsumer.class);

	private final PointService pointService;

	private final JsonMapper jsonMapper;

	public PointConsumer(PointService pointService, JsonMapper jsonMapper) {
		this.pointService = pointService;
		this.jsonMapper = jsonMapper;
	}

	@KafkaListener(topics = Topics.OUTBOX_ORDERS, groupId = NAIVE_GROUP)
	void naive(String payload) {
		OrderEvent order = this.jsonMapper.readValue(payload, OrderEvent.class);
		this.pointService.add(NAIVE_GROUP, order);
		log.info("[outbox] 중복을 막지 않는 그룹: {} 적립", order.orderId());
	}

	@KafkaListener(topics = Topics.OUTBOX_ORDERS, groupId = IDEMPOTENT_GROUP)
	void idempotent(@Payload String payload, @Header(OutboxConfig.MESSAGE_ID) String messageId) {
		OrderEvent order = this.jsonMapper.readValue(payload, OrderEvent.class);
		boolean added = this.pointService.addOnce(IDEMPOTENT_GROUP, messageId, order);
		log.info("[outbox] 중복을 막는 그룹: {} {}", order.orderId(), added ? "적립" : "이미 처리한 메시지라서 건너뜀");
	}

}
