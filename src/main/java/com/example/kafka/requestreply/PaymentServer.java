package com.example.kafka.requestreply;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

/**
 * 요청을 받아 처리하는 쪽. 실제로는 다른 서비스에 있는 코드다.
 */
@Component
public class PaymentServer {

	private static final Logger log = LoggerFactory.getLogger(PaymentServer.class);

	/** 값이 없는 @SendTo는 요청 헤더에 적힌 응답 토픽으로 반환값을 보낸다. */
	@KafkaListener(topics = Topics.REQUEST, groupId = "request-reply-server-group",
			containerFactory = JsonKafkaConfig.LISTENER_FACTORY)
	@SendTo
	PaymentResult pay(OrderEvent order) {
		log.info("[request-reply] 요청 수신: {}", order);
		if (order.amount() > 1_000_000) {
			return new PaymentResult(order.orderId(), false, "한도 초과");
		}
		return new PaymentResult(order.orderId(), true, "승인");
	}

}
