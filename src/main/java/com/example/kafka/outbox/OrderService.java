package com.example.kafka.outbox;

import java.util.UUID;

import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 주문을 DB에 저장하고 Kafka에도 알리는 두 가지 방법.
 * <p>
 * {@code @Transactional}은 DB에만 적용된다. Kafka로 보낸 메시지는 DB 트랜잭션이 취소돼도 되돌릴 수 없다.
 */
@Service
@Profile("outbox")
public class OrderService {

	private static final Logger log = LoggerFactory.getLogger(OrderService.class);

	private final JdbcClient jdbc;

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final JsonMapper jsonMapper;

	public OrderService(JdbcClient jdbc, @Qualifier(OutboxConfig.TEMPLATE) KafkaTemplate<String, String> kafkaTemplate,
			JsonMapper jsonMapper) {
		this.jdbc = jdbc;
		this.kafkaTemplate = kafkaTemplate;
		this.jsonMapper = jsonMapper;
	}

	/**
	 * 문제가 있는 방법: 저장하고 바로 보낸다. 보낸 뒤에 실패하면 주문은 취소되지만 메시지는 이미 나갔다.
	 * <p>
	 * 커밋한 뒤에 보내도 해결되지 않는다. 커밋과 전송 사이에 죽으면 이번에는 주문만 있고 메시지가 없다.
	 */
	@Transactional
	public void placeDirectly(OrderEvent order, boolean fail) {
		save(order);
		OrderMessage message = message(order);
		this.kafkaTemplate.send(message.toRecord()).join();
		log.info("[outbox] 바로 발행: {}", order.orderId());
		failIf(fail);
	}

	/** Outbox: 메시지를 보내는 대신 주문과 같은 트랜잭션으로 저장한다. 둘 다 저장되거나 둘 다 취소된다. */
	@Transactional
	public void place(OrderEvent order, boolean fail) {
		save(order);
		OrderMessage message = message(order);
		this.jdbc
			.sql("insert into outbox (message_id, topic, message_key, payload) values (:messageId, :topic, :messageKey, :payload)")
			.paramSource(message)
			.update();
		failIf(fail);
		log.info("[outbox] 주문과 메시지 저장: {}", order.orderId());
	}

	private void save(OrderEvent order) {
		this.jdbc
			.sql("insert into orders (order_id, customer_id, product, amount) values (:orderId, :customerId, :product, :amount)")
			.paramSource(order)
			.update();
	}

	private OrderMessage message(OrderEvent order) {
		return new OrderMessage(UUID.randomUUID().toString(), Topics.OUTBOX_ORDERS, order.orderId(),
				this.jsonMapper.writeValueAsString(order));
	}

	private static void failIf(boolean fail) {
		if (fail) {
			throw new OrderFailedException();
		}
	}

	static class OrderFailedException extends RuntimeException {

		OrderFailedException() {
			super("주문을 저장한 뒤 일부러 실패했습니다. DB에 저장한 내용은 취소됩니다.");
		}

	}

}
