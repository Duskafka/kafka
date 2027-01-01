package com.example.kafka.transaction;

import com.example.kafka.common.Topics;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class TransactionProducer {

	private final KafkaTemplate<String, String> transactionalKafkaTemplate;

	public TransactionProducer(@Qualifier(TransactionConfig.TEMPLATE) KafkaTemplate<String, String> kafkaTemplate) {
		this.transactionalKafkaTemplate = kafkaTemplate;
	}

	/**
	 * 두 토픽에 보내는 메시지를 하나로 묶는다. 중간에 예외가 나면 둘 다 취소된다.
	 * <p>
	 * 취소된 메시지도 토픽에는 남는다. 컨슈머가 isolation.level=read_committed로 읽어야 보이지 않는다.
	 */
	public void placeOrder(String orderId, boolean fail) {
		this.transactionalKafkaTemplate.executeInTransaction((operations) -> {
			operations.send(Topics.TX_ORDERS, orderId, "주문 " + orderId);
			if (fail) {
				operations.flush(); // 첫 메시지가 브로커까지 간 뒤에 실패하는 상황을 만든다
				throw new IllegalStateException("결제 메시지를 보내기 전에 실패: " + orderId);
			}
			operations.send(Topics.TX_PAYMENTS, orderId, "결제 " + orderId);
			return null;
		});
	}

}
