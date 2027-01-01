package com.example.kafka.outbox;

import com.example.kafka.common.OrderEvent;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 주문 금액의 1%를 포인트로 적립한다.
 */
@Service
@Profile("outbox")
public class PointService {

	private final JdbcClient jdbc;

	public PointService(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/** 받을 때마다 적립한다. 같은 메시지가 두 번 오면 포인트도 두 번 쌓인다. */
	@Transactional
	public void add(String group, OrderEvent order) {
		this.jdbc
			.sql("insert into point_history (consumer_group, customer_id, order_id, points) values (?, ?, ?, ?)")
			.params(group, order.customerId(), order.orderId(), order.amount() / 100)
			.update();
	}

	/**
	 * 처음 받은 메시지일 때만 적립한다.
	 * <p>
	 * 처리 기록과 적립을 한 트랜잭션으로 저장하는 것이 핵심이다. 따로 저장하면 그 사이에 죽었을 때 "기록은 있는데 적립은 안 된" 메시지나
	 * "적립했는데 기록이 없는" 메시지가 생긴다.
	 * @return 적립했으면 true, 이미 처리한 메시지라서 건너뛰었으면 false
	 */
	@Transactional
	public boolean addOnce(String group, String messageId, OrderEvent order) {
		int inserted = this.jdbc
			.sql("insert into processed_message (consumer_group, message_id) values (?, ?) on conflict do nothing")
			.params(group, messageId)
			.update();
		if (inserted == 0) {
			return false;
		}
		add(group, order);
		return true;
	}

}
