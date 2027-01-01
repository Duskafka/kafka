package com.example.kafka.outbox;

import java.util.List;
import java.util.concurrent.CompletionException;

import com.example.kafka.common.OrderEvent;
import com.example.kafka.outbox.OrderService.OrderFailedException;

import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/outbox")
@Profile("outbox")
public class OutboxController {

	private final OrderService orderService;

	private final JdbcClient jdbc;

	public OutboxController(OrderService orderService, JdbcClient jdbc) {
		this.orderService = orderService;
		this.jdbc = jdbc;
	}

	@PostMapping("/orders/direct")
	@ResponseStatus(HttpStatus.CREATED)
	void placeDirectly(@RequestBody OrderEvent order, @RequestParam(defaultValue = "false") boolean fail) {
		this.orderService.placeDirectly(order, fail);
	}

	@PostMapping("/orders")
	@ResponseStatus(HttpStatus.CREATED)
	void place(@RequestBody OrderEvent order, @RequestParam(defaultValue = "false") boolean fail) {
		this.orderService.place(order, fail);
	}

	/** "보냄" 표시를 지워서 같은 메시지를 한 번 더 보내게 한다. 보낸 직후에 애플리케이션이 죽어서 표시하지 못한 것과 같은 상황이다. */
	@PostMapping("/resend")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void resend(@RequestParam String orderId) {
		int updated = this.jdbc.sql("update outbox set sent_at = null where message_key = ? and sent_at is not null")
			.param(orderId)
			.update();
		if (updated == 0) {
			throw new ResponseStatusException(HttpStatus.NOT_FOUND, "outbox에 이미 보낸 메시지가 없습니다: " + orderId);
		}
	}

	@GetMapping("/status")
	Status status(@RequestParam String customerId) {
		List<String> orders = this.jdbc.sql("select order_id from orders where customer_id = ? order by order_id")
			.param(customerId)
			.query(String.class)
			.list();
		long unsent = this.jdbc.sql("select count(*) from outbox where sent_at is null").query(Long.class).single();
		return new Status(orders, unsent, points(PointConsumer.NAIVE_GROUP, customerId),
				points(PointConsumer.IDEMPOTENT_GROUP, customerId));
	}

	private long points(String group, String customerId) {
		return this.jdbc
			.sql("select coalesce(sum(points), 0) from point_history where consumer_group = ? and customer_id = ?")
			.params(group, customerId)
			.query(Long.class)
			.single();
	}

	@ExceptionHandler
	ProblemDetail handle(OrderFailedException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, ex.getMessage());
	}

	@ExceptionHandler
	ProblemDetail handle(DuplicateKeyException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "이미 있는 주문 번호입니다.");
	}

	/** 바로 보내는 방법은 Kafka가 멈추면 주문도 받지 못한다. */
	@ExceptionHandler({ KafkaException.class, CompletionException.class })
	ProblemDetail handle(Exception ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
				"Kafka로 보내지 못해 주문을 취소했습니다: " + ex.getMessage());
	}

	/**
	 * @param orders DB에 저장된 주문
	 * @param unsent 아직 Kafka로 보내지 않은 메시지 수
	 * @param naivePoints 중복을 막지 않는 그룹이 적립한 포인트
	 * @param idempotentPoints 중복을 막는 그룹이 적립한 포인트
	 */
	public record Status(List<String> orders, long unsent, long naivePoints, long idempotentPoints) {
	}

}
