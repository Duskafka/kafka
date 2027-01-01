package com.example.kafka.transaction;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/transaction")
public class TransactionController {

	private final TransactionProducer producer;

	private final KafkaTemplate<String, String> kafkaTemplate;

	public TransactionController(TransactionProducer producer, KafkaTemplate<String, String> kafkaTemplate) {
		this.producer = producer;
		this.kafkaTemplate = kafkaTemplate;
	}

	/** fail=true면 주문 메시지를 보낸 뒤 예외를 던져 트랜잭션을 취소한다. */
	@PostMapping
	ResponseEntity<String> placeOrder(@RequestParam String orderId, @RequestParam(defaultValue = "false") boolean fail) {
		try {
			this.producer.placeOrder(orderId, fail);
			return ResponseEntity.ok("커밋됨");
		}
		catch (IllegalStateException ex) {
			return ResponseEntity.status(HttpStatus.CONFLICT).body("롤백됨: " + ex.getMessage());
		}
	}

	/** "retry"가 들어 있으면 첫 번째 처리가 실패하지만, 결과 토픽에는 한 번만 나타난다. */
	@PostMapping("/pipeline")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void pipeline(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.TX_PIPELINE_INPUT, message);
	}

}
