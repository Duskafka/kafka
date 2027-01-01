package com.example.kafka.requestreply;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/request-reply")
public class RequestReplyController {

	private final ReplyingKafkaTemplate<String, OrderEvent, PaymentResult> replyingKafkaTemplate;

	public RequestReplyController(
			@Qualifier(RequestReplyConfig.TEMPLATE) ReplyingKafkaTemplate<String, OrderEvent, PaymentResult> replyingKafkaTemplate) {
		this.replyingKafkaTemplate = replyingKafkaTemplate;
	}

	/** 10초 안에 응답이 없으면 KafkaReplyTimeoutException으로 끝난다. */
	@PostMapping
	CompletableFuture<PaymentResult> pay(@RequestBody OrderEvent order) {
		ProducerRecord<String, OrderEvent> request = new ProducerRecord<>(Topics.REQUEST, order.orderId(), order);
		return this.replyingKafkaTemplate.sendAndReceive(request, Duration.ofSeconds(10))
			.thenApply(ConsumerRecord::value);
	}

}
