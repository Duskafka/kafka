package com.example.kafka.avro;

import com.example.kafka.common.Topics;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/avro")
@Profile("avro")
public class AvroController {

	private final KafkaTemplate<String, OrderCreated> avroKafkaTemplate;

	public AvroController(@Qualifier(AvroConfig.TEMPLATE) KafkaTemplate<String, OrderCreated> avroKafkaTemplate) {
		this.avroKafkaTemplate = avroKafkaTemplate;
	}

	/** OrderCreated는 src/main/avro/OrderCreated.avsc에서 빌드할 때 생성되는 클래스다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String orderId, @RequestParam String product, @RequestParam long amount) {
		OrderCreated order = OrderCreated.newBuilder()
			.setOrderId(orderId)
			.setProduct(product)
			.setAmount(amount)
			.build();
		this.avroKafkaTemplate.send(Topics.AVRO, orderId, order);
	}

}
