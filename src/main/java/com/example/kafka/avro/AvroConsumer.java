package com.example.kafka.avro;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Profile("avro")
public class AvroConsumer {

	private static final Logger log = LoggerFactory.getLogger(AvroConsumer.class);

	@KafkaListener(topics = Topics.AVRO, groupId = "avro-group", containerFactory = AvroConfig.LISTENER_FACTORY)
	void listen(OrderCreated order) {
		log.info("[avro] 수신: orderId={}, product={}, amount={}", order.getOrderId(), order.getProduct(),
				order.getAmount());
	}

}
