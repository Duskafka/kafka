package com.example.kafka.header;

import java.nio.charset.StandardCharsets;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/header")
public class HeaderController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public HeaderController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/** 추적 ID처럼 본문과 상관없는 부가 정보는 헤더에 담는다. 헤더 값은 항상 byte[]다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message, @RequestParam String traceId) {
		ProducerRecord<String, String> record = new ProducerRecord<>(Topics.HEADER, "header-key", message);
		record.headers().add(HeaderConsumer.TRACE_ID, traceId.getBytes(StandardCharsets.UTF_8));
		this.kafkaTemplate.send(record);
	}

}
