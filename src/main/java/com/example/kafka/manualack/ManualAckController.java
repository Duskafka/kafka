package com.example.kafka.manualack;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/manual-ack")
public class ManualAckController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public ManualAckController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/** 메시지에 "retry"가 들어 있으면 컨슈머가 첫 번째 시도를 거절(nack)한다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.MANUAL_ACK, message);
	}

}
