package com.example.kafka.filter;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/filter")
public class FilterController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public FilterController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/** "IMPORTANT"로 시작하는 메시지만 리스너까지 도착한다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.FILTER, message);
	}

}
