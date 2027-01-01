package com.example.kafka.interceptor;

import com.example.kafka.common.Topics;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/interceptor")
public class InterceptorController {

	private final KafkaTemplate<String, String> interceptedKafkaTemplate;

	public InterceptorController(@Qualifier(InterceptorConfig.TEMPLATE) KafkaTemplate<String, String> kafkaTemplate) {
		this.interceptedKafkaTemplate = kafkaTemplate;
	}

	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message) {
		this.interceptedKafkaTemplate.send(Topics.INTERCEPTOR, message);
	}

}
