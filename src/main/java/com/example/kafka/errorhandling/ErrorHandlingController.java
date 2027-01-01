package com.example.kafka.errorhandling;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/errors")
public class ErrorHandlingController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public ErrorHandlingController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/** "fail"이 들어 있으면 재시도 후 DLT로, "invalid"가 들어 있으면 재시도 없이 DLT로 간다. */
	@PostMapping("/blocking")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void sendBlocking(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.BLOCKING_RETRY, message);
	}

	/** "fail"이 들어 있으면 재시도 토픽을 거쳐 DLT로 간다. */
	@PostMapping("/non-blocking")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void sendNonBlocking(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.NON_BLOCKING_RETRY, message);
	}

}
