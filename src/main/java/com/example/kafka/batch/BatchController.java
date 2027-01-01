package com.example.kafka.batch;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/batch")
public class BatchController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public BatchController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam(defaultValue = "12") int count) {
		for (int i = 1; i <= count; i++) {
			this.kafkaTemplate.send(Topics.BATCH, "batch-" + i);
		}
	}

}
