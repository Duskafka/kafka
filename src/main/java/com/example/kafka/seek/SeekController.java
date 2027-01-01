package com.example.kafka.seek;

import java.time.Duration;
import java.time.Instant;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/seek")
@ResponseStatus(HttpStatus.ACCEPTED)
public class SeekController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final SeekConsumer consumer;

	public SeekController(KafkaTemplate<String, String> kafkaTemplate, SeekConsumer consumer) {
		this.kafkaTemplate = kafkaTemplate;
		this.consumer = consumer;
	}

	@PostMapping("/messages")
	void send(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.SEEK, message);
	}

	/** 토픽의 처음부터 다시 읽는다. */
	@PostMapping("/beginning")
	void seekToBeginning() {
		this.consumer.seekToBeginning();
	}

	/** 지정한 시간만큼 과거에 발행된 메시지부터 다시 읽는다. */
	@PostMapping("/rewind")
	void rewind(@RequestParam long seconds) {
		this.consumer.seekToTimestamp(Instant.now().minus(Duration.ofSeconds(seconds)).toEpochMilli());
	}

}
