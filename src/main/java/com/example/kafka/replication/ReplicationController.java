package com.example.kafka.replication;

import java.util.List;
import java.util.concurrent.ExecutionException;

import com.example.kafka.replication.ReplicationService.ClusterStatus;
import com.example.kafka.replication.ReplicationService.SendResult;
import com.example.kafka.replication.ReplicationService.StoredMessage;
import org.apache.kafka.common.KafkaException;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/replication")
@Profile("cluster")
public class ReplicationController {

	private final ReplicationService service;

	public ReplicationController(ReplicationService service) {
		this.service = service;
	}

	@PostMapping
	ResponseEntity<SendResult> send(@RequestParam String message, @RequestParam(defaultValue = "all") String acks)
			throws InterruptedException {
		SendResult result = this.service.send(message, acks);
		return ResponseEntity.status(result.success() ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE).body(result);
	}

	@GetMapping("/status")
	ClusterStatus status() throws ExecutionException, InterruptedException {
		return this.service.status();
	}

	@GetMapping("/messages")
	List<StoredMessage> messages() {
		return this.service.messages();
	}

	@ExceptionHandler
	ProblemDetail handle(IllegalArgumentException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
	}

	/** 브로커가 모두 멈췄거나 새 리더를 정하는 중이면 조회할 수 없다. */
	@ExceptionHandler({ ExecutionException.class, KafkaException.class })
	ProblemDetail handle(Exception ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "브로커에서 응답을 받지 못했습니다: " + ex.getMessage());
	}

}
