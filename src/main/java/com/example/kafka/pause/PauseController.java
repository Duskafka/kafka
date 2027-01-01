package com.example.kafka.pause;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/listener")
public class PauseController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final KafkaListenerEndpointRegistry registry;

	public PauseController(KafkaTemplate<String, String> kafkaTemplate, KafkaListenerEndpointRegistry registry) {
		this.kafkaTemplate = kafkaTemplate;
		this.registry = registry;
	}

	@PostMapping("/messages")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.PAUSE, message);
	}

	/**
	 * 메시지를 가져오지 않지만 브로커와의 연결과 파티션 배정은 유지한다. stop()은 그룹에서 완전히 빠진다는 점이 다르다.
	 */
	@PostMapping("/pause")
	ListenerStatus pause() {
		container().pause();
		return status();
	}

	/** 멈춰 있던 동안 쌓인 메시지부터 이어서 처리한다. */
	@PostMapping("/resume")
	ListenerStatus resume() {
		container().resume();
		return status();
	}

	@GetMapping("/status")
	ListenerStatus status() {
		MessageListenerContainer container = container();
		return new ListenerStatus(container.isRunning(), container.isPauseRequested(), container.isContainerPaused());
	}

	private MessageListenerContainer container() {
		return this.registry.getListenerContainer(PauseConsumer.LISTENER_ID);
	}

	/**
	 * @param pauseRequested pause()를 호출했는지 여부
	 * @param paused 컨슈머가 실제로 멈췄는지 여부. 진행 중인 poll이 끝나야 true가 된다.
	 */
	public record ListenerStatus(boolean running, boolean pauseRequested, boolean paused) {
	}

}
