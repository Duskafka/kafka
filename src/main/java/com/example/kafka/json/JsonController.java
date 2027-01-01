package com.example.kafka.json;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/json")
public class JsonController {

	private final KafkaTemplate<String, Object> jsonKafkaTemplate;

	private final KafkaTemplate<String, String> kafkaTemplate;

	public JsonController(@Qualifier(JsonKafkaConfig.TEMPLATE) KafkaTemplate<String, Object> jsonKafkaTemplate,
			KafkaTemplate<String, String> kafkaTemplate) {
		this.jsonKafkaTemplate = jsonKafkaTemplate;
		this.kafkaTemplate = kafkaTemplate;
	}

	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestBody OrderEvent order) {
		this.jsonKafkaTemplate.send(Topics.JSON, order.orderId(), order);
	}

	/** JSON이 아닌 값을 일부러 보낸다. 컨슈머가 멈추지 않고 다음 메시지를 계속 처리하는지 확인하는 용도다. */
	@PostMapping("/broken")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void sendBroken() {
		this.kafkaTemplate.send(Topics.JSON, "broken", "this is not json");
	}

}
