package com.example.kafka.sharegroup;

import com.example.kafka.common.Topics;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/share-group")
public class ShareGroupController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	public ShareGroupController(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/** "release"가 들어 있으면 한 번 돌려보낸 뒤 처리하고, "reject"가 들어 있으면 버린다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message, @RequestParam(defaultValue = "1") int count) {
		for (int i = 1; i <= count; i++) {
			this.kafkaTemplate.send(Topics.SHARE_GROUP, message + "-" + i);
		}
	}

}
