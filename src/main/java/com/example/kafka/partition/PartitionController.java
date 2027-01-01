package com.example.kafka.partition;

import java.util.List;

import com.example.kafka.partition.PartitionProducer.SentMessage;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/partition")
public class PartitionController {

	private final PartitionProducer producer;

	public PartitionController(PartitionProducer producer) {
		this.producer = producer;
	}

	/** 키마다 메시지를 count개씩 보내고, 각각 어느 파티션에 저장됐는지 돌려준다. */
	@PostMapping
	List<SentMessage> send(@RequestParam List<String> keys, @RequestParam(defaultValue = "3") int count) {
		return this.producer.send(keys, count);
	}

}
