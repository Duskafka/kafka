package com.example.kafka.rebalance;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.common.TopicPartition;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/rebalance")
public class RebalanceController {

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final Admin admin;

	public RebalanceController(KafkaTemplate<String, String> kafkaTemplate, Admin admin) {
		this.kafkaTemplate = kafkaTemplate;
		this.admin = admin;
	}

	/** 파티션마다 메시지를 하나씩 보낸다. 어느 앱의 로그에 나오는지 보면 누가 맡았는지 알 수 있다. */
	@PostMapping
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestParam String message) {
		this.kafkaTemplate.partitionsFor(Topics.REBALANCE)
			.forEach((partition) -> this.kafkaTemplate.send(Topics.REBALANCE, partition.partition(), null, message));
	}

	@PostMapping("/slow")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void sendSlow(@RequestParam String message) {
		this.kafkaTemplate.send(Topics.REBALANCE_SLOW, message);
	}

	/** 그룹마다 어느 앱이 어떤 파티션을 맡고 있는지 보여 준다. */
	@GetMapping("/status")
	Map<String, Map<String, List<Integer>>> status() throws ExecutionException, InterruptedException {
		Map<String, ConsumerGroupDescription> groups = this.admin
			.describeConsumerGroups(List.of(RebalanceConsumer.CLASSIC_GROUP, RebalanceConsumer.CONSUMER_GROUP,
					RebalanceConsumer.SLOW_GROUP))
			.all()
			.get();
		Map<String, Map<String, List<Integer>>> result = new TreeMap<>();
		groups.forEach((groupId, group) -> {
			Map<String, List<Integer>> members = new TreeMap<>();
			group.members().forEach((member) -> members.put(member.clientId(), partitions(member)));
			result.put(groupId, members);
		});
		return result;
	}

	private static List<Integer> partitions(MemberDescription member) {
		return member.assignment().topicPartitions().stream().map(TopicPartition::partition).sorted().toList();
	}

}
