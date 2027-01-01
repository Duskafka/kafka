package com.example.kafka.admin;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import org.springframework.stereotype.Service;

@Service
public class TopicAdminService {

	/** 다른 예제의 토픽을 실수로 지우지 않도록, 이 접두사가 붙은 토픽만 만들고 지운다. */
	static final String PREFIX = "example.admin.";

	private final Admin admin;

	public TopicAdminService(Admin admin) {
		this.admin = admin;
	}

	public Collection<String> list() throws ExecutionException, InterruptedException {
		return this.admin.listTopics().names().get().stream().sorted().toList();
	}

	public TopicInfo describe(String name) throws ExecutionException, InterruptedException {
		TopicDescription description = this.admin.describeTopics(List.of(name)).allTopicNames().get().get(name);
		return new TopicInfo(name, description.partitions().size(), description.partitions().get(0).replicas().size());
	}

	public TopicInfo create(String name, int partitions) throws ExecutionException, InterruptedException {
		checkPrefix(name);
		// Kafka는 -1을 "브로커 기본값"으로 받아들이므로 여기서 걸러야 한다.
		if (partitions < 1) {
			throw new IllegalArgumentException("파티션 수는 1 이상이어야 합니다: " + partitions);
		}
		// 복제본 수는 브로커의 기본값(default.replication.factor)을 따른다.
		var result = this.admin.createTopics(List.of(new NewTopic(name, Optional.of(partitions), Optional.empty())));
		return new TopicInfo(name, partitions, result.replicationFactor(name).get());
	}

	public void delete(String name) throws ExecutionException, InterruptedException {
		checkPrefix(name);
		this.admin.deleteTopics(List.of(name)).all().get();
	}

	/**
	 * 컨슈머 그룹의 lag(아직 처리하지 않은 메시지 수) = 파티션의 마지막 오프셋 - 그룹이 커밋한 오프셋.
	 * 처리가 밀리고 있는지 확인하는 가장 중요한 지표다.
	 */
	public List<PartitionLag> lag(String groupId) throws ExecutionException, InterruptedException {
		Map<TopicPartition, OffsetAndMetadata> committed = this.admin.listConsumerGroupOffsets(groupId)
			.partitionsToOffsetAndMetadata()
			.get();
		Map<TopicPartition, OffsetSpec> latest = committed.keySet()
			.stream()
			.collect(Collectors.toMap((partition) -> partition, (partition) -> OffsetSpec.latest()));
		var endOffsets = this.admin.listOffsets(latest).all().get();
		return committed.entrySet().stream().map((entry) -> {
			TopicPartition partition = entry.getKey();
			long end = endOffsets.get(partition).offset();
			long current = entry.getValue().offset();
			return new PartitionLag(partition.topic(), partition.partition(), current, end, end - current);
		}).toList();
	}

	private static void checkPrefix(String name) {
		if (!name.startsWith(PREFIX)) {
			throw new IllegalArgumentException("토픽 이름은 '" + PREFIX + "'으로 시작해야 합니다: " + name);
		}
	}

	public record TopicInfo(String name, int partitions, int replicas) {
	}

	public record PartitionLag(String topic, int partition, long committedOffset, long endOffset, long lag) {
	}

}
