package com.example.kafka.replication;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@Profile("cluster")
public class ReplicationService {

	private static final Logger log = LoggerFactory.getLogger(ReplicationService.class);

	private static final TopicPartition PARTITION = new TopicPartition(Topics.REPLICATION, 0);

	private final KafkaTemplate<String, String> acks0;

	private final KafkaTemplate<String, String> acks1;

	private final KafkaTemplate<String, String> acksAll;

	private final ConsumerFactory<String, String> consumerFactory;

	private final Admin admin;

	public ReplicationService(@Qualifier(ReplicationConfig.ACKS_0) KafkaTemplate<String, String> acks0,
			@Qualifier(ReplicationConfig.ACKS_1) KafkaTemplate<String, String> acks1,
			@Qualifier(ReplicationConfig.ACKS_ALL) KafkaTemplate<String, String> acksAll,
			ConsumerFactory<String, String> consumerFactory, Admin admin) {
		this.acks0 = acks0;
		this.acks1 = acks1;
		this.acksAll = acksAll;
		this.consumerFactory = consumerFactory;
		this.admin = admin;
	}

	/** 결과를 비교하려고 브로커의 응답을 기다린다. */
	public SendResult send(String message, String acks) throws InterruptedException {
		KafkaTemplate<String, String> template = switch (acks) {
			case "0" -> this.acks0;
			case "1" -> this.acks1;
			case "all" -> this.acksAll;
			default -> throw new IllegalArgumentException("acks는 0, 1, all 중 하나여야 합니다: " + acks);
		};
		SendResult result;
		try {
			// acks=0이면 저장된 위치를 알 수 없어서 오프셋이 항상 -1이다.
			long offset = template.send(Topics.REPLICATION, message).get().getRecordMetadata().offset();
			result = new SendResult(acks, true, offset, null);
		}
		catch (ExecutionException | KafkaException ex) {
			Throwable cause = rootCause(ex);
			result = new SendResult(acks, false, null, cause.getClass().getSimpleName() + ": " + cause.getMessage());
		}
		log.info("[replication] 전송 {}: {} (acks={}, offset={})", result.success() ? "성공" : "실패", message, acks,
				result.offset());
		return result;
	}

	public ClusterStatus status() throws ExecutionException, InterruptedException {
		var nodes = this.admin.describeCluster().nodes();
		var topic = this.admin.describeTopics(List.of(Topics.REPLICATION)).allTopicNames();
		TopicPartitionInfo partition = topic.get().get(Topics.REPLICATION).partitions().get(0);
		return new ClusterStatus(ids(nodes.get()), (partition.leader() != null) ? partition.leader().id() : null,
				ids(partition.replicas()), ids(partition.isr()));
	}

	/**
	 * 토픽을 처음부터 끝까지 읽는다. 그룹에 속하지 않고 파티션을 직접 지정하므로 다른 컨슈머에 영향을 주지 않는다.
	 * <p>
	 * 컨슈머는 충분히 복제된 메시지까지만 읽을 수 있다. 리더에만 있는 메시지는 여기에 나오지 않는다.
	 */
	public List<StoredMessage> messages() {
		try (Consumer<String, String> consumer = this.consumerFactory.createConsumer()) {
			consumer.assign(List.of(PARTITION));
			consumer.seekToBeginning(List.of(PARTITION));
			// 시작 위치를 찾는다. 리더가 없으면 여기서 TimeoutException이 난다.
			consumer.position(PARTITION, Duration.ofSeconds(10));
			// 마지막 위치를 미리 묻지 않고, 1초 동안 새 메시지가 없으면 끝으로 본다.
			// 리더가 바뀐 뒤 ISR이 부족하면 브로커가 마지막 위치(endOffsets)를 알려 주지 않기 때문이다.
			List<StoredMessage> messages = new ArrayList<>();
			ConsumerRecords<String, String> records;
			do {
				records = consumer.poll(Duration.ofSeconds(1));
				records.forEach((record) -> messages.add(new StoredMessage(record.offset(), record.value())));
			}
			while (!records.isEmpty());
			return messages;
		}
	}

	private static List<Integer> ids(Collection<Node> nodes) {
		return nodes.stream().map(Node::id).sorted().toList();
	}

	private static Throwable rootCause(Throwable ex) {
		Throwable cause = ex;
		while (cause.getCause() != null) {
			cause = cause.getCause();
		}
		return cause;
	}

	public record SendResult(String acks, boolean success, @Nullable Long offset, @Nullable String error) {
	}

	/**
	 * @param brokers 살아 있는 브로커
	 * @param leader 읽기와 쓰기를 맡은 브로커. 맡을 브로커가 없으면 null
	 * @param replicas 복제본을 두기로 한 브로커
	 * @param isr 복제본 중에서 리더를 잘 따라잡고 있는 것(In-Sync Replicas)
	 */
	public record ClusterStatus(List<Integer> brokers, @Nullable Integer leader, List<Integer> replicas,
			List<Integer> isr) {
	}

	public record StoredMessage(long offset, String message) {
	}

}
