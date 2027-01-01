package com.example.kafka.partition;

import java.util.List;
import java.util.stream.Collectors;

import com.example.kafka.KafkaExampleTest;
import com.example.kafka.partition.PartitionProducer.SentMessage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class PartitionTests {

	@Autowired
	private MockMvcTester mvc;

	@Autowired
	private PartitionProducer producer;

	@Test
	@DisplayName("키가 같으면 같은 파티션에 순서대로 저장된다")
	void sameKeyGoesToSamePartition() {
		List<SentMessage> sent = this.producer.send(List.of("user-1", "user-2", "user-4", "user-8"), 5);

		assertThat(sent).hasSize(20);
		assertThat(sent.stream().collect(Collectors.groupingBy(SentMessage::key)).values()).allSatisfy((messages) -> {
			assertThat(messages).extracting(SentMessage::partition).containsOnly(messages.get(0).partition());
			assertThat(messages).extracting(SentMessage::offset).isSorted();
		});
		assertThat(sent).extracting(SentMessage::partition).as("여러 파티션에 나뉘어야 한다").contains(0, 1, 2);
	}

	@Test
	@DisplayName("컨슈머 그룹이 다르면 같은 메시지를 각각 모두 받는다")
	void eachGroupReceivesEveryMessage(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/partition").param("keys", "group-a", "group-b").param("count", "1"))
			.hasStatusOk();

		await().untilAsserted(() -> assertThat(output).contains("[partition] 주문 그룹: group-a-1")
			.contains("[partition] 주문 그룹: group-b-1")
			.contains("[partition] 분석 그룹: group-a-1")
			.contains("[partition] 분석 그룹: group-b-1"));
	}

}
