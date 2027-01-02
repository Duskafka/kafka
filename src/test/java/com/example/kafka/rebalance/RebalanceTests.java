package com.example.kafka.rebalance;

import java.util.Properties;

import com.example.kafka.KafkaExampleTest;
import com.example.kafka.common.Topics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * 앱을 하나 더 띄우는 대신, 같은 그룹에 컨슈머를 하나 더 넣는다.
 */
@KafkaExampleTest
class RebalanceTests {

	private static final String ALL = "[0, 1, 2, 3, 4, 5]";

	@Autowired
	private MockMvcTester mvc;

	@Autowired
	@Qualifier(RebalanceConfig.LISTENER_FACTORY)
	private ConcurrentKafkaListenerContainerFactory<Object, Object> factory;

	@ParameterizedTest(name = "{0}: 반납하는 파티션 {1}개", quoteTextArguments = false)
	@CsvSource({ "classic, 6", "consumer, 3" })
	@DisplayName("컨슈머가 늘면 classic은 전부, consumer는 옮길 것만 반납한다")
	void newMemberTakesHalfOfPartitions(String protocol, int revoked, CapturedOutput output) {
		String group = "rebalance-" + protocol + "-group";
		awaitAssigned("app-8080-" + protocol + "-0", group, 6);
		int before = output.length();

		ConcurrentMessageListenerContainer<Object, Object> other = startOther(protocol, group);
		try {
			awaitAssigned("app-8080-" + protocol + "-0", group, 3);
			awaitAssigned("other-" + protocol + "-0", group, 3);
		}
		finally {
			other.stop();
		}

		String revokedLog = group + " 반납: ";
		assertThat(output.toString().substring(before).lines().filter((line) -> line.contains(revokedLog)).findFirst())
			.hasValueSatisfying((line) -> assertThat(line.split(revokedLog)[1].split(", ")).hasSize(revoked));
		// 나갔던 컨슈머의 몫이 돌아온다.
		await().untilAsserted(() -> assertThat(output.toString().substring(before).lines())
			.anyMatch((line) -> line.contains(group + " 새로 받음: ") && line.endsWith("현재 담당: " + ALL)));
	}

	@Test
	@DisplayName("처리가 max.poll.interval.ms보다 오래 걸리면 파티션을 빼앗기고 같은 메시지를 다시 처리한다")
	void slowConsumerIsRemovedAndRedelivered(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/rebalance/slow?message=slow-1")).hasStatus(HttpStatus.ACCEPTED);

		await().untilAsserted(() -> assertThat(output).contains(RebalanceConsumer.SLOW_GROUP + " 빼앗김: [0]")
			.containsSubsequence("처리 시작, 8초 걸림: slow-1", "처리 끝: slow-1", "처리 끝: slow-1"));
	}

	private ConcurrentMessageListenerContainer<Object, Object> startOther(String protocol, String group) {
		ConcurrentMessageListenerContainer<Object, Object> container = this.factory.createContainer(Topics.REBALANCE);
		Properties properties = new Properties();
		properties.put("group.protocol", protocol);
		container.getContainerProperties().setKafkaConsumerProperties(properties);
		container.getContainerProperties().setGroupId(group);
		container.getContainerProperties().setClientId("other-" + protocol);
		container.getContainerProperties().setConsumerRebalanceListener(null);
		container.setupMessageListener((MessageListener<Object, Object>) (record) -> {
		});
		container.start();
		return container;
	}

	private void awaitAssigned(String clientId, String group, int count) {
		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/api/rebalance/status")).hasStatusOk()
			.bodyJson()
			.extractingPath("$['" + group + "']['" + clientId + "'].length()")
			.isEqualTo(count));
	}

}
