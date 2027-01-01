package com.example.kafka.replication;

import kafka.server.BrokerServer;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * compose.cluster.yaml처럼 브로커 3대와 컨트롤러 1대를 띄우고 브로커를 차례로 멈춘다.
 * <p>
 * {@code @EmbeddedKafka(count = 3)}은 컨트롤러도 3대를 띄우는데, 이때 컨트롤러가 오류를 내고 멈춰서 Kafka의 테스트 도구를 직접 쓴다.
 */
@SpringBootTest(properties = {
		// 내장 브로커의 번호는 0부터 시작한다.
		"example.replication.brokers=0,1,2",
		"spring.kafka.streams.state-dir=${java.io.tmpdir}/kafka-examples-test/${random.uuid}" })
@AutoConfigureMockMvc
@ActiveProfiles("cluster")
@ExtendWith(OutputCaptureExtension.class)
@DirtiesContext // 브로커 3대를 계속 켜 두지 않도록 끝나면 바로 정리한다
class ReplicationTests {

	@Autowired
	private MockMvcTester mvc;

	@Autowired
	private KafkaClusterTestKit cluster;

	@Test
	@DisplayName("1대가 멈추면 리더가 바뀌어 계속 동작하고, 2대가 멈추면 acks=all 전송만 거부된다")
	void surviveBrokerFailure(CapturedOutput output) {
		assertThat(status()).bodyJson().isLenientlyEqualTo("""
				{"brokers": [0, 1, 2], "leader": 0, "replicas": [0, 1, 2], "isr": [0, 1, 2]}
				""");
		assertThat(send("3대", "all")).hasStatusOk();

		broker(0).shutdown();
		await().untilAsserted(
				() -> assertThat(status()).bodyJson().extractingPath("$.isr").asArray().containsExactly(1, 2));
		assertThat(send("2대", "all")).hasStatusOk();

		// 새 리더(1번)가 아닌 2번을 멈춘다. 리더가 또 바뀌면 새 리더가 "어디까지 복제됐는지"를 늦게 알아서,
		// ISR이 다시 채워질 때까지 마지막 메시지가 보이지 않을 수 있다.
		broker(2).shutdown();
		await().untilAsserted(() -> assertThat(status()).bodyJson().isLenientlyEqualTo("""
				{"brokers": [1], "leader": 1, "isr": [1]}
				"""));
		assertThat(send("1대 all", "all")).hasStatus(HttpStatus.SERVICE_UNAVAILABLE);
		assertThat(output).contains("NOT_ENOUGH_REPLICAS");
		assertThat(send("1대 acks=1", "1")).hasStatusOk();
		// 리더에는 저장됐지만 복제되지 않아서 컨슈머는 아직 읽을 수 없다.
		assertThat(messages()).bodyJson().extractingPath("$[*].message").asArray().containsExactly("3대", "2대");

		broker(2).startup();
		await().untilAsserted(() -> assertThat(messages()).bodyJson()
			.extractingPath("$[*].message")
			.asArray()
			.containsExactly("3대", "2대", "1대 acks=1"));
		assertThat(send("복구", "all")).hasStatusOk();
	}

	@Test
	@DisplayName("acks는 0, 1, all만 받는다")
	void refuseInvalidAcks() {
		assertThat(send("잘못된 값", "2")).hasStatus(HttpStatus.BAD_REQUEST);
	}

	private MvcTestResult send(String message, String acks) {
		return this.mvc.post().uri("/api/replication").param("message", message).param("acks", acks).exchange();
	}

	private MvcTestResult status() {
		return this.mvc.get().uri("/api/replication/status").exchange();
	}

	private MvcTestResult messages() {
		return this.mvc.get().uri("/api/replication/messages").exchange();
	}

	private BrokerServer broker(int id) {
		return this.cluster.brokers().get(id);
	}

	@TestConfiguration(proxyBeanMethods = false)
	static class ClusterConfig {

		@Bean(destroyMethod = "close")
		KafkaClusterTestKit cluster() throws Exception {
			KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
					new TestKitNodes.Builder().setNumBrokerNodes(3).setNumControllerNodes(1).build())
				.setConfigProp("auto.create.topics.enable", "false")
				.setConfigProp("default.replication.factor", "3")
				.setConfigProp("min.insync.replicas", "2")
				.build();
			cluster.format();
			cluster.startup();
			cluster.waitForReadyBrokers();
			return cluster;
		}

		@Bean
		DynamicPropertyRegistrar clusterProperties(KafkaClusterTestKit cluster) {
			return (registry) -> registry.add("spring.kafka.bootstrap-servers", cluster::bootstrapServers);
		}

	}

}
