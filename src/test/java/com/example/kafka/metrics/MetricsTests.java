package com.example.kafka.metrics;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Grafana 대시보드가 사용하는 지표 이름과 레이블이 실제로 나오는지 확인한다. */
@KafkaExampleTest
class MetricsTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("메시지를 주고받으면 Prometheus 지표에 처리 건수와 시간이 나온다")
	void exposeKafkaMetrics() {
		assertThat(this.mvc.post().uri("/api/basic").param("message", "metrics")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/actuator/prometheus")).hasStatusOk()
			.bodyText()
			.containsPattern("spring_kafka_template_seconds_count\\{.*result=\"success\".*}")
			.containsPattern("spring_kafka_listener_seconds_count\\{.*group=\"basic-group\".*result=\"success\".*}")
			.contains("spring_kafka_listener_seconds_bucket", "http_server_requests_seconds_bucket",
					"jvm_memory_used_bytes"));
	}

	@Test
	@DisplayName("직접 만든 응답 컨테이너를 포함해 모든 리스너 지표에 컨슈머 그룹 이름이 붙는다")
	void tagEveryListenerWithGroup() {
		assertThat(this.mvc.post().uri("/api/request-reply").contentType(MediaType.APPLICATION_JSON).content("""
				{"orderId": "metrics-1", "customerId": "user-1", "product": "keyboard", "amount": 1000}
				""")).hasStatusOk();

		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/actuator/prometheus")).hasStatusOk()
			.bodyText()
			.contains("group=\"request-reply-client-group-8080\"")
			.doesNotContain("group=\"none\""));
	}

}
