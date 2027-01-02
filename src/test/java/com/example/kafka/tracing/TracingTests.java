package com.example.kafka.tracing;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import com.example.kafka.KafkaExampleTest;
import io.micrometer.tracing.exporter.FinishedSpan;
import io.micrometer.tracing.exporter.SpanReporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * 추적 기록을 Tempo로 보내는 대신 메모리에 모아서 확인한다.
 */
@KafkaExampleTest
@ActiveProfiles("tracing")
@TestPropertySource(properties = "management.tracing.export.otlp.enabled=false")
class TracingTests {

	@Autowired
	private MockMvcTester mvc;

	@Autowired
	private Spans spans;

	@Autowired
	private SdkTracerProvider tracerProvider;

	@Test
	@DisplayName("요청부터 응답까지 토픽 두 개를 거쳐도 하나의 추적으로 이어진다")
	void traceContinuesAcrossTopics() {
		assertThat(this.mvc.post().uri("/api/request-reply").contentType(MediaType.APPLICATION_JSON).content("""
				{"orderId": "trace-1", "customerId": "user-1", "product": "keyboard", "amount": 1000}
				""")).hasStatusOk();

		// 응답을 두 번 기록하지 않는지도 함께 확인한다.
		await().untilAsserted(() -> assertThat(this.spans.inTraceOf("http post /api/request-reply"))
			.extracting(FinishedSpan::getName)
			.containsExactlyInAnyOrder("http post /api/request-reply", "example.request send", "example.request process",
					"example.reply send", "example.reply process"));
	}

	@Test
	@DisplayName("한 묶음으로 받은 메시지도 하나하나 추적이 이어진다")
	void traceEveryMessageInBatch() {
		assertThat(this.mvc.post().uri("/api/batch?count=3")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(this.spans.inTraceOf("http post /api/batch"))
			.extracting(FinishedSpan::getName)
			.containsExactlyInAnyOrder("http post /api/batch", "example.batch send", "example.batch send",
					"example.batch send", "example.batch process", "example.batch process", "example.batch process"));
	}

	@Test
	@DisplayName("추적을 켜도 대시보드와 알림이 쓰는 지표 이름표는 그대로다")
	void keepMetricTags() {
		assertThat(this.mvc.post().uri("/api/errors/blocking?message=invalid")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/actuator/prometheus")).hasStatusOk()
			.bodyText()
			.containsPattern("spring_kafka_template_seconds_count\\{.*result=\"success\".*}")
			.containsPattern("spring_kafka_listener_seconds_count\\{.*exception=\"IllegalArgumentException\","
					+ "group=\"blocking-retry-group\".*result=\"failure\".*}")
			.containsPattern("spring_kafka_listener_seconds_count\\{.*exception=\"none\","
					+ "group=\"blocking-retry-dlt-group\".*result=\"success\".*}"));
		// 추적 기록은 1초마다 모아서 나온다. 아직 나오지 않은 것까지 받은 뒤에 확인한다.
		assertThat(this.tracerProvider.forceFlush().join(5, TimeUnit.SECONDS).isSuccess()).isTrue();
		assertThat(this.spans.all).extracting(FinishedSpan::getName).noneMatch((name) -> name.contains("/actuator"));
	}

	static class Spans implements SpanReporter {

		private final List<FinishedSpan> all = new CopyOnWriteArrayList<>();

		@Override
		public void report(FinishedSpan span) {
			this.all.add(span);
		}

		List<FinishedSpan> inTraceOf(String name) {
			return this.all.stream()
				.filter((span) -> span.getName().equals(name))
				.findFirst()
				.map((root) -> this.all.stream().filter((span) -> span.getTraceId().equals(root.getTraceId())).toList())
				.orElse(List.of());
		}

	}

	@TestConfiguration(proxyBeanMethods = false)
	static class SpansConfig {

		@Bean
		Spans spans() {
			return new Spans();
		}

	}

}
