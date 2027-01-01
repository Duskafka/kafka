package com.example.kafka.errorhandling;

import java.time.Duration;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class ErrorHandlingTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("블로킹 재시도: 3번 시도한 뒤 DLT로 보낸다")
	void blockingRetry(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/errors/blocking").param("message", "fail-1")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains(
				"[blocking-retry] DLT 수신: fail-1 (원본 토픽=example.blocking-retry, 원인=java.lang.IllegalStateException)"));
		assertThat(output.toString().split("처리 시도: fail-1", -1)).hasSize(3 + 1);
	}

	@Test
	@DisplayName("블로킹 재시도: 재시도 대상이 아닌 예외는 바로 DLT로 보낸다")
	void notRetryable(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/errors/blocking").param("message", "invalid-1")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains("[blocking-retry] DLT 수신: invalid-1"));
		assertThat(output.toString().split("처리 시도: invalid-1", -1)).hasSize(1 + 1);
	}

	@Test
	@DisplayName("논블로킹 재시도: 실패한 메시지를 기다리지 않고 다음 메시지를 먼저 처리한다")
	void nonBlockingRetry(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/errors/non-blocking").param("message", "fail-2")).hasStatus2xxSuccessful();
		assertThat(this.mvc.post().uri("/api/errors/non-blocking").param("message", "ok-2")).hasStatus2xxSuccessful();

		await().atMost(Duration.ofSeconds(20))
			.untilAsserted(() -> assertThat(output).containsSubsequence("처리 시도: fail-2 (토픽=example.non-blocking-retry)",
					"처리 성공: ok-2", "처리 시도: fail-2 (토픽=example.non-blocking-retry-retry-1000)",
					"처리 시도: fail-2 (토픽=example.non-blocking-retry-retry-2000)",
					"[non-blocking-retry] DLT 수신: fail-2 (토픽=example.non-blocking-retry-dlt)"));
	}

}
