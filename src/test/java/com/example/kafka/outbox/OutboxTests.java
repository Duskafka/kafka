package com.example.kafka.outbox;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * PostgreSQL 대신 메모리 DB(H2)를 PostgreSQL 호환 모드로 쓴다.
 */
@KafkaExampleTest
@ActiveProfiles("outbox")
@TestPropertySource(properties = "spring.datasource.url=jdbc:h2:mem:outbox;MODE=PostgreSQL")
class OutboxTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("바로 보낸 뒤 실패하면 주문은 없는데 메시지는 나간다")
	void directSendLeavesMessageWithoutOrder() {
		assertThat(place("/api/outbox/orders/direct", "direct-1", "direct", true))
			.hasStatus(HttpStatus.INTERNAL_SERVER_ERROR);

		await().untilAsserted(() -> assertThat(status("direct")).bodyJson().isLenientlyEqualTo("""
				{"orders": [], "naivePoints": 500, "idempotentPoints": 500}
				"""));
	}

	@Test
	@DisplayName("Outbox는 실패하면 주문도 메시지도 남기지 않고, 성공하면 둘 다 남긴다")
	void outboxKeepsOrderAndMessageTogether(CapturedOutput output) {
		assertThat(place("/api/outbox/orders", "outbox-1", "outbox", true)).hasStatus(HttpStatus.INTERNAL_SERVER_ERROR);
		assertThat(place("/api/outbox/orders", "outbox-2", "outbox", false)).hasStatus(HttpStatus.CREATED);

		// 메시지는 저장한 순서대로 나가므로, 두 번째가 처리됐다면 첫 번째는 나가지 않은 것이다.
		// 포인트가 발행 로그보다 먼저 쌓일 수 있으므로 로그도 함께 기다린다.
		await().untilAsserted(() -> {
			assertThat(status("outbox")).bodyJson().isLenientlyEqualTo("""
					{"orders": ["outbox-2"], "naivePoints": 500, "idempotentPoints": 500}
					""");
			assertThat(output).contains("[outbox] 발행: outbox-2");
		});
		assertThat(output).doesNotContain("[outbox] 발행: outbox-1");
	}

	@Test
	@DisplayName("같은 메시지가 두 번 오면 중복을 막는 그룹만 한 번 적립한다")
	void handleDuplicateOnce(CapturedOutput output) {
		assertThat(place("/api/outbox/orders", "dup-1", "dup", false)).hasStatus(HttpStatus.CREATED);
		await().untilAsserted(() -> assertThat(output).contains("[outbox] 발행: dup-1"));

		await().untilAsserted(
				() -> assertThat(this.mvc.post().uri("/api/outbox/resend").param("orderId", "dup-1"))
					.hasStatus(HttpStatus.ACCEPTED));

		await().untilAsserted(() -> assertThat(output).contains("[outbox] 중복을 막는 그룹: dup-1 이미 처리한 메시지라서 건너뜀"));
		await().untilAsserted(() -> assertThat(status("dup")).bodyJson().isLenientlyEqualTo("""
				{"orders": ["dup-1"], "naivePoints": 1000, "idempotentPoints": 500}
				"""));
	}

	@Test
	@DisplayName("같은 주문 번호는 한 번만 저장한다")
	void refuseDuplicateOrder() {
		assertThat(place("/api/outbox/orders", "same-1", "same", false)).hasStatus(HttpStatus.CREATED);
		assertThat(place("/api/outbox/orders", "same-1", "same", false)).hasStatus(HttpStatus.CONFLICT);
	}

	private MvcTestResult place(String uri, String orderId, String customerId, boolean fail) {
		return this.mvc.post()
			.uri(uri)
			.queryParam("fail", String.valueOf(fail))
			.contentType(MediaType.APPLICATION_JSON)
			.content("""
					{"orderId": "%s", "customerId": "%s", "product": "keyboard", "amount": 50000}
					""".formatted(orderId, customerId))
			.exchange();
	}

	private MvcTestResult status(String customerId) {
		return this.mvc.get().uri("/api/outbox/status").param("customerId", customerId).exchange();
	}

}
