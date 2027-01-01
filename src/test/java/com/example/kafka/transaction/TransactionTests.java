package com.example.kafka.transaction;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class TransactionTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("커밋하면 두 토픽의 메시지를 모두 받는다")
	void commit(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/transaction").param("orderId", "tx-ok")).hasStatusOk();

		await().untilAsserted(() -> assertThat(output).contains("read_committed 수신: 주문 tx-ok")
			.contains("read_committed 수신: 결제 tx-ok"));
	}

	@Test
	@DisplayName("롤백된 메시지는 read_committed 컨슈머에게 보이지 않는다")
	void rollback(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/transaction").param("orderId", "tx-fail").param("fail", "true"))
			.hasStatus(HttpStatus.CONFLICT);
		// 뒤에 보낸 메시지를 받았다면 앞의 롤백된 메시지는 이미 지나간 것이다.
		assertThat(this.mvc.post().uri("/api/transaction").param("orderId", "tx-after")).hasStatusOk();

		await().untilAsserted(() -> assertThat(output).contains("read_committed 수신: 주문 tx-after")
			.contains("read_uncommitted 수신: 주문 tx-fail"));
		assertThat(output).doesNotContain("read_committed 수신: 주문 tx-fail").doesNotContain("결제 tx-fail");
	}

	@Test
	@DisplayName("소비-처리-발행: 처리가 한 번 실패해도 결과는 한 번만 나타난다")
	void exactlyOncePipeline(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/transaction/pipeline").param("message", "retry-1")).hasStatus2xxSuccessful();
		assertThat(this.mvc.post().uri("/api/transaction/pipeline").param("message", "last")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains("[transaction] 파이프라인 결과 수신: LAST"));
		assertThat(output.toString().split("파이프라인 처리 시도: retry-1", -1)).hasSize(2 + 1);
		assertThat(output.toString().split("파이프라인 결과 수신: RETRY-1", -1)).hasSize(1 + 1);
	}

}
