package com.example.kafka.streams;

import java.time.Duration;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class StreamsTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("고액 주문을 골라내고 상품별 매출을 집계한다")
	void filterAndAggregate(CapturedOutput output) {
		order("st-1", 30_000);
		order("st-2", 150_000);

		await().atMost(Duration.ofSeconds(30))
			.ignoreExceptions() // Streams가 준비되기 전에는 저장소를 조회할 수 없다
			.untilAsserted(() -> assertThat(this.mvc.get().uri("/api/streams/sales/streams-test")).hasStatusOk()
				.bodyJson()
				.extractingPath("$.total")
				.isEqualTo(180_000));
		await().untilAsserted(() -> assertThat(output).contains("[streams] 상품별 매출 변경: streams-test = 180000")
			.contains("[streams] 고액 주문: OrderEvent[orderId=st-2"));
		assertThat(output).doesNotContain("[streams] 고액 주문: OrderEvent[orderId=st-1");
	}

	private void order(String orderId, long amount) {
		assertThat(this.mvc.post().uri("/api/streams/orders").contentType(MediaType.APPLICATION_JSON).content("""
				{"orderId": "%s", "customerId": "user-1", "product": "streams-test", "amount": %d}
				""".formatted(orderId, amount))).hasStatus2xxSuccessful();
	}

}
