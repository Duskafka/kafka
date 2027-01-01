package com.example.kafka.requestreply;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

import static org.assertj.core.api.Assertions.assertThat;

@KafkaExampleTest
class RequestReplyTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("요청을 보내면 처리 결과를 응답으로 받는다")
	void requestAndReply() {
		assertThat(pay("rr-1", 50_000)).hasStatusOk().bodyJson().isLenientlyEqualTo("""
				{"orderId": "rr-1", "approved": true, "reason": "승인"}
				""");
		assertThat(pay("rr-2", 2_000_000)).hasStatusOk().bodyJson().isLenientlyEqualTo("""
				{"orderId": "rr-2", "approved": false, "reason": "한도 초과"}
				""");
	}

	private MvcTestResult pay(String orderId, long amount) {
		return this.mvc.post().uri("/api/request-reply").contentType(MediaType.APPLICATION_JSON).content("""
				{"orderId": "%s", "customerId": "user-1", "product": "keyboard", "amount": %d}
				""".formatted(orderId, amount)).exchange();
	}

}
