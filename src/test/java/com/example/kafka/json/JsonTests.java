package com.example.kafka.json;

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
class JsonTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("깨진 메시지가 있어도 그다음 JSON 객체를 정상적으로 받는다")
	void skipBrokenMessage(CapturedOutput output) {
		// 두 메시지는 서로 다른 프로듀서가 보내므로, 깨진 메시지가 먼저 처리된 것을 확인하고 다음 메시지를 보낸다.
		assertThat(this.mvc.post().uri("/api/json/broken")).hasStatus2xxSuccessful();
		await().untilAsserted(() -> assertThat(output).contains("DeserializationException"));

		assertThat(this.mvc.post().uri("/api/json").contentType(MediaType.APPLICATION_JSON).content("""
				{"orderId": "json-1", "customerId": "user-1", "product": "keyboard", "amount": 50000}
				""")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output)
			.contains("[json] 수신: OrderEvent[orderId=json-1, customerId=user-1, product=keyboard, amount=50000]"));
	}

}
