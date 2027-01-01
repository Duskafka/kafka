package com.example.kafka.seek;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class SeekTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("이미 읽은 메시지를 처음부터, 또는 특정 시각부터 다시 읽는다")
	void readAgain(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/seek/messages").param("message", "seek-1")).hasStatus2xxSuccessful();
		await().untilAsserted(() -> assertReceived(output, 1));

		assertThat(this.mvc.post().uri("/api/seek/beginning")).hasStatus2xxSuccessful();
		await().untilAsserted(() -> assertReceived(output, 2));

		assertThat(this.mvc.post().uri("/api/seek/rewind").param("seconds", "60")).hasStatus2xxSuccessful();
		await().untilAsserted(() -> assertReceived(output, 3));
	}

	private static void assertReceived(CapturedOutput output, int times) {
		assertThat(output.toString().split("\\[seek] 수신: seek-1 \\(offset=0\\)", -1)).hasSize(times + 1);
	}

}
