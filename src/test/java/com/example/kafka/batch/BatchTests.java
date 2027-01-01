package com.example.kafka.batch;

import java.util.List;
import java.util.regex.Pattern;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class BatchTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("여러 메시지를 최대 5개씩 묶어서 받는다")
	void receiveInBatches(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/batch").param("count", "12")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> {
			List<Integer> sizes = Pattern.compile("\\[batch] (\\d+)건 수신")
				.matcher(output)
				.results()
				.map((match) -> Integer.valueOf(match.group(1)))
				.toList();
			assertThat(sizes.stream().mapToInt(Integer::intValue).sum()).isEqualTo(12);
			// 5는 최대 개수일 뿐이라 [4, 4, 4]처럼 나뉠 수도 있다.
			assertThat(sizes).allMatch((size) -> size <= 5).anyMatch((size) -> size > 1);
		});
	}

}
