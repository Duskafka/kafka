package com.example.kafka.tracing;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class NoTracingTests {

	@Test
	@DisplayName("tracing 프로필을 켜지 않으면 로그에 추적 번호 자리가 생기지 않는다")
	void keepLogFormat(@Autowired MockMvcTester mvc, CapturedOutput output) {
		assertThat(mvc.post().uri("/api/basic?message=no-trace")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains("[basic] 수신: no-trace"));
		// 추적 번호가 없으면 그 자리가 [                    ]처럼 빈칸으로 채워진다.
		assertThat(output).doesNotContainPattern("\\[ {10,}]");
	}

}
