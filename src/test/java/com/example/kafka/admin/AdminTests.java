package com.example.kafka.admin;

import java.util.List;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class AdminTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("토픽을 만들고 조회하고 지운다")
	void manageTopic() {
		assertThat(this.mvc.post().uri("/api/admin/topics").param("name", "example.admin.test").param("partitions", "2"))
			.hasStatus(HttpStatus.CREATED);
		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/api/admin/topics/example.admin.test")).hasStatusOk()
			.bodyJson()
			.isLenientlyEqualTo("""
					{"name": "example.admin.test", "partitions": 2, "replicas": 1}
					"""));

		assertThat(this.mvc.delete().uri("/api/admin/topics/example.admin.test")).hasStatus(HttpStatus.NO_CONTENT);
		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/api/admin/topics/example.admin.test"))
			.hasStatus(HttpStatus.NOT_FOUND));
	}

	@Test
	@DisplayName("파티션 수가 1보다 작으면 토픽을 만들지 않는다")
	void refuseInvalidPartitions() {
		for (String partitions : List.of("0", "-1")) {
			assertThat(this.mvc.post()
				.uri("/api/admin/topics")
				.param("name", "example.admin.invalid")
				.param("partitions", partitions)).hasStatus(HttpStatus.BAD_REQUEST);
		}
		assertThat(this.mvc.get().uri("/api/admin/topics/example.admin.invalid")).hasStatus(HttpStatus.NOT_FOUND);
	}

	@Test
	@DisplayName("다른 예제의 토픽은 지울 수 없다")
	void refuseToDeleteOtherTopics() {
		assertThat(this.mvc.delete().uri("/api/admin/topics/example.basic")).hasStatus(HttpStatus.BAD_REQUEST);
		assertThat(this.mvc.get().uri("/api/admin/topics/example.basic")).hasStatusOk();
	}

}
