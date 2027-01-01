package com.example.kafka.outbox;

import javax.sql.DataSource;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 테스트에는 H2가 있어서, DB 설정을 끄지 않아도 메모리 DB에 접속해 통과해 버린다. 그래서 따로 확인한다.
 */
@KafkaExampleTest
class NoDatabaseTests {

	@Test
	@DisplayName("outbox 프로필을 켜지 않으면 DB 없이 실행된다")
	void startWithoutDatabase(@Autowired ObjectProvider<DataSource> dataSource) {
		assertThat(dataSource.getIfAvailable()).isNull();
	}

}
