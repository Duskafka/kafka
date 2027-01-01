package com.example.kafka.filter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;

@Configuration(proxyBeanMethods = false)
public class FilterConfig {

	static final String IMPORTANT_ONLY = "importantOnlyFilter";

	private static final Logger log = LoggerFactory.getLogger(FilterConfig.class);

	/**
	 * true를 반환하면 메시지를 <b>버린다</b>. 버린 메시지도 처리한 것으로 보고 커밋된다.
	 * <p>
	 * defaultCandidate = false가 아니면 Spring Boot가 이 필터를 모든 리스너에 적용한다.
	 */
	@Bean(name = IMPORTANT_ONLY, defaultCandidate = false)
	RecordFilterStrategy<String, String> importantOnlyFilter() {
		return (record) -> {
			boolean discard = !record.value().startsWith("IMPORTANT");
			if (discard) {
				log.info("[filter] 제외: {}", record.value());
			}
			return discard;
		};
	}

}
