package com.example.kafka.tracing;

import io.micrometer.common.KeyValues;

import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.micrometer.KafkaListenerObservation.DefaultKafkaListenerObservationConvention;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;

/**
 * 추적을 켜면 spring-kafka가 지표의 이름표를 다른 것으로 바꾼다. 대시보드가 쓰는 group, result, exception이 사라지므로 다시 붙인다.
 */
class ListenerMetricTags extends DefaultKafkaListenerObservationConvention {

	@Override
	public KeyValues getLowCardinalityKeyValues(KafkaRecordReceiverContext context) {
		return super.getLowCardinalityKeyValues(context)
			.and("group", (context.getGroupId() != null) ? context.getGroupId() : "none")
			.and(resultTags(context.getError()));
	}

	static KeyValues resultTags(Throwable error) {
		if (error == null) {
			return KeyValues.of("result", "success", "exception", "none");
		}
		// 리스너에서 난 예외는 한 겹 싸여 있다. 추적을 껐을 때의 지표와 같도록 원래 예외의 이름을 쓴다.
		Throwable cause = (error instanceof ListenerExecutionFailedException && error.getCause() != null)
				? error.getCause() : error;
		return KeyValues.of("result", "failure", "exception", cause.getClass().getSimpleName());
	}

}
