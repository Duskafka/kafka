package com.example.kafka.admin;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

import com.example.kafka.admin.TopicAdminService.PartitionLag;
import com.example.kafka.admin.TopicAdminService.TopicInfo;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin")
public class AdminController {

	private final TopicAdminService service;

	public AdminController(TopicAdminService service) {
		this.service = service;
	}

	@GetMapping("/topics")
	Collection<String> list() throws ExecutionException, InterruptedException {
		return this.service.list();
	}

	@GetMapping("/topics/{name}")
	TopicInfo describe(@PathVariable String name) throws ExecutionException, InterruptedException {
		return this.service.describe(name);
	}

	@PostMapping("/topics")
	@ResponseStatus(HttpStatus.CREATED)
	TopicInfo create(@RequestParam String name, @RequestParam(defaultValue = "1") int partitions)
			throws ExecutionException, InterruptedException {
		return this.service.create(name, partitions);
	}

	@DeleteMapping("/topics/{name}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	void delete(@PathVariable String name) throws ExecutionException, InterruptedException {
		this.service.delete(name);
	}

	@GetMapping("/groups/{groupId}/lag")
	List<PartitionLag> lag(@PathVariable String groupId) throws ExecutionException, InterruptedException {
		return this.service.lag(groupId);
	}

	@ExceptionHandler
	ProblemDetail handle(IllegalArgumentException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
	}

	/** Admin 클라이언트는 실제 원인을 ExecutionException으로 감싸서 던진다. */
	@ExceptionHandler
	ProblemDetail handle(ExecutionException ex) {
		HttpStatus status = switch (ex.getCause()) {
			case UnknownTopicOrPartitionException cause -> HttpStatus.NOT_FOUND;
			case TopicExistsException cause -> HttpStatus.CONFLICT;
			case null, default -> HttpStatus.INTERNAL_SERVER_ERROR;
		};
		return ProblemDetail.forStatusAndDetail(status, String.valueOf(ex.getCause()));
	}

}
