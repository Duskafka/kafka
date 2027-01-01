create table if not exists orders (
	order_id varchar(100) primary key,
	customer_id varchar(100) not null,
	product varchar(100) not null,
	amount bigint not null
);

-- Kafka로 보낼 메시지를 주문과 같은 트랜잭션으로 저장한다. sent_at이 비어 있으면 아직 보내지 않은 것이다.
create table if not exists outbox (
	id bigint generated always as identity primary key,
	message_id varchar(36) not null unique,
	topic varchar(200) not null,
	message_key varchar(100) not null,
	payload text not null,
	sent_at timestamp with time zone
);

-- 컨슈머 그룹이 이미 처리한 메시지. 기본 키가 같은 메시지를 두 번 저장하지 못하게 막는다.
create table if not exists processed_message (
	consumer_group varchar(100) not null,
	message_id varchar(36) not null,
	primary key (consumer_group, message_id)
);

-- 포인트를 적립할 때마다 한 줄씩 쌓는다. 중복 처리했다면 같은 주문이 두 줄 생긴다.
create table if not exists point_history (
	id bigint generated always as identity primary key,
	consumer_group varchar(100) not null,
	customer_id varchar(100) not null,
	order_id varchar(100) not null,
	points bigint not null
);
