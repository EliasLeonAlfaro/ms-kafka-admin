package com.pedidos670.ms_kafka_admin;

import org.apache.kafka.clients.admin.AdminClient;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;

@SpringBootTest
class MsKafkaAdminApplicationTests {

	@MockBean
	private AdminClient kafkaAdminClient;

	@Test
	void contextLoads() {
	}
}