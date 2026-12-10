/*
 * Copyright 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.kafka.retrytopic;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.retry.annotation.Backoff;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

/**
 * Verify that the retry topic containers allow the back off configured for their topics.
 *
 */
@SpringJUnitConfig
class RetryTopicMaxBackOffTests {

	private static final long TWO_DAYS = Duration.ofDays(2).toMillis();

	private static final long DEFAULT_LIMIT = Duration.ofDays(1).toMillis();

	private static final long CLOCK_SKEW_TOLERANCE = Duration.ofMinutes(1).toMillis();

	@Autowired
	private KafkaListenerEndpointRegistry registry;

	@Test
	void retryContainerSubscribedToTopicsAllowsConfiguredBackOff() {
		assertThat(maxBackOff("ordersListener-retry-172800000")).isEqualTo(TWO_DAYS + CLOCK_SKEW_TOLERANCE);
		assertThat(maxBackOff("ordersListener")).isEqualTo(DEFAULT_LIMIT);
		assertThat(maxBackOff("ordersListener-dlt")).isEqualTo(DEFAULT_LIMIT);
	}

	@Test
	void retryContainerAssignedTopicPartitionsAllowsConfiguredBackOff() {
		assertThat(maxBackOff("paymentsListener-retry-172800000")).isEqualTo(TWO_DAYS + CLOCK_SKEW_TOLERANCE);
		assertThat(maxBackOff("paymentsListener")).isEqualTo(DEFAULT_LIMIT);
		assertThat(maxBackOff("paymentsListener-dlt")).isEqualTo(DEFAULT_LIMIT);
	}

	private long maxBackOff(String listenerId) {
		MessageListenerContainer container = this.registry.getListenerContainer(listenerId);
		assertThat(container).isNotNull();
		Object listener = container.getContainerProperties().getMessageListener();
		return KafkaTestUtils.getPropertyValue(listener, "maxBackoffMs", Long.class);
	}

	static class Listeners {

		@RetryableTopic(attempts = "2", backoff = @Backoff(delay = 172_800_000))
		@KafkaListener(id = "ordersListener", topics = "orders")
		void orders(String in) {
		}

		@RetryableTopic(attempts = "2", backoff = @Backoff(delay = 172_800_000))
		@KafkaListener(id = "paymentsListener", topicPartitions = @TopicPartition(topic = "payments",
				partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
		void payments(String in) {
		}

	}

	@Configuration
	@EnableKafka
	static class Config {

		@Bean
		Listeners listeners() {
			return new Listeners();
		}

		@Bean
		ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
			ConcurrentKafkaListenerContainerFactory<String, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(
					KafkaTestUtils.consumerProps("localhost:9092", "retryTopicMaxBackOff", "false")));
			factory.setAutoStartup(false);
			return factory;
		}

		@Bean
		KafkaTemplate<String, String> kafkaTemplate() {
			return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
					KafkaTestUtils.producerProps("localhost:9092")));
		}

		@Bean
		TaskScheduler sched() {
			return new ThreadPoolTaskScheduler();
		}

	}

}
