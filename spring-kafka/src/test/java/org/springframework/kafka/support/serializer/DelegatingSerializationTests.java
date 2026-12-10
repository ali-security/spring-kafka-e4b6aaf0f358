/*
 * Copyright 2019-2022 the original author or authors.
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

package org.springframework.kafka.support.serializer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.BytesDeserializer;
import org.apache.kafka.common.serialization.BytesSerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.support.DefaultKafkaHeaderMapper;
import org.springframework.messaging.MessageHeaders;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Soby Chacko
 *
 * @since 2.3
 *
 */
public class DelegatingSerializationTests {

	@Test
	void testWithMapConfig() {
		DelegatingSerializer serializer = new DelegatingSerializer();
		Map<String, Object> configs = new HashMap<>();
		Map<String, Object> serializers = new HashMap<>();
		serializers.put("bytes", new BytesSerializer());
		serializers.put("int", IntegerSerializer.class);
		serializers.put("string", StringSerializer.class.getName());
		configs.put(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG, serializers);
		serializer.configure(configs, false);
		DelegatingDeserializer deserializer = new DelegatingDeserializer();
		Map<String, Object> deserializers = new HashMap<>();
		deserializers.put("bytes", new BytesDeserializer());
		deserializers.put("int", IntegerDeserializer.class);
		deserializers.put("string", StringDeserializer.class.getName());
		configs.put(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG, deserializers);
		deserializer.configure(configs, false);
		doTest(serializer, deserializer);
	}

	@Test
	void testWithPropertyConfig() {
		DelegatingSerializer serializer = new DelegatingSerializer();
		Map<String, Object> configs = new HashMap<>();
		configs.put(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG, "bytes:" + BytesSerializer.class.getName()
				+ ", int:" + IntegerSerializer.class.getName() + ", string: " + StringSerializer.class.getName());
		serializer.configure(configs, false);
		DelegatingDeserializer deserializer = new DelegatingDeserializer();
		configs.put(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG, "bytes:" + BytesDeserializer.class.getName()
				+ ", int:" + IntegerDeserializer.class.getName() + ", string: " + StringDeserializer.class.getName());
		deserializer.configure(configs, false);
		doTest(serializer, deserializer);
	}

	@Test
	void testWithMapConfigKeys() {
		DelegatingSerializer serializer = new DelegatingSerializer();
		Map<String, Object> configs = new HashMap<>();
		Map<String, Object> serializers = new HashMap<>();
		serializers.put("bytes", new BytesSerializer());
		serializers.put("int", IntegerSerializer.class);
		serializers.put("string", StringSerializer.class.getName());
		configs.put(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR_CONFIG, serializers);
		serializer.configure(configs, true);
		DelegatingDeserializer deserializer = new DelegatingDeserializer();
		Map<String, Object> deserializers = new HashMap<>();
		deserializers.put("bytes", new BytesDeserializer());
		deserializers.put("int", IntegerDeserializer.class);
		deserializers.put("string", StringDeserializer.class.getName());
		configs.put(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR_CONFIG, deserializers);
		deserializer.configure(configs, true);
		doTestKeys(serializer, deserializer);
	}

	@Test
	void testWithPropertyConfigKeys() {
		DelegatingSerializer serializer = new DelegatingSerializer();
		Map<String, Object> configs = new HashMap<>();
		configs.put(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR_CONFIG, "bytes:" + BytesSerializer.class.getName()
				+ ", int:" + IntegerSerializer.class.getName() + ", string: " + StringSerializer.class.getName());
		serializer.configure(configs, true);
		DelegatingDeserializer deserializer = new DelegatingDeserializer();
		configs.put(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR_CONFIG, "bytes:" + BytesDeserializer.class.getName()
				+ ", int:" + IntegerDeserializer.class.getName() + ", string: " + StringDeserializer.class.getName());
		deserializer.configure(configs, true);
		doTestKeys(serializer, deserializer);
	}

	private void doTest(DelegatingSerializer serializer, DelegatingDeserializer deserializer) {
		Headers headers = new RecordHeaders();
		headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR, "bytes".getBytes()));
		byte[] bytes = new byte[]{ 1, 2, 3, 4 };
		byte[] serialized = serializer.serialize("foo", headers, new Bytes(bytes));
		assertThat(serialized).isSameAs(bytes);
		headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR, "int".getBytes()));
		serialized = serializer.serialize("foo", headers, 42);
		assertThat(serialized).isEqualTo(new byte[]{ 0, 0, 0, 42 });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo(42);
		headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR, "string".getBytes()));
		serialized = serializer.serialize("foo", headers, "bar");
		assertThat(serialized).isEqualTo(new byte[]{ 'b', 'a', 'r' });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo("bar");

		// implicit Serdes
		headers.remove(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR);
		DelegatingSerializer spySe = spy(serializer);
		serialized = spySe.serialize("foo", headers, 42L);
		serialized = spySe.serialize("foo", headers, 42L);
		verify(spySe, times(1)).trySerdes(42L);
		assertThat(headers.lastHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR).value())
				.isEqualTo(Long.class.getName().getBytes());
		assertThat(deserializer.deserialize("topic", headers, serialized)).isSameAs(serialized);
		deserializer.addDelegate(Long.class.getName(), new LongDeserializer());
		assertThat(deserializer.deserialize("topic", headers, serialized)).isEqualTo(42L);
		assertThat(deserializer.deserialize("topic", headers, ByteBuffer.wrap(serialized))).isEqualTo(42L);

		// The DKHM will jsonize the value; test that we ignore the quotes
		MessageHeaders messageHeaders = new MessageHeaders(
				Collections.singletonMap(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR, "string"));
		new DefaultKafkaHeaderMapper().fromHeaders(messageHeaders, headers);
		assertThat(headers.lastHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR).value())
				.isEqualTo(new byte[]{ 's', 't', 'r', 'i', 'n', 'g' });
		serialized = serializer.serialize("foo", headers, "bar");
		assertThat(serialized).isEqualTo(new byte[]{ 'b', 'a', 'r' });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo("bar");
	}

	private void doTestKeys(DelegatingSerializer serializer, DelegatingDeserializer deserializer) {
		Headers headers = new RecordHeaders();
		headers.add(new RecordHeader(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR, "bytes".getBytes()));
		byte[] bytes = new byte[]{ 1, 2, 3, 4 };
		byte[] serialized = serializer.serialize("foo", headers, new Bytes(bytes));
		assertThat(serialized).isSameAs(bytes);
		headers.add(new RecordHeader(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR, "int".getBytes()));
		serialized = serializer.serialize("foo", headers, 42);
		assertThat(serialized).isEqualTo(new byte[]{ 0, 0, 0, 42 });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo(42);
		headers.add(new RecordHeader(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR, "string".getBytes()));
		serialized = serializer.serialize("foo", headers, "bar");
		assertThat(serialized).isEqualTo(new byte[]{ 'b', 'a', 'r' });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo("bar");

		// implicit Serdes
		headers.remove(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR);
		DelegatingSerializer spySe = spy(serializer);
		serialized = spySe.serialize("foo", headers, 42L);
		serialized = spySe.serialize("foo", headers, 42L);
		verify(spySe, times(1)).trySerdes(42L);
		assertThat(headers.lastHeader(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR).value())
				.isEqualTo(Long.class.getName().getBytes());
		assertThat(deserializer.deserialize("topic", headers, serialized)).isSameAs(serialized);
		deserializer.addDelegate(Long.class.getName(), new LongDeserializer());
		assertThat(deserializer.deserialize("topic", headers, serialized)).isEqualTo(42L);
		assertThat(deserializer.deserialize("topic", headers, ByteBuffer.wrap(serialized))).isEqualTo(42L);

		// The DKHM will jsonize the value; test that we ignore the quotes
		MessageHeaders messageHeaders = new MessageHeaders(
				Collections.singletonMap(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR, "string"));
		new DefaultKafkaHeaderMapper().fromHeaders(messageHeaders, headers);
		assertThat(headers.lastHeader(DelegatingSerializer.KEY_SERIALIZATION_SELECTOR).value())
				.isEqualTo(new byte[]{ 's', 't', 'r', 'i', 'n', 'g' });
		serialized = serializer.serialize("foo", headers, "bar");
		assertThat(serialized).isEqualTo(new byte[]{ 'b', 'a', 'r' });
		assertThat(deserializer.deserialize("foo", headers, serialized)).isEqualTo("bar");
	}

	@Test
	void testBadIncomingFallsBackToRawInput() {
		DelegatingDeserializer deserializer = new DelegatingDeserializer();
		Headers headers = new RecordHeaders();
		headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR, "junk".getBytes()));
		byte[] data = "payload".getBytes();
		ByteBuffer buffer = ByteBuffer.wrap(data);
		Object deserialized1 = deserializer.deserialize("topic", headers, data);
		assertThat(deserialized1).isSameAs(data);
		Object deserialized2 = deserializer.deserialize("topic", headers, buffer);
		assertThat(deserialized2).isInstanceOf(byte[].class);
		assertThat((byte[]) deserialized2).isEqualTo(data);
	}

	@Test
	@SuppressWarnings("unchecked")
	void testSelectorForSerdesTypeWithoutDelegateFallsBackToRawInput() {
		try (DelegatingDeserializer deserializer = new DelegatingDeserializer()) {
			Map<String, Deserializer<?>> delegates =
					(Map<String, Deserializer<?>>) ReflectionTestUtils.getField(deserializer, "delegates");
			assertThat(delegates).isNotNull();
			byte[] data = "payload".getBytes();
			for (Class<?> type : new Class<?>[] { String.class, Long.class, byte[].class, UUID.class,
					ByteBuffer.wrap(data).getClass() }) {
				Headers headers = new RecordHeaders();
				headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR,
						type.getName().getBytes()));
				assertThat(deserializer.deserialize("topic", headers, data)).isSameAs(data);
				Object fromBuffer = deserializer.deserialize("topic", headers, ByteBuffer.wrap(data));
				assertThat(fromBuffer).isInstanceOf(byte[].class);
				assertThat((byte[]) fromBuffer).isEqualTo(data);
			}
			assertThat(delegates).isEmpty();
		}
	}

	@Test
	void testSerdesTypesWithClassNameSelectorsFromConfig() {
		try (DelegatingSerializer serializer = new DelegatingSerializer();
				DelegatingDeserializer deserializer = new DelegatingDeserializer()) {
			deserializer.configure(Collections.singletonMap(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG,
					Long.class.getName() + ":" + LongDeserializer.class.getName() + ", "
							+ String.class.getName() + ":" + StringDeserializer.class.getName()), false);
			Headers headers = new RecordHeaders();
			byte[] serialized = serializer.serialize("topic", headers, 42L);
			assertThat(deserializer.deserialize("topic", headers, serialized)).isEqualTo(42L);
			headers = new RecordHeaders();
			serialized = serializer.serialize("topic", headers, "payload");
			assertThat(deserializer.deserialize("topic", headers, serialized)).isEqualTo("payload");
			headers = new RecordHeaders();
			serialized = serializer.serialize("topic", headers, 42);
			assertThat(deserializer.deserialize("topic", headers, serialized)).isSameAs(serialized);
		}
	}

	@Test
	void testSelectorForClassNotKnownToSerdesFallsBackToRawInput() {
		try (DelegatingDeserializer deserializer = new DelegatingDeserializer()) {
			Headers headers = new RecordHeaders();
			// testing for the IAE scenario
			headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR,
					Object.class.getName().getBytes()));
			byte[] data = "payload".getBytes();
			Object deserialized = deserializer.deserialize("topic", headers, data);
			assertThat(deserialized).isSameAs(data);
		}
	}

	@Test
	@SuppressWarnings("unchecked")
	void testUniqueBadKeysDoNotGrowDelegates() {
		try (DelegatingDeserializer deserializer = new DelegatingDeserializer()) {
			Map<String, Deserializer<?>> delegates =
					(Map<String, Deserializer<?>>) ReflectionTestUtils.getField(deserializer, "delegates");
			assertThat(delegates).isNotNull();
			int initialSize = delegates.size();
			byte[] data = "payload".getBytes();
			for (int i = 0; i < 100; i++) {
				Headers headers = new RecordHeaders();
				headers.add(new RecordHeader(DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR,
						("junk-selector-" + i).getBytes()));
				Object deserialized = deserializer.deserialize("topic", headers, data);
				assertThat(deserialized).isSameAs(data);
			}
			assertThat(delegates.size()).isEqualTo(initialSize);
		}
	}

	@Test
	void byTypeBadType() {
		DelegatingByTypeSerializer serializer = new DelegatingByTypeSerializer(Map.of(String.class,
				new StringSerializer(), byte[].class, new ByteArraySerializer()));
		byte[] foo = "foo".getBytes();
		assertThat(serializer.serialize("foo", foo)).isSameAs(foo);
		String bar = "bar";
		assertThat(serializer.serialize("foo", bar)).isEqualTo(bar.getBytes());
		assertThatExceptionOfType(SerializationException.class).isThrownBy(
						() -> serializer.serialize("foo", new Bytes(foo)))
				.withMessageMatching("No matching delegate for type: " + Bytes.class.getName()
						+ "; supported types: \\[(java.lang.String, \\[B|\\[B, java.lang.String)]");
	}

	@Test
	void assignable() {
		var delegates = new HashMap<Class<?>, Serializer<?>>();
		delegates.put(Number.class, new IntegerSerializer());
		delegates.put(byte[].class, new ByteArraySerializer());
		DelegatingByTypeSerializer serializer = new DelegatingByTypeSerializer(delegates, true);

		Integer i = 42;
		assertThat(serializer.serialize("foo", i)).isEqualTo(new byte[]{ 0, 0, 0, 42 });
		byte[] foo = "foo".getBytes();
		assertThat(serializer.serialize("foo", foo)).isSameAs(foo);
		assertThatExceptionOfType(SerializationException.class).isThrownBy(
						() -> serializer.serialize("foo", new Bytes(foo)))
				.withMessageMatching("No matching delegate for type: " + Bytes.class.getName()
						+ "; supported types: \\[(java.lang.Number, \\[B|\\[B, java.lang.Number)]");
	}

}
