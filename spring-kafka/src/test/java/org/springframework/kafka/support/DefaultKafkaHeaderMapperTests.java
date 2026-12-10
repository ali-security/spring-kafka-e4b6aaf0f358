/*
 * Copyright 2017-2024 the original author or authors.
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

package org.springframework.kafka.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.support.DefaultKafkaHeaderMapper.NonTrustedHeaderType;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationTestUtils;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.ExecutorSubscribableChannel;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MimeType;
import org.springframework.util.MimeTypeUtils;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @author Soby Chacko
 *
 * @since 1.3
 *
 */
public class DefaultKafkaHeaderMapperTests {

	private static final AtomicBoolean STATIC_INIT_TARGET_INITIALIZED = new AtomicBoolean();

	@Test
	void testTrustedAndNot() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addToStringClasses(Bar.class.getName());
		MimeType utf8Text = new MimeType(MimeTypeUtils.TEXT_PLAIN, StandardCharsets.UTF_8);
		Message<String> message = MessageBuilder.withPayload("foo")
				.setHeader("foo", "bar".getBytes())
				.setHeader("baz", "qux")
				.setHeader("fix", new Foo())
				.setHeader("linkedMVMap", new LinkedMultiValueMap<>())
				.setHeader(MessageHeaders.REPLY_CHANNEL, new ExecutorSubscribableChannel())
				.setHeader(MessageHeaders.ERROR_CHANNEL, "errors")
				.setHeader(MessageHeaders.CONTENT_TYPE, utf8Text)
				.setHeader("simpleContentType", MimeTypeUtils.TEXT_PLAIN_VALUE)
				.setHeader("customToString", new Bar("fiz"))
				.setHeader("uri", URI.create("https://foo.bar"))
				.setHeader("intA", new int[] { 42 })
				.setHeader("longA", new long[] { 42L })
				.setHeader("floatA", new float[] { 1.0f })
				.setHeader("doubleA", new double[] { 1.0 })
				.setHeader("charA", new char[] { 'c' })
				.setHeader("boolA", new boolean[] { true })
				.setHeader("IntA", new Integer[] { 42 })
				.setHeader("LongA", new Long[] { 42L })
				.setHeader("FloatA", new Float[] { 1.0f })
				.setHeader("DoubleA", new Double[] { 1.0 })
				.setHeader("CharA", new Character[] { 'c' })
				.setHeader("BoolA", new Boolean[] { true })
				.setHeader("stringA", new String[] { "array" })
				.build();
		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(message.getHeaders(), recordHeaders);
		int expectedSize = message.getHeaders().size() - 3; // ID, Timestamp, reply channel
		assertThat(recordHeaders.toArray().length).isEqualTo(expectedSize + 1); // json_types header
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("foo")).isInstanceOf(byte[].class);
		assertThat(new String((byte[]) headers.get("foo"))).isEqualTo("bar");
		assertThat(headers.get("baz")).isEqualTo("qux");
		assertThat(headers.get("fix")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(headers.get("linkedMVMap")).isInstanceOf(LinkedMultiValueMap.class);
		assertThat(MimeType.valueOf(headers.get(MessageHeaders.CONTENT_TYPE).toString())).isEqualTo(utf8Text);
		assertThat(headers.get("simpleContentType")).isEqualTo(MimeTypeUtils.TEXT_PLAIN_VALUE);
		assertThat(headers.get(MessageHeaders.REPLY_CHANNEL)).isNull();
		assertThat(headers.get(MessageHeaders.ERROR_CHANNEL)).isEqualTo("errors");
		assertThat(headers.get("customToString")).isEqualTo("Bar [field=fiz]");
		assertThat(headers.get("uri")).isEqualTo(URI.create("https://foo.bar"));
		assertThat(headers.get("intA")).isEqualTo(new int[] { 42 });
		assertThat(headers.get("longA")).isEqualTo(new long[] { 42L });
		assertThat(headers.get("floatA")).isEqualTo(new float[] { 1.0f });
		assertThat(headers.get("doubleA")).isEqualTo(new double[] { 1.0 });
		assertThat(headers.get("charA")).isEqualTo(new char[] { 'c' });
		assertThat(headers.get("IntA")).isEqualTo(new Integer[] { 42 });
		assertThat(headers.get("LongA")).isEqualTo(new Long[] { 42L });
		assertThat(headers.get("FloatA")).isEqualTo(new Float[] { 1.0f });
		assertThat(headers.get("DoubleA")).isEqualTo(new Double[] { 1.0 });
		assertThat(headers.get("CharA")).isEqualTo(new Character[] { 'c' });
		assertThat(headers.get("stringA")).isEqualTo(new String[] { "array" });
		NonTrustedHeaderType ntht = (NonTrustedHeaderType) headers.get("fix");
		assertThat(ntht.getHeaderValue()).isNotNull();
		assertThat(ntht.getUntrustedType()).isEqualTo(Foo.class.getName());
		assertThat(headers).hasSize(expectedSize);

		mapper.addTrustedPackages(getClass().getPackage().getName());
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("foo")).isInstanceOf(byte[].class);
		assertThat(new String((byte[]) headers.get("foo"))).isEqualTo("bar");
		assertThat(headers.get("baz")).isEqualTo("qux");
		assertThat(headers.get("fix")).isEqualTo(new Foo());
		assertThat(headers).hasSize(expectedSize);
	}

	@Test
	void testDeserializedNonTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Message<String> message = MessageBuilder.withPayload("foo")
				.setHeader("fix", new Foo())
				.build();
		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(message.getHeaders(), recordHeaders);
		assertThat(recordHeaders.toArray().length).isEqualTo(2); // 1 + json_types
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("fix")).isInstanceOf(NonTrustedHeaderType.class);
		NonTrustedHeaderType ntht = (NonTrustedHeaderType) headers.get("fix");
		assertThat(ntht.getHeaderValue()).isNotNull();
		assertThat(ntht.getUntrustedType()).isEqualTo(Foo.class.getName());
		assertThat(headers).hasSize(1);

		recordHeaders = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(headers), recordHeaders);
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("fix")).isInstanceOf(NonTrustedHeaderType.class);
		ntht = (NonTrustedHeaderType) headers.get("fix");
		assertThat(ntht.getHeaderValue()).isNotNull();
		assertThat(ntht.getUntrustedType()).isEqualTo(Foo.class.getName());

		mapper.addTrustedPackages(getClass().getPackage().getName());
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("fix")).isInstanceOf(Foo.class);
	}

	@ParameterizedTest
	@ValueSource(strings = { "java.net.InetAddress", "java.net.Inet4Address", "java.net.Inet6Address",
			"java.net.InetSocketAddress" })
	void networkSideEffectTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(inboundHeaders(type), headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@Test
	void networkSideEffectTypesNotTrustedEvenWithWildcard() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(inboundHeaders("java.net.InetAddress"), headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
	}

	@ParameterizedTest
	@ValueSource(strings = { "[Ljava.net.InetAddress;", "[Ljava.net.Inet4Address;", "[Ljava.net.Inet6Address;",
			"[Ljava.net.InetSocketAddress;", "[[Ljava.net.InetAddress;", "[[Ljava.net.Inet4Address;",
			"[[[Ljava.net.InetAddress;" })
	void networkSideEffectArrayTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"host\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("host", "[\"spring.kafka.invalid\"]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
	}

	@Test
	void realInetAddressArrayTypeIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		String type = java.net.InetAddress[].class.getName();
		assertThat(type).isEqualTo("[Ljava.net.InetAddress;");
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"host\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("host", "[\"spring.kafka.invalid\"]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@ParameterizedTest
	@ValueSource(strings = { "java.net.InetAddress[]", "java.net.Inet4Address[]", "java.net.Inet6Address[]",
			"java.net.InetSocketAddress[]", "java.net.InetAddress[][]", "[Ljava.net.InetAddress[];",
			"[Ljava.net.InetAddress;[]" })
	void networkSideEffectSourceStyleArrayTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"host\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("host", "[\"spring.kafka.invalid\"]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@ParameterizedTest
	@ValueSource(strings = { "[Ljava.net.InetAddress;", "[[Ljava.net.InetAddress;", "java.net.InetAddress[]",
			"[Ljava.net.InetAddress;[]", "[L[Ljava.net.InetAddress;;", "[L[Ljava.net.InetSocketAddress;;" })
	void networkSideEffectArrayTypesNotTrustedEvenWithWildcard(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"host\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("host", "[\"spring.kafka.invalid\"]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@Test
	void networkSideEffectTypeInPropagatedNonTrustedHeaderIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Message<String> message = MessageBuilder.withPayload("foo")
				.setHeader("host", new NonTrustedHeaderType("\"127.0.0.1\"".getBytes(StandardCharsets.UTF_8),
						"java.net.InetAddress"))
				.build();
		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(message.getHeaders(), recordHeaders);
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType())
				.isEqualTo("java.net.InetAddress");

		mapper.addTrustedPackages("*");
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType())
				.isEqualTo("java.net.InetAddress");
	}

	@ParameterizedTest
	@ValueSource(strings = { "[[Ljava.lang.String;", "[[Ljava.net.URI;" })
	void benignMultiDimensionalArraysAreTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"h\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("h", "[[\"https://example.com\"]]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("h")).isNotInstanceOf(NonTrustedHeaderType.class);
	}

	@Test
	void trustedTypeArraysAreTrustedAtAnyDepth() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				"{\"uris\":\"[[Ljava.net.URI;\"}".getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("uris", "[[\"https://example.com\"]]".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("uris")).isInstanceOf(URI[][].class);
		assertThat(((URI[][]) headers.get("uris"))[0][0]).isEqualTo(URI.create("https://example.com"));
	}

	@Test
	void classTypeIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("java.lang.Class")).isFalse();
		assertThat(mapper.trusted("[Ljava.lang.Class;")).isFalse();
		assertThat(mapper.trusted("[[Ljava.lang.Class;")).isFalse();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted("java.lang.Class")).isFalse();
		assertThat(mapper.trusted("[Ljava.lang.Class;")).isFalse();
	}

	@Test
	void classTypeHeaderIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(classHeaders("java.lang.Class", "\"" + StaticInitTarget.class.getName() + "\""), headers);
		assertThat(headers.get("clazz")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("clazz")).getUntrustedType()).isEqualTo("java.lang.Class");
		assertThat(STATIC_INIT_TARGET_INITIALIZED).isFalse();
	}

	@Test
	void classTypeNotTrustedEvenWithWildcard() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(classHeaders("java.lang.Class", "\"" + StaticInitTarget.class.getName() + "\""), headers);
		assertThat(headers.get("clazz")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(STATIC_INIT_TARGET_INITIALIZED).isFalse();
	}

	@ParameterizedTest
	@ValueSource(strings = { "[Ljava.lang.Class;", "[[Ljava.lang.Class;", "java.lang.Class[]" })
	void classArrayTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		String value = "\"" + StaticInitTarget.class.getName() + "\"";
		value = type.startsWith("[[") ? "[[" + value + "]]" : "[" + value + "]";
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(classHeaders(type, value), headers);
		assertThat(headers.get("clazz")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(STATIC_INIT_TARGET_INITIALIZED).isFalse();
	}

	@Test
	void classTypeViaNonTrustedHeaderTypeIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		NonTrustedHeaderType upstream = new NonTrustedHeaderType(
				("\"" + StaticInitTarget.class.getName() + "\"").getBytes(StandardCharsets.UTF_8), "java.lang.Class");
		Headers recordHeaders = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(Collections.singletonMap("clazz", upstream)), recordHeaders);
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("clazz")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("clazz")).getUntrustedType()).isEqualTo("java.lang.Class");
		assertThat(STATIC_INIT_TARGET_INITIALIZED).isFalse();
	}

	@Test
	void memoryAllocatingTypesAreNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("org.springframework.util.ResizableByteArrayOutputStream")).isFalse();
		assertThat(mapper.trusted("org.springframework.util.ConcurrentReferenceHashMap")).isFalse();
		assertThat(mapper.trusted("[Lorg.springframework.util.ResizableByteArrayOutputStream;")).isFalse();
		assertThat(mapper.trusted("org.springframework.util.LinkedMultiValueMap")).isTrue();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted("org.springframework.util.ResizableByteArrayOutputStream")).isFalse();
		assertThat(mapper.trusted("org.springframework.util.ConcurrentReferenceHashMap")).isFalse();
	}

	@ParameterizedTest
	@ValueSource(strings = { "org.springframework.util.ResizableByteArrayOutputStream",
			"org.springframework.util.ConcurrentReferenceHashMap" })
	void memoryAllocatingTypeHeadersAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders(type, "2147483647"), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("buffer")).getUntrustedType()).isEqualTo(type);
		headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders(type, "\"2147483647\""), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
	}

	@Test
	void memoryAllocatingTypesNotTrustedEvenWithWildcard() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders("org.springframework.util.ResizableByteArrayOutputStream", "2147483647"),
				headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
	}

	@Test
	void memoryAllocatingArrayTypesAreNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders("[Lorg.springframework.util.ResizableByteArrayOutputStream;",
				"[2147483647]"), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
	}

	@Test
	void propagatedMemoryAllocatingTypeIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		String propagated = "{\"headerValue\":\"MjE0NzQ4MzY0Nw==\",\"untrustedType\":"
				+ "\"org.springframework.util.ResizableByteArrayOutputStream\"}";
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders(NonTrustedHeaderType.class.getName(), propagated), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("buffer")).getUntrustedType())
				.isEqualTo("org.springframework.util.ResizableByteArrayOutputStream");
	}

	@Test
	void propagatedMemoryAllocatingTypeWithSmallCapacityIsNeverTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		// "MTAyNA==" is the base64 encoding of "1024", a capacity small enough to be allocated
		String propagated = "{\"headerValue\":\"MTAyNA==\",\"untrustedType\":"
				+ "\"org.springframework.util.ResizableByteArrayOutputStream\"}";
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders(NonTrustedHeaderType.class.getName(), propagated), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("buffer")).getUntrustedType())
				.isEqualTo("org.springframework.util.ResizableByteArrayOutputStream");
	}

	private static RecordHeaders capacityHeaders(String type, String value) {
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"buffer\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("buffer", value.getBytes(StandardCharsets.UTF_8)));
		return recordHeaders;
	}

	private static RecordHeaders classHeaders(String type, String value) {
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"clazz\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("clazz", value.getBytes(StandardCharsets.UTF_8)));
		return recordHeaders;
	}

	@Test
	void deeplyNestedArrayTypeIsNotTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		String type = "java.lang.String" + "[]".repeat(100_000);
		assertThat(mapper.trusted(type)).isFalse();
		assertThat(mapper.trusted("[".repeat(100_000) + "Ljava.lang.String;")).isFalse();

		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(inboundHeaders(type), headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@Test
	void deeplyNestedArrayTypeNamesAreNotTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("java.lang.String" + "[]".repeat(100_000))).isFalse();
		assertThat(mapper.trusted("[".repeat(100_000) + "Ljava.lang.String;")).isFalse();
		assertThat(mapper.trusted("java.lang.String" + "[]".repeat(255))).isTrue();
		assertThat(mapper.trusted("java.lang.String" + "[]".repeat(256))).isFalse();
	}

	@ParameterizedTest
	@ValueSource(ints = { 100_000, 256 })
	void deeplyNestedMixedNotationArrayTypeIsNotTrusted(int depth) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		String type = "[L".repeat(depth) + "java.lang.String" + ";".repeat(depth);
		assertThat(mapper.trusted(type)).isFalse();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted(type)).isFalse();

		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(inboundHeaders(type), headers);
		assertThat(headers.get("host")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("host")).getUntrustedType()).isEqualTo(type);
	}

	@Test
	void mixedNotationArrayDimensionsAreCountedTogether() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("[".repeat(128) + "Ljava.lang.String;" + "[]".repeat(127))).isTrue();
		assertThat(mapper.trusted("[".repeat(128) + "Ljava.lang.String;" + "[]".repeat(128))).isFalse();
		assertThat(mapper.trusted("[".repeat(200) + "Ljava.lang.String;" + "[]".repeat(100_000))).isFalse();
		assertThat(mapper.trusted("[L".repeat(255) + "java.lang.String" + ";".repeat(255))).isTrue();
	}

	@Test
	void propagatedDeeplyNestedArrayTypeIsNotTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		String type = "java.lang.String" + "[]".repeat(100_000);
		String propagated = "{\"headerValue\":\"W10=\",\"untrustedType\":\"" + type + "\"}";
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(capacityHeaders(NonTrustedHeaderType.class.getName(), propagated), headers);
		assertThat(headers.get("buffer")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("buffer")).getUntrustedType()).isEqualTo(type);
	}

	@Test
	void arrayTypesUpToTheJvmLimitAreTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("java.lang.String" + "[]".repeat(255))).isTrue();
		assertThat(mapper.trusted("java.lang.String" + "[]".repeat(256))).isFalse();
		assertThat(mapper.trusted("[".repeat(255) + "Ljava.lang.String;")).isTrue();
		assertThat(mapper.trusted("[".repeat(256) + "Ljava.lang.String;")).isFalse();
	}

	@ParameterizedTest
	@ValueSource(strings = { "java.net.InetAddress[]", "java.net.Inet4Address[][]", "java.net.InetSocketAddress[]",
			"java.lang.Class[]", "org.springframework.util.ResizableByteArrayOutputStream[]" })
	void sourceFormArrayTypesOfUntrustedTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted(type)).isFalse();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted(type)).isFalse();
	}

	@Test
	void sourceFormArrayTypesOfUntrustedTypesAreNeverTrustedWithWildcard() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted("java.net.InetAddress[]")).isFalse();
		assertThat(mapper.trusted("java.net.Inet4Address[][]")).isFalse();
		assertThat(mapper.trusted("java.lang.Class[]")).isFalse();
		assertThat(mapper.trusted("org.springframework.util.ConcurrentReferenceHashMap[]")).isFalse();
		assertThat(mapper.trusted("java.lang.String[][]")).isTrue();
	}

	@Test
	void sourceFormArrayTypesOfTrustedTypesAreTrusted() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("java.lang.String[][]")).isTrue();
		assertThat(mapper.trusted("java.net.URI[]")).isTrue();
		assertThat(mapper.trusted("com.example.Order[]")).isFalse();
	}

	@ParameterizedTest
	@ValueSource(strings = { "java.util.Timer", "[Ljava.util.Timer;", "[[Ljava.util.Timer;", "java.util.Timer[]" })
	void threadCreatingTypesAreNeverTrusted(String type) {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted(type)).isFalse();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted(type)).isFalse();
	}

	@Test
	void threadCreatingTypesAreNeverTrustedEvenWithWildcard() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		assertThat(mapper.trusted("java.util.Timer")).isFalse();
		assertThat(mapper.trusted("[Ljava.util.Timer;")).isFalse();
		mapper.addTrustedPackages("*");
		assertThat(mapper.trusted("java.util.Timer")).isFalse();
		assertThat(mapper.trusted("[Ljava.util.Timer;")).isFalse();
		assertThat(mapper.trusted("java.util.Timer[][]")).isFalse();
		assertThat(mapper.trusted("java.util.UUID")).isTrue();
	}

	@Test
	void timerArrayHeaderIsReturnedAsNonTrustedHeaderType() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		String type = java.util.Timer[].class.getName();
		byte[] value = "[{},{},{}]".getBytes(StandardCharsets.UTF_8);
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"timers\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("timers", value));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("timers")).isInstanceOf(NonTrustedHeaderType.class);
		NonTrustedHeaderType nonTrusted = (NonTrustedHeaderType) headers.get("timers");
		assertThat(nonTrusted.getUntrustedType()).isEqualTo("[Ljava.util.Timer;");
		assertThat(nonTrusted.getHeaderValue()).isEqualTo(value);
	}

	private static RecordHeaders inboundHeaders(String type) {
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"host\":\"" + type + "\"}").getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader("host", "\"spring.kafka.invalid\"".getBytes(StandardCharsets.UTF_8)));
		return recordHeaders;
	}

	@Test
	void testMimeTypeInHeaders() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		MessageHeaders headers = new MessageHeaders(
				Collections.singletonMap("foo",
						Arrays.asList(MimeType.valueOf("application/json"), MimeType.valueOf("text/plain"))));

		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(headers, recordHeaders);
		Map<String, Object> receivedHeaders = new HashMap<>();
		mapper.toHeaders(recordHeaders, receivedHeaders);
		Object fooHeader = receivedHeaders.get("foo");
		assertThat(fooHeader).isInstanceOf(List.class);
		assertThat(fooHeader).asList().containsExactly("application/json", "text/plain");
	}

	@Test
	void testSpecificStringConvert() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Boolean> rawMappedHeaders = new HashMap<>();
		rawMappedHeaders.put("thisOnesAString", true);
		rawMappedHeaders.put("thisOnesBytes", false);
		mapper.setRawMappedHeaders(rawMappedHeaders);
		Map<String, Object> headersMap = new HashMap<>();
		headersMap.put("thisOnesAString", "foo");
		headersMap.put("thisOnesBytes", "bar");
		headersMap.put("alwaysRaw", "baz".getBytes());
		MessageHeaders headers = new MessageHeaders(headersMap);
		Headers target = new RecordHeaders();
		mapper.fromHeaders(headers, target);
		assertThat(target).containsExactlyInAnyOrder(
				new RecordHeader("thisOnesAString", "foo".getBytes()),
				new RecordHeader("thisOnesBytes", "bar".getBytes()),
				new RecordHeader("alwaysRaw", "baz".getBytes()));
		headersMap.clear();
		mapper.toHeaders(target, headersMap);
		assertThat(headersMap).contains(
				entry("thisOnesAString", "foo"),
				entry("thisOnesBytes", "bar".getBytes()),
				entry("alwaysRaw", "baz".getBytes()));
	}

	@Test
	void testJsonStringConvert() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Map<String, Boolean> rawMappedHeaders = new HashMap<>();
		rawMappedHeaders.put("thisOnesBytes", false);
		mapper.setRawMappedHeaders(rawMappedHeaders);
		Map<String, Object> headersMap = new HashMap<>();
		headersMap.put("thisOnesAString", "foo");
		headersMap.put("thisOnesBytes", "bar");
		headersMap.put("thisOnesEmpty", "");
		headersMap.put("alwaysRaw", "baz".getBytes());
		MessageHeaders headers = new MessageHeaders(headersMap);
		Headers target = new RecordHeaders();
		mapper.fromHeaders(headers, target);
		assertThat(target).containsExactlyInAnyOrder(
				new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
						("{\"thisOnesEmpty\":\"java.lang.String\","
								+ "\"thisOnesAString\":\"java.lang.String\"}").getBytes()),
				new RecordHeader("thisOnesAString", "foo".getBytes()),
				new RecordHeader("alwaysRaw", "baz".getBytes()),
				new RecordHeader("thisOnesEmpty", "".getBytes()),
				new RecordHeader("thisOnesBytes", "bar".getBytes()));
		headersMap.clear();
		target.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				("{\"thisOnesEmpty\":\"java.lang.String\","
						+ "\"thisOnesAString\":\"java.lang.String\","
						+ "\"backwardCompatible\":\"java.lang.String\"}").getBytes()));
		target.add(new RecordHeader("backwardCompatible", "\"qux\"".getBytes()));
		mapper.toHeaders(target, headersMap);
		assertThat(headersMap).contains(
				entry("thisOnesAString", "foo"),
				entry("thisOnesEmpty", ""),
				entry("thisOnesBytes", "bar".getBytes()),
				entry("alwaysRaw", "baz".getBytes()),
				entry("backwardCompatible", "qux"));
		// Now with String encoding
		mapper.setEncodeStrings(true);
		target = new RecordHeaders();
		mapper.fromHeaders(headers, target);
		assertThat(target).containsExactlyInAnyOrder(
				new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
						("{\"thisOnesEmpty\":\"java.lang.String\","
								+ "\"thisOnesAString\":\"java.lang.String\"}").getBytes()),
				new RecordHeader("thisOnesAString", "\"foo\"".getBytes()),
				new RecordHeader("thisOnesEmpty", "\"\"".getBytes()),
				new RecordHeader("alwaysRaw", "baz".getBytes()),
				new RecordHeader("thisOnesBytes", "bar".getBytes()));
	}

	@Test
	void testAlwaysStringConvert() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.setMapAllStringsOut(true);
		Map<String, Boolean> rawMappedHeaders = new HashMap<>();
		rawMappedHeaders.put("thisOnesBytes", false);
		mapper.setRawMappedHeaders(rawMappedHeaders);
		Map<String, Object> headersMap = new HashMap<>();
		headersMap.put("thisOnesAString", "foo");
		headersMap.put("thisOnesBytes", "bar");
		headersMap.put("alwaysRaw", "baz".getBytes());
		MessageHeaders headers = new MessageHeaders(headersMap);
		Headers target = new RecordHeaders();
		mapper.fromHeaders(headers, target);
		assertThat(target).containsExactlyInAnyOrder(
				new RecordHeader("thisOnesAString", "foo".getBytes()),
				new RecordHeader("thisOnesBytes", "bar".getBytes()),
				new RecordHeader("alwaysRaw", "baz".getBytes()));
		headersMap.clear();
		mapper.toHeaders(target, headersMap);
		assertThat(headersMap).contains(
				entry("thisOnesAString", "foo".getBytes()),
				entry("thisOnesBytes", "bar".getBytes()),
				entry("alwaysRaw", "baz".getBytes()));
	}

	@Test
	void deliveryAttempt() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		byte[] delivery = new byte[4];
		ByteBuffer.wrap(delivery).putInt(42);
		Headers headers = new RecordHeaders(new Header[] { new RecordHeader(KafkaHeaders.DELIVERY_ATTEMPT, delivery) });
		Map<String, Object> springHeaders = new HashMap<>();
		mapper.toHeaders(headers, springHeaders);
		assertThat(springHeaders.get(KafkaHeaders.DELIVERY_ATTEMPT)).isEqualTo(42);
		headers = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(springHeaders), headers);
		assertThat(headers.lastHeader(KafkaHeaders.DELIVERY_ATTEMPT)).isNull();
	}

	@Test
	void listenerInfo() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		Headers headers = new RecordHeaders(
				new Header[] { new RecordHeader(KafkaHeaders.LISTENER_INFO, "info".getBytes()) });
		Map<String, Object> springHeaders = new HashMap<>();
		mapper.toHeaders(headers, springHeaders);
		assertThat(springHeaders.get(KafkaHeaders.LISTENER_INFO)).isEqualTo("info");
		headers = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(springHeaders), headers);
		assertThat(headers.lastHeader(KafkaHeaders.LISTENER_INFO)).isNull();
	}

	@Test
	void inboundJson() {
		DefaultKafkaHeaderMapper outboundMapper = new DefaultKafkaHeaderMapper();
		DefaultKafkaHeaderMapper inboundMapper = DefaultKafkaHeaderMapper.forInboundOnlyWithMatchers("!fo*", "*");
		HashMap<String, Object> map = new HashMap<>();
		map.put("foo", "bar");
		map.put("foa", "bar");
		map.put("baz", "qux");
		MessageHeaders msgHeaders = new MessageHeaders(map);
		Headers headers = new RecordHeaders();
		outboundMapper.fromHeaders(msgHeaders, headers);
		headers.add(KafkaHeaders.DELIVERY_ATTEMPT, new byte[] { 0, 0, 0, 1 });
		map.clear();
		inboundMapper.toHeaders(headers, map);
		assertThat(map).doesNotContainKey("foo")
				.doesNotContainKey("foa")
				.containsKey(KafkaHeaders.DELIVERY_ATTEMPT)
				.containsKey("baz");
	}

	@Test
	void deserializationExceptionHeadersAreMappedAsNonByteArray() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();

		byte[] keyDeserExceptionBytes = SerializationTestUtils.header(true);
		Header keyHeader = SerializationTestUtils.deserializationHeader(SerializationUtils.KEY_DESERIALIZER_EXCEPTION_HEADER,
				keyDeserExceptionBytes);
		byte[] valueDeserExceptionBytes = SerializationTestUtils.header(false);
		Header valueHeader = SerializationTestUtils.deserializationHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER,
				valueDeserExceptionBytes);
		Headers headers = new RecordHeaders(
				new Header[] { keyHeader, valueHeader });
		Map<String, Object> springHeaders = new HashMap<>();
		mapper.toHeaders(headers, springHeaders);
		assertThat(springHeaders.get(SerializationUtils.KEY_DESERIALIZER_EXCEPTION_HEADER)).isEqualTo(keyHeader);
		assertThat(springHeaders.get(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER)).isEqualTo(valueHeader);

		LogAccessor logger = new LogAccessor(this.getClass());

		DeserializationException keyDeserializationException = SerializationUtils.byteArrayToDeserializationException(logger, keyHeader);
		assertThat(keyDeserExceptionBytes).containsExactly(SerializationTestUtils.header(keyDeserializationException));

		DeserializationException valueDeserializationException =
				SerializationUtils.byteArrayToDeserializationException(logger, valueHeader);
		assertThat(valueDeserExceptionBytes).containsExactly(SerializationTestUtils.header(valueDeserializationException));

		headers = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(springHeaders), headers);
		assertThat(headers.lastHeader(SerializationUtils.KEY_DESERIALIZER_EXCEPTION_HEADER)).isNull();
		assertThat(headers.lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER)).isNull();
	}

	@Test
	void inboundTypeInSubpackageOfTrustedPackageIsNotDeserialized() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		RecordHeaders recordHeaders = new RecordHeaders();
		recordHeaders.add(new RecordHeader("unit", "\"SECONDS\"".getBytes(StandardCharsets.UTF_8)));
		recordHeaders.add(new RecordHeader(DefaultKafkaHeaderMapper.JSON_TYPES,
				"{\"unit\":\"java.util.concurrent.TimeUnit\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("unit")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("unit")).getUntrustedType())
				.isEqualTo("java.util.concurrent.TimeUnit");

		mapper.addTrustedPackages("java.util.concurrent");
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("unit")).isEqualTo(TimeUnit.SECONDS);
	}

	@Test
	void inboundTypeInSubpackageOfUserTrustedPackageIsNotDeserialized() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		mapper.addTrustedPackages("org.springframework.kafka");
		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(Collections.singletonMap("fix", new Foo())), recordHeaders);
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("fix")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("fix")).getUntrustedType()).isEqualTo(Foo.class.getName());

		mapper.addTrustedPackages(getClass().getPackage().getName());
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("fix")).isEqualTo(new Foo());
	}

	@Test
	void propagatedNonTrustedTypeInSubpackageOfTrustedPackageIsNotDeserialized() {
		DefaultKafkaHeaderMapper mapper = new DefaultKafkaHeaderMapper();
		NonTrustedHeaderType upstream = new NonTrustedHeaderType("\"SECONDS\"".getBytes(StandardCharsets.UTF_8),
				"java.util.concurrent.TimeUnit");
		RecordHeaders recordHeaders = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(Collections.singletonMap("unit", upstream)), recordHeaders);
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("unit")).isInstanceOf(NonTrustedHeaderType.class);
		assertThat(((NonTrustedHeaderType) headers.get("unit")).getUntrustedType())
				.isEqualTo("java.util.concurrent.TimeUnit");

		mapper.addTrustedPackages("java.util.concurrent");
		headers = new HashMap<>();
		mapper.toHeaders(recordHeaders, headers);
		assertThat(headers.get("unit")).isEqualTo(TimeUnit.SECONDS);
	}

	public static final class Foo {

		private String bar = "bar";

		public String getBar() {
			return this.bar;
		}

		public void setBar(String bar) {
			this.bar = bar;
		}

		@Override
		public int hashCode() {
			final int prime = 31;
			int result = 1;
			result = prime * result + ((this.bar == null) ? 0 : this.bar.hashCode());
			return result;
		}

		@Override
		public boolean equals(Object obj) {
			if (this == obj) {
				return true;
			}
			if (obj == null) {
				return false;
			}
			if (getClass() != obj.getClass()) {
				return false;
			}
			Foo other = (Foo) obj;
			if (this.bar == null) {
				return other.bar == null;
			}
			else {
				return this.bar.equals(other.bar);
			}
		}

	}

	public static class Bar {

		private String field;

		public Bar() {
		}

		public Bar(String field) {
			this.field = field;
		}

		public String getField() {
			return this.field;
		}

		public void setField(String field) {
			this.field = field;
		}

		@Override
		public String toString() {
			return "Bar [field=" + this.field + "]";
		}

	}

	static class StaticInitTarget {

		static {
			STATIC_INIT_TARGET_INITIALIZED.set(true);
		}

	}

}
