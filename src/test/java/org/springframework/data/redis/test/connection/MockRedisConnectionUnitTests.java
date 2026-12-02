/*
 * Copyright 2026-present the original author or authors.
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
package org.springframework.data.redis.test.connection;

import static java.nio.charset.StandardCharsets.*;
import static org.assertj.core.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link MockRedisConnection}.
 *
 * @author Mark Paluch
 */
class MockRedisConnectionUnitTests {

	MockRedisConnection connection = MockRedisConnection.create();

	@Test
	void matchesEachLineIndependently() {

		connection.whenCommand("DEL").thenReturn(1L);
		connection.del(bytes("first"));
		connection.del(bytes("second"));

		assertThat(connection).matches("""
				DEL second

				DEL first
				""");
	}

	@Test
	void assertionFailuresShowTheRecordedCommandsInSequence() {

		connection.whenCommand("DEL").thenReturn(1L);
		connection.del(bytes("first"));
		connection.del(bytes("second"));
		connection.del(bytes("first"));

		String history = "Recorded commands:\nDEL first\nDEL second\nDEL first";
		assertThatExceptionOfType(AssertionError.class).isThrownBy(() -> assertThat(connection).matches("DEL first\nGET *"))
				.withMessageContaining("<GET *>").withMessageEndingWith(history);
		assertThatExceptionOfType(AssertionError.class)
				.isThrownBy(() -> assertThat(connection).containsOnlyOnce("DEL first")).withMessageContaining("found 2")
				.withMessageEndingWith(history);
		assertThatExceptionOfType(AssertionError.class).isThrownBy(() -> assertThat(connection).containsExactly("DEL"))
				.withMessageContaining("exact arguments").withMessageEndingWith(history);
	}

	@Test
	void matchesSingleArgumentsAcrossCommandInterfaces() {

		connection.whenCommand("HDEL * address\\..*").thenReturn(2L);

		assertThat(connection.hashCommands().hDel(bytes("person 1"), bytes("address.city"), bytes("address.country")))
				.isEqualTo(2L);

		assertThat(connection).contains("HDEL * address\\.country")
				.containsExactly("HDEL * address\\.city address\\.country").doesNotContain("HDEL * city");
	}

	@Test
	void adaptsStringRepliesToTheDeclaredReturnType() {

		connection.whenCommand("KEYS *").thenReturn(List.of("a", "b"));
		connection.whenCommand("SMEMBERS *").thenReturnSet("a", "a", "b");
		connection.whenCommand("LRANGE * 0 -1").thenReturnList("b", "a", "b");

		assertThat(connection.commands().keys(bytes("*"))).containsExactly(bytes("a"), bytes("b"));
		assertThat(connection.setCommands().sMembers(bytes("set"))).containsExactly(bytes("a"), bytes("b"));
		assertThat(connection.listCommands().lRange(bytes("list"), 0, -1)).containsExactly(bytes("b"), bytes("a"),
				bytes("b"));
	}

	@Test
	void matchesWholeHashEntriesInAnyOrder() {

		Map<byte[], byte[]> fields = new LinkedHashMap<>();
		fields.put(bytes("key1"), bytes("val1"));
		fields.put(bytes("key2"), bytes("val2"));
		connection.whenCommand("HMSET * key2 val2").thenReturn(null);

		connection.hMSet(bytes("hash"), fields);

		assertThat(connection).contains("HMSET * key.* val\\d").contains("HMSET * key2 val2 key1 val1")
				.contains("HMSET * * * key1 val1").doesNotContain("HMSET * key1 val2")
				.doesNotContain("HMSET * key1 val1 key1 val1").containsExactly("HMSET * key1 val1 key2 val2");

		assertThatExceptionOfType(AssertionError.class)
				.isThrownBy(() -> assertThat(connection).containsExactly("HMSET * key2 val2 key1 val1"))
				.withMessageContaining("HMSET hash key1 val1 key2 val2");
		assertThatExceptionOfType(AssertionError.class)
				.isThrownBy(() -> assertThat(connection).containsExactly("HMSET * key1 val1"));
	}

	@Test
	void recordsAndRejectsAnUnstubbedCommand() {

		assertThatExceptionOfType(AssertionError.class)
				.isThrownBy(() -> connection.execute("HDEL", bytes("hash"), bytes("field")))
				.withMessageContaining("Unstubbed Redis command: HDEL hash field");

		assertThat(connection).containsOnlyOnce("HDEL hash field");
	}

	@Test
	void wildcardConsumesOneArgument() {

		connection.whenCommand("PING *").thenReturn("OK");

		assertThat(connection.execute("PING", bytes("hello world"))).isEqualTo("OK");
		assertThatExceptionOfType(AssertionError.class).isThrownBy(() -> connection.execute("PING"))
				.withMessageContaining("Unstubbed");
		assertThat(connection).doesNotContain("PING * *");
	}

	private static byte[] bytes(String value) {
		return value.getBytes(UTF_8);
	}
}
