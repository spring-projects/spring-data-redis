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

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.LinkedHashSet;

import org.assertj.core.api.AssertProvider;

import org.springframework.data.redis.connection.RedisConnection;

/**
 * Test {@link RedisConnection} that records commands and returns stubbed replies. A command without a matching stub is
 * recorded and raises an {@link AssertionError}.
 * <p>
 * The following example stubs a {@code PING} reply and verifies that the command was issued once.
 *
 * <pre class="code">
 * MockRedisConnection connection = MockRedisConnection.create();
 * connection.whenCommand("PING").thenReturn("PONG");
 *
 * assertThat(connection.commands().ping()).isEqualTo("PONG");
 * assertThat(connection).containsOnlyOnce("PING");
 * </pre>
 *
 * @author Mark Paluch
 * @see RedisCommandAssert
 */
public interface MockRedisConnection extends RedisConnection, AssertProvider<RedisCommandAssert> {

	/**
	 * Create a connection with an empty command history and no stubs.
	 */
	static MockRedisConnection create() {
		return (MockRedisConnection) Proxy.newProxyInstance(MockRedisConnection.class.getClassLoader(),
				new Class<?>[] { MockRedisConnection.class }, new CommandRecorder());
	}

	/**
	 * Prepare a stub for commands matching the given pattern. The most recently configured matching stub supplies the
	 * reply.
	 *
	 * @see RedisCommandAssert#contains(String)
	 */
	CommandStub whenCommand(String pattern);

	/**
	 * Configure the reply to return each time a command matches the stub.
	 */
	interface CommandStub {

		/**
		 * Return the given reply. String replies, including collection elements, are encoded as UTF-8 when the command
		 * method expects byte arrays.
		 */
		void thenReturn(Object reply);

		/**
		 * Return the distinct members in insertion order.
		 */
		default void thenReturnSet(Object... members) {
			thenReturn(new LinkedHashSet<>(Arrays.asList(members)));
		}

		/**
		 * Return the elements in the given order, including duplicates.
		 */
		default void thenReturnList(Object... elements) {
			thenReturn(Arrays.asList(elements));
		}

	}

}
