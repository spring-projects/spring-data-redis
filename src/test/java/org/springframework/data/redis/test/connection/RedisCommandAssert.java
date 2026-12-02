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

import java.util.List;
import java.util.stream.Collectors;

import org.assertj.core.api.AbstractAssert;

import org.springframework.util.StringUtils;

/**
 * AssertJ assertions for commands recorded by a {@link MockRedisConnection}. Patterns consist of a case-insensitive
 * command name followed by whitespace-separated argument patterns. Each argument pattern is a regular expression that
 * matches a whole argument. A single {@code *} (wildcard) matches a single argument.
 * <p>
 * Use {@link #matches(String)} to check several commands in a text block. Each line is matched independently of the
 * order in which the commands were recorded, for example:
 *
 * <pre class="code">
 * assertThat(connection).matches("""
 * 		SREM persons:firstname:rand key-1
 * 		SADD persons:firstname:Rand key-1
 * 		SADD persons:key-1:idx persons:firstname:Rand
 * 		""");
 * </pre>
 * <p>
 * The following assertions pass after recording a single {@code DEL first second} command.
 *
 * <pre class="code">
 * assertThat(connection).containsOnlyOnce("DEL first").containsExactly("DEL * second").doesNotContain("DEL second");
 * </pre>
 *
 * @author Mark Paluch
 * @see MockRedisConnection
 */
public class RedisCommandAssert extends AbstractAssert<RedisCommandAssert, List<List<String>>> {

	RedisCommandAssert(List<List<String>> commands) {
		super(commands, RedisCommandAssert.class);
	}

	/**
	 * Verify that at least one recorded command matches the pattern. A command name alone matches any arguments.
	 * Otherwise, the first argument must match in place and the remaining patterns match arguments in order, allowing
	 * gaps. For {@code MSET} and {@code MSETNX}, key-value pairs can match in any order. The same applies to field-value
	 * pairs following the key in {@code HSET} and {@code HMSET}.
	 */
	public RedisCommandAssert contains(String command) {
		return check(command, false, 1, Long.MAX_VALUE);
	}

	/**
	 * Apply {@link #contains(String)} independently to each nonblank line. Lines may match the same recorded command and
	 * may appear in any order.
	 */
	public RedisCommandAssert matches(String commands) {
		commands.lines().filter(StringUtils::hasText).forEach(this::contains);
		return this;
	}

	/**
	 * Verify that at least one recorded command matches the pattern with exactly the given arguments in order.
	 */
	public RedisCommandAssert containsExactly(String command) {
		return check(command, true, 1, Long.MAX_VALUE);
	}

	/**
	 * Verify that no recorded command matches the pattern according to {@link #contains(String)}.
	 */
	public RedisCommandAssert doesNotContain(String command) {
		return check(command, false, 0, 0);
	}

	/**
	 * Verify that exactly one recorded command matches the pattern according to {@link #contains(String)}.
	 */
	public RedisCommandAssert containsOnlyOnce(String command) {
		return check(command, false, 1, 1);
	}

	private RedisCommandAssert check(String command, boolean exact, long minimum, long maximum) {

		CommandPattern pattern = new CommandPattern(command);
		long count = actual.stream().filter(it -> pattern.matches(it, exact)).count();

		if (count < minimum || count > maximum) {
			String expected = maximum == 0 ? "no matches" : maximum == 1 ? "one match" : "at least one match";
			String recorded = actual.isEmpty() ? "(none)"
					: actual.stream().map(it -> String.join(" ", it)).collect(Collectors.joining("\n"));
			failWithMessage("Expected %s for <%s>%s, found %s.\nRecorded commands:\n%s", expected, command,
					exact ? " with exact arguments" : "", count, recorded);
		}
		return this;
	}

}
