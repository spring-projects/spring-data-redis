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

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

import org.springframework.util.Assert;

class CommandPattern {

	private final String name;
	private final List<Pattern> arguments;

	CommandPattern(String command) {

		Assert.hasText(command, "Command must contain text");
		String[] tokens = command.strip().split("\\s+");
		name = tokens[0];
		arguments = Arrays.stream(tokens).skip(1)
				.map(token -> token.equals("*") ? Pattern.compile(".*", Pattern.DOTALL) : Pattern.compile(token)).toList();
	}

	boolean matches(List<String> command, boolean exact) {

		List<String> actual = command.subList(1, command.size());
		if (!name.equalsIgnoreCase(command.get(0)) || arguments.size() > actual.size()) {
			return false;
		}

		if (exact) {
			if (arguments.size() != actual.size()) {
				return false;
			}
			for (int i = 0; i < arguments.size(); i++) {
				if (!matches(i, actual.get(i))) {
					return false;
				}
			}
			return true;
		}

		if (arguments.isEmpty()) {
			return true;
		}
		if (name.equalsIgnoreCase("MSET") || name.equalsIgnoreCase("MSETNX")) {
			return matchesPairs(actual, 0, 0, new boolean[actual.size()]);
		}
		if (!matches(0, actual.get(0))) {
			return false;
		}
		if (name.equalsIgnoreCase("HMSET") || name.equalsIgnoreCase("HSET")) {
			return matchesPairs(actual, 1, 1, new boolean[actual.size()]);
		}

		int next = 1;
		for (int i = 1; i < actual.size() && next < arguments.size(); i++) {
			if (matches(next, actual.get(i))) {
				next++;
			}
		}
		return next == arguments.size();
	}

	private boolean matchesPairs(List<String> actual, int start, int next, boolean[] used) {

		if (next == arguments.size()) {
			return true;
		}
		for (int i = start; i + 1 < actual.size(); i += 2) {
			if (!used[i] && matches(next, actual.get(i))) {
				if (next + 1 == arguments.size()) {
					return true;
				}
				if (matches(next + 1, actual.get(i + 1))) {
					used[i] = true;
					if (matchesPairs(actual, start, next + 2, used)) {
						return true;
					}
					used[i] = false;
				}
			}
		}
		return false;
	}

	private boolean matches(int index, String value) {
		return arguments.get(index).matcher(value).matches();
	}
}
