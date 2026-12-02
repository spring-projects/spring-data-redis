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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.core.ResolvableType;
import org.springframework.data.redis.connection.RedisCommandsProvider;
import org.springframework.data.redis.core.RedisCommand;

class CommandRecorder implements InvocationHandler {

	private final List<List<String>> commands = new ArrayList<>();
	private final List<Stub> stubs = new ArrayList<>();

	@Override
	public Object invoke(Object proxy, Method method, Object[] args) {

		if (method.getDeclaringClass() == RedisCommandsProvider.class) {
			return proxy;
		}

		return switch (method.getName()) {
			case "whenCommand" -> stub((String) args[0]);
			case "assertThat" -> new RedisCommandAssert(commands);
			case "equals" -> proxy == args[0];
			case "hashCode" -> System.identityHashCode(proxy);
			case "toString" -> "MockRedisConnection";
			case "close" -> null;
			case "isPipelined", "isQueueing", "isClosed" -> false;
			default -> execute(method, args);
		};
	}

	private MockRedisConnection.CommandStub stub(String expression) {
		CommandPattern pattern = new CommandPattern(expression);
		return reply -> stubs.add(0, new Stub(pattern, reply));
	}

	private Object execute(Method method, Object[] args) {

		List<String> command = new ArrayList<>();
		if (method.getName().equals("execute")) {
			command.add(((String) args[0]).toUpperCase(Locale.ROOT));
			append(command, args[1]);
		} else {
			RedisCommand name = method.getName().equals("geoRemove") ? RedisCommand.ZREM
					: RedisCommand.failsafeCommandLookup(method.getName());
			if (name == RedisCommand.UNKNOWN) {
				throw new UnsupportedOperationException("Unsupported connection method: " + method.getName());
			}
			String verb = name.name();
			if (verb.startsWith("JSON_")) {
				command.add(verb.replace('_', '.'));
			} else if (verb.startsWith("CONFIG_") || verb.startsWith("CLIENT_") || verb.startsWith("SCRIPT_")
					|| verb.startsWith("FUNCTION_")) {
				command.addAll(List.of(verb.split("_", 2)));
			} else {
				command.add(verb);
			}
			if (args != null) {
				append(command, args);
			}
		}

		commands.add(command);
		for (Stub stub : stubs) {
			if (stub.pattern.matches(command, false)) {
				return reply(stub.reply, ResolvableType.forMethodReturnType(method));
			}
		}
		throw new AssertionError("Unstubbed Redis command: " + String.join(" ", command));
	}

	private static void append(List<String> result, Object value) {

		if (value instanceof byte[] bytes) {
			result.add(new String(bytes, StandardCharsets.UTF_8));
		} else if (value instanceof Object[] values) {
			for (Object item : values) {
				append(result, item);
			}
		} else if (value instanceof Map<?, ?> map) {
			map.forEach((key, entry) -> {
				append(result, key);
				append(result, entry);
			});
		} else if (value instanceof Collection<?> values) {
			values.forEach(item -> append(result, item));
		} else if (value instanceof CharSequence || value instanceof Number || value instanceof Enum<?>
				|| value instanceof Boolean) {
			result.add(value.toString());
		} else {
			throw new UnsupportedOperationException("Unsupported Redis command argument: " + value);
		}
	}

	private static Object reply(Object value, ResolvableType type) {

		Class<?> target = type.resolve();
		if (value instanceof String text && target == byte[].class) {
			return text.getBytes(StandardCharsets.UTF_8);
		}
		if (value instanceof Collection<?> values && (target == List.class || target == Set.class)) {
			Collection<Object> result = target == Set.class ? new LinkedHashSet<>() : new ArrayList<>();
			values.forEach(item -> result.add(reply(item, type.getGeneric(0))));
			return result;
		}
		if (value instanceof Map<?, ?> values && target == Map.class) {
			Map<Object, Object> result = new LinkedHashMap<>();
			values.forEach((k, v) -> result.put(reply(k, type.getGeneric(0)), reply(v, type.getGeneric(1))));
			return result;
		}
		return value;
	}

	private record Stub(CommandPattern pattern, Object reply) {
	}

}
