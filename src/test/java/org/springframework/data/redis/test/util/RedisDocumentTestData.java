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
package org.springframework.data.redis.test.util;

import static org.assertj.core.error.ShouldContain.*;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.AssertProvider;
import org.assertj.core.internal.Failures;
import org.jspecify.annotations.Nullable;

import org.springframework.data.redis.core.convert.AliasedValue;
import org.springframework.data.redis.core.convert.RedisDocument;

/**
 * {@link RedisDocument} test data addressing values by the property paths used in Redis hashes, such as
 * {@code coworkers.[0].firstname}. {@code [n]} indexes a list, {@code [key]} and {@code name} look up map and document
 * keys. Values are compared in their {@link String} representation.
 *
 * @author Mark Paluch
 */
public class RedisDocumentTestData implements AssertProvider<RedisDocumentTestData.RedisDocumentAssert> {

	private final RedisDocument document;

	private RedisDocumentTestData(RedisDocument document) {
		this.document = document;
	}

	public static RedisDocumentTestData from(RedisDocument document) {
		return new RedisDocumentTestData(document);
	}

	@Override
	public RedisDocumentAssert assertThat() {
		return new RedisDocumentAssert(document);
	}

	public @Nullable String get(String path) {
		return toString(resolve(document, path));
	}

	public RedisDocument getDocument() {
		return document;
	}

	public static class RedisDocumentAssert extends AbstractAssert<RedisDocumentAssert, RedisDocument> {

		private final Failures failures = Failures.instance();

		RedisDocumentAssert(RedisDocument document) {
			super(document, RedisDocumentAssert.class);
		}

		/**
		 * Checks for presence of type hint at given path.
		 */
		public RedisDocumentAssert containingTypeHint(String path, Class<?> type) {
			return containsEntry(path, type.getName());
		}

		/**
		 * Checks for presence of equivalent String value at path.
		 */
		public RedisDocumentAssert containsEntry(String path, String value) {

			isNotNull();

			if (!value.equals(RedisDocumentTestData.toString(resolve(actual, path)))) {
				throw failures.failure(info, shouldContain(actual, path + "=" + value, path + "=" + value));
			}

			return this;
		}

		/**
		 * Checks for presence of equivalent time in msec value at path.
		 */
		public RedisDocumentAssert containsEntry(String path, Date date) {
			return containsEntry(path, "" + date.getTime());
		}

		/**
		 * Checks given path is not present.
		 */
		public RedisDocumentAssert without(String path) {

			isNotNull();

			if (resolve(actual, path) != null) {
				failWithMessage("Expected <%s> to be absent but was <%s>", path,
						RedisDocumentTestData.toString(resolve(actual, path)));
			}

			return this;
		}

	}

	private static @Nullable Object resolve(RedisDocument document, String path) {

		Object current = document;

		for (String segment : segments(path)) {

			if (current instanceof AliasedValue v) {
				current = v.typeHint().get(segment);
			} else if (current instanceof List<?> list) {

				int index = Integer.parseInt(segment);
				current = index < list.size() ? list.get(index) : null;
			} else if (current instanceof Map<?, ?> map) {
				current = map.containsKey(segment) ? map.get(segment) : map.get("[" + segment + "]");
			} else {
				return null;
			}
		}

		return current;
	}

	private static List<String> segments(String path) {

		List<String> segments = new ArrayList<>();
		int i = 0;

		while (i < path.length()) {

			if (path.charAt(i) == '.') {
				i++;
			} else if (path.charAt(i) == '[') {

				int end = path.indexOf(']', i);
				segments.add(path.substring(i + 1, end));
				i = end + 1;
			} else {

				int end = i;
				while (end < path.length() && path.charAt(end) != '.' && path.charAt(end) != '[') {
					end++;
				}
				segments.add(path.substring(i, end));
				i = end;
			}
		}

		return segments;
	}

	private static @Nullable String toString(@Nullable Object value) {

		if (value == null) {
			return null;
		}

		if (value instanceof AliasedValue v) {
			return toString(v.value());
		}

		if (value instanceof byte[] bytes) {
			return new String(bytes, StandardCharsets.UTF_8);
		}

		return value.toString();
	}

	@Override
	public String toString() {
		return document.toString();
	}

}
