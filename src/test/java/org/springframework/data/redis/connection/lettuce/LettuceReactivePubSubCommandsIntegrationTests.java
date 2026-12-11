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
package org.springframework.data.redis.connection.lettuce;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.*;

import io.lettuce.core.KillArgs;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import io.lettuce.core.resource.Delay;
import reactor.test.StepVerifier;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.SettingsUtils;
import org.springframework.data.redis.connection.ReactiveSubscription;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.test.condition.EnabledOnRedisAvailable;
import org.springframework.data.redis.util.ByteUtils;

/**
 * Integration tests for {@link LettuceReactivePubSubCommands}.
 *
 * @author Daeryeon Choi
 */
@EnabledOnRedisAvailable
class LettuceReactivePubSubCommandsIntegrationTests {

	@Test // GH-3517
	void retryingCancelShouldUnsubscribeAfterTimeoutAndReconnect() throws Exception {

		String channel = "gh-3517-" + UUID.randomUUID();
		ClientResources clientResources = DefaultClientResources.builder() //
				.reconnectDelay(Delay.constant(Duration.ofMillis(600))) //
				.build();

		LettuceClientConfiguration clientConfiguration = LettuceClientConfiguration.builder() //
				.clientResources(clientResources) //
				.commandTimeout(Duration.ofMillis(200)) //
				.build();

		LettuceConnectionFactory connectionFactory = new LettuceConnectionFactory(
				new RedisStandaloneConfiguration(SettingsUtils.getHost(), SettingsUtils.getPort()), clientConfiguration);
		connectionFactory.afterPropertiesSet();
		connectionFactory.start();

		LettuceConnection control = (LettuceConnection) connectionFactory.getConnection();
		LettuceReactiveRedisConnection reactiveConnection = (LettuceReactiveRedisConnection) connectionFactory
				.getReactiveConnection();

		try {
			StatefulRedisPubSubConnection<ByteBuffer, ByteBuffer> pubSubConnection = reactiveConnection.getPubSubConnection()
					.block(Duration.ofSeconds(5));
			assertThat(pubSubConnection).isNotNull();

			Long pubSubClientId = pubSubConnection.sync().clientId();

			ReactiveSubscription subscription = reactiveConnection.pubSubCommands().createSubscription()
					.block(Duration.ofSeconds(5));
			assertThat(subscription).isNotNull();

			subscription.subscribe(ByteUtils.getByteBuffer(channel)).as(StepVerifier::create).verifyComplete();
			assertThat(numSub(control, channel)).isEqualTo(1L);

			// Disconnect only the pub/sub connection so the first cancel() times out before Lettuce reconnects.
			control.getNativeConnection().clientKill(KillArgs.Builder.id(pubSubClientId)).get(5, TimeUnit.SECONDS);

			await().atMost(Duration.ofSeconds(5)).until(() -> !pubSubConnection.isOpen());

			subscription.cancel() //
					.as(StepVerifier::create) //
					.expectError(QueryTimeoutException.class) //
					.verify(Duration.ofSeconds(5));

			// Lettuce auto-reconnects and replays SUBSCRIBE for the still-tracked channel.
			await().atMost(Duration.ofSeconds(5)).until(() -> pubSubConnection.isOpen() && numSub(control, channel) == 1L);

			// Retrying cancel() must send UNSUBSCRIBE instead of skipping it and leaving PUBSUB NUMSUB at 1.
			subscription.cancel() //
					.as(StepVerifier::create) //
					.verifyComplete();

			assertThat(numSub(control, channel)).isEqualTo(0L);
		} finally {
			reactiveConnection.closeLater().block(Duration.ofSeconds(5));
			control.close();
			connectionFactory.destroy();
			clientResources.shutdown(0, 5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
		}
	}

	private static long numSub(LettuceConnection connection, String channel) throws Exception {

		Map<byte[], Long> result = connection.getNativeConnection()
				.pubsubNumsub(channel.getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
		return result.values().stream().findFirst().orElse(0L);
	}
}
