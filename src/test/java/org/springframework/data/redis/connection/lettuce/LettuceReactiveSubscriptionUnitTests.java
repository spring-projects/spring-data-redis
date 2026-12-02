/*
 * Copyright 2018-present the original author or authors.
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
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.data.redis.util.ByteUtils.*;

import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.pubsub.RedisPubSubListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.pubsub.api.reactive.RedisPubSubReactiveCommands;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.nio.ByteBuffer;
import java.util.concurrent.CancellationException;
import java.util.function.Function;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.ReactiveSubscription.Message;
import org.springframework.data.redis.connection.ReactiveSubscription.PatternMessage;
import org.springframework.data.redis.connection.SubscriptionListener;

/**
 * Unit tests for {@link LettuceReactiveSubscription}.
 *
 * @author Mark Paluch
 * @author Christoph Strobl
 * @author Daeryeon Choi
 */
@ExtendWith(MockitoExtension.class)
class LettuceReactiveSubscriptionUnitTests {

	private LettuceReactiveSubscription subscription;

	@Mock StatefulRedisPubSubConnection<ByteBuffer, ByteBuffer> connectionMock;
	@Mock RedisPubSubReactiveCommands<ByteBuffer, ByteBuffer> commandsMock;

	@Mock LettuceReactivePubSubCommands pubSubMock;

	@BeforeEach
	void before() {
		when(connectionMock.reactive()).thenReturn(commandsMock);
		subscription = new LettuceReactiveSubscription(mock(SubscriptionListener.class), connectionMock, pubSubMock,
				e -> new RedisSystemException(e.getMessage(), e));
	}

	@Test // DATAREDIS-612
	void shouldSubscribeChannels() {

		when(pubSubMock.subscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());

		Mono<Void> subscribe = subscription.subscribe(getByteBuffer("foo"), getByteBuffer("bar"));

		assertThat(subscription.getChannels()).isEmpty();

		subscribe.as(StepVerifier::create).verifyComplete();

		assertThat(subscription.getChannels()).containsOnly(getByteBuffer("foo"), getByteBuffer("bar"));
		assertThat(subscription.getPatterns()).isEmpty();
	}

	@Test // DATAREDIS-612
	void shouldSubscribeChannelsShouldFail() {

		when(pubSubMock.subscribe(any(ByteBuffer[].class))).thenReturn(Mono.error(new RedisConnectionException("Foo")));

		Mono<Void> subscribe = subscription.subscribe(getByteBuffer("foo"), getByteBuffer("bar"));

		subscribe.as(StepVerifier::create).expectError(RedisSystemException.class).verify();
	}

	@Test // DATAREDIS-612
	void shouldSubscribePatterns() {

		when(pubSubMock.pSubscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());

		Mono<Void> subscribe = subscription.pSubscribe(getByteBuffer("foo"), getByteBuffer("bar"));

		assertThat(subscription.getPatterns()).isEmpty();

		subscribe.as(StepVerifier::create).verifyComplete();

		assertThat(subscription.getPatterns()).containsOnly(getByteBuffer("foo"), getByteBuffer("bar"));
		assertThat(subscription.getChannels()).isEmpty();
	}

	@Test // DATAREDIS-612
	void shouldUnsubscribeChannels() {

		when(pubSubMock.subscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		when(pubSubMock.unsubscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		subscription.subscribe(getByteBuffer("foo"), getByteBuffer("bar")).as(StepVerifier::create).verifyComplete();

		subscription.unsubscribe().as(StepVerifier::create).verifyComplete();

		assertThat(subscription.getChannels()).isEmpty();
		verify(pubSubMock).unsubscribe(any(ByteBuffer[].class));
	}

	@Test // DATAREDIS-612
	void shouldUnsubscribePatterns() {

		when(pubSubMock.pSubscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		when(pubSubMock.pUnsubscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		subscription.pSubscribe(getByteBuffer("foo"), getByteBuffer("bar")).as(StepVerifier::create).verifyComplete();

		subscription.pUnsubscribe().as(StepVerifier::create).verifyComplete();

		assertThat(subscription.getPatterns()).isEmpty();
		verify(pubSubMock).pUnsubscribe(any(ByteBuffer[].class));
	}

	@Test // DATAREDIS-612
	void shouldEmitChannelMessage() {

		when(pubSubMock.subscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		subscription.subscribe(getByteBuffer("foo"), getByteBuffer("bar")).as(StepVerifier::create).verifyComplete();

		Sinks.Many<io.lettuce.core.pubsub.api.reactive.ChannelMessage<ByteBuffer, ByteBuffer>> sink = Sinks.many().unicast()
				.onBackpressureBuffer();
		when(commandsMock.observeChannels()).thenReturn(sink.asFlux());
		when(commandsMock.observePatterns()).thenReturn(Flux.empty());

		subscription.receive().as(StepVerifier::create).then(() -> {

			sink.tryEmitNext(createChannelMessage("other", "body"));
			sink.tryEmitNext(createChannelMessage("foo", "body"));
		}).assertNext(msg -> {
			assertThat(msg.getChannel()).isEqualTo(getByteBuffer("foo"));
		}).thenCancel().verify();
	}

	@Test // DATAREDIS-612
	void shouldEmitPatternMessage() {

		when(pubSubMock.pSubscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		subscription.pSubscribe(getByteBuffer("foo*"), getByteBuffer("bar*")).as(StepVerifier::create).verifyComplete();

		Sinks.Many<io.lettuce.core.pubsub.api.reactive.PatternMessage<ByteBuffer, ByteBuffer>> sink = Sinks.many().unicast()
				.onBackpressureBuffer();
		when(commandsMock.observeChannels()).thenReturn(Flux.empty());
		when(commandsMock.observePatterns()).thenReturn(sink.asFlux());

		subscription.receive().as(StepVerifier::create).then(() -> {

			sink.tryEmitNext(createPatternMessage("other*", "channel", "body"));
			sink.tryEmitNext(createPatternMessage("foo*", "foo", "body"));
		}).assertNext(msg -> {

			assertThat(((PatternMessage) msg).getPattern()).isEqualTo(getByteBuffer("foo*"));
			assertThat(msg.getChannel()).isEqualTo(getByteBuffer("foo"));
		}).thenCancel().verify();
	}

	@Test // DATAREDIS-612
	void shouldEmitError() {

		when(pubSubMock.subscribe(any(ByteBuffer[].class))).thenReturn(Mono.empty());
		subscription.subscribe(getByteBuffer("foo"), getByteBuffer("bar")).as(StepVerifier::create).verifyComplete();

		Sinks.Many<io.lettuce.core.pubsub.api.reactive.ChannelMessage<ByteBuffer, ByteBuffer>> sink = Sinks.many().unicast()
				.onBackpressureBuffer();
		when(commandsMock.observeChannels()).thenReturn(sink.asFlux());
		when(commandsMock.observePatterns()).thenReturn(Flux.empty());

		subscription.receive().as(StepVerifier::create).then(() -> {

			sink.tryEmitError(new RedisConnectionException("foo"));
		}).expectError(RedisSystemException.class).verify();
	}

	@Test // DATAREDIS-612
	void shouldTerminateActiveSubscriptions() {

		when(pubSubMock.pSubscribe(any())).thenReturn(Mono.empty());
		when(pubSubMock.pUnsubscribe(any())).thenReturn(Mono.empty());
		subscription.pSubscribe(getByteBuffer("foo*")).as(StepVerifier::create).verifyComplete();

		when(commandsMock.observeChannels()).thenReturn(Flux.never());
		when(commandsMock.observePatterns()).thenReturn(Flux.never());

		subscription.receive().as(StepVerifier::create).then(() -> {
			subscription.cancel().subscribe();
		}).expectError(CancellationException.class).verify();

		assertThat(subscription.getPatterns()).isEmpty();
	}

	@Test // DATAREDIS-612
	void cancelledSubscriptionShouldUnregisterDownstream() {

		Sinks.Many<io.lettuce.core.pubsub.api.reactive.PatternMessage<ByteBuffer, ByteBuffer>> sink = Sinks.many().unicast()
				.onBackpressureBuffer();

		when(pubSubMock.pSubscribe(any())).thenReturn(Mono.empty());
		subscription.pSubscribe(getByteBuffer("foo*")).as(StepVerifier::create).verifyComplete();

		when(commandsMock.observeChannels()).thenReturn(Flux.never());
		when(commandsMock.observePatterns()).thenReturn(sink.asFlux());

		Flux<Message<ByteBuffer, ByteBuffer>> receive = subscription.receive();
		Disposable subscribe = receive.subscribe();

		assertThat(sink.currentSubscriberCount()).isEqualTo(1);

		subscribe.dispose();
		assertThat(sink.currentSubscriberCount()).isEqualTo(0);
	}

	@Test // GH-3517
	void shouldRetryCancelAndUnsubscribeAfterFirstAttemptFails() {

		LettuceReactiveRedisConnection reactiveConnection = mock(LettuceReactiveRedisConnection.class);
		when(reactiveConnection.getPubSubConnection()).thenReturn(Mono.just(connectionMock));
		when(reactiveConnection.translateException()).thenReturn(Function.identity());
		when(commandsMock.subscribe(any())).thenReturn(Mono.empty());
		when(commandsMock.unsubscribe(any())) //
				.thenReturn(Mono.error(new RedisCommandTimeoutException("timeout"))) //
				.thenReturn(Mono.empty());
		when(commandsMock.ping()).thenReturn(Mono.just("PONG"));

		LettuceReactivePubSubCommands pubSubCommands = new LettuceReactivePubSubCommands(reactiveConnection);
		LettuceReactiveSubscription sut = new LettuceReactiveSubscription(mock(SubscriptionListener.class), connectionMock,
				pubSubCommands, e -> new RedisSystemException(e.getMessage(), e));

		sut.subscribe(getByteBuffer("foo")).as(StepVerifier::create).verifyComplete();

		sut.cancel().as(StepVerifier::create).expectError(RedisSystemException.class).verify();

		assertThat(sut.getChannels()).containsOnly(getByteBuffer("foo"));
		assertThat(pubSubCommands.getChannels()).hasSize(1);

		sut.cancel().as(StepVerifier::create).verifyComplete();

		verify(commandsMock, times(2)).unsubscribe(getByteBuffer("foo"));
		verify(commandsMock, times(1)).ping();
		verify(connectionMock, times(1)).removeListener(any(RedisPubSubListener.class));
		assertThat(sut.getChannels()).isEmpty();
		assertThat(pubSubCommands.getChannels()).isEmpty();
	}

	@Test // GH-3517
	void shouldRetryCancelWithOperatorWithoutDoubleDecrementingCompletedChannels() {

		LettuceReactiveRedisConnection reactiveConnection = mock(LettuceReactiveRedisConnection.class);
		when(reactiveConnection.getPubSubConnection()).thenReturn(Mono.just(connectionMock));
		when(reactiveConnection.translateException()).thenReturn(Function.identity());
		when(commandsMock.subscribe(any())).thenReturn(Mono.empty());
		when(commandsMock.psubscribe(any())).thenReturn(Mono.empty());
		when(commandsMock.punsubscribe(any())) //
				.thenReturn(Mono.error(new RedisCommandTimeoutException("timeout"))) //
				.thenReturn(Mono.empty());
		when(commandsMock.ping()).thenReturn(Mono.just("PONG"));

		LettuceReactivePubSubCommands pubSubCommands = new LettuceReactivePubSubCommands(reactiveConnection);
		LettuceReactiveSubscription first = new LettuceReactiveSubscription(mock(SubscriptionListener.class),
				connectionMock, pubSubCommands, e -> new RedisSystemException(e.getMessage(), e));
		LettuceReactiveSubscription second = new LettuceReactiveSubscription(mock(SubscriptionListener.class),
				connectionMock, pubSubCommands, e -> new RedisSystemException(e.getMessage(), e));

		first.subscribe(getByteBuffer("shared")).as(StepVerifier::create).verifyComplete();
		first.pSubscribe(getByteBuffer("pat*")).as(StepVerifier::create).verifyComplete();
		second.subscribe(getByteBuffer("shared")).as(StepVerifier::create).verifyComplete();

		first.cancel().retry(1).as(StepVerifier::create).verifyComplete();

		verify(commandsMock, never()).unsubscribe(any());
		verify(commandsMock, times(2)).punsubscribe(getByteBuffer("pat*"));
		assertThat(pubSubCommands.getChannels()).hasSize(1);
		assertThat(pubSubCommands.getPatterns()).isEmpty();
		assertThat(second.getChannels()).containsOnly(getByteBuffer("shared"));
	}

	private static io.lettuce.core.pubsub.api.reactive.ChannelMessage<ByteBuffer, ByteBuffer> createChannelMessage(
			String channel, String message) {

		return new io.lettuce.core.pubsub.api.reactive.ChannelMessage<>(getByteBuffer(channel), getByteBuffer(message));
	}

	private static io.lettuce.core.pubsub.api.reactive.PatternMessage<ByteBuffer, ByteBuffer> createPatternMessage(
			String pattern, String channel, String message) {

		return new io.lettuce.core.pubsub.api.reactive.PatternMessage<>(getByteBuffer(pattern), getByteBuffer(channel),
				getByteBuffer(message));
	}
}
