/*
 * Copyright 2016-present the original author or authors.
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

import io.lettuce.core.RedisException;
import io.lettuce.core.RestoreArgs;
import io.lettuce.core.api.reactive.RedisKeyReactiveCommands;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.util.List;

import org.reactivestreams.Publisher;

import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.ClusterSlotHashUtil;
import org.springframework.data.redis.connection.ReactiveClusterKeyCommands;
import org.springframework.data.redis.connection.ReactiveRedisConnection.BooleanResponse;
import org.springframework.data.redis.connection.RedisClusterNode;
import org.springframework.data.redis.connection.convert.Converters;
import org.springframework.data.redis.core.types.Expirations.TimeToLive;
import org.springframework.data.redis.util.ByteUtils;
import org.springframework.util.Assert;

/**
 * @author Christoph Strobl
 * @author Mark Paluch
 * @author Sohyeon An
 * @since 2.0
 */
class LettuceReactiveClusterKeyCommands extends LettuceReactiveKeyCommands implements ReactiveClusterKeyCommands {

	private LettuceReactiveRedisClusterConnection connection;

	/**
	 * Create new {@link LettuceReactiveClusterKeyCommands}.
	 *
	 * @param connection must not be {@literal null}.
	 */
	LettuceReactiveClusterKeyCommands(LettuceReactiveRedisClusterConnection connection) {

		super(connection);

		this.connection = connection;
	}

	@Override
	public Mono<List<ByteBuffer>> keys(RedisClusterNode node, ByteBuffer pattern) {

		return connection.execute(node, cmd -> {

			Assert.notNull(pattern, "Pattern must not be null");

			return cmd.keys(ByteUtils.toString(pattern)).collectList();
		}).next();
	}

	@Override
	public Mono<ByteBuffer> randomKey(RedisClusterNode node) {

		return connection.execute(node, RedisKeyReactiveCommands::randomkey).next();
	}

	@Override
	@SuppressWarnings("NullAway")
	public Flux<BooleanResponse<RenameCommand>> rename(Publisher<RenameCommand> commands) {

		return connection.execute(cmd -> Flux.from(commands).concatMap(command -> {

			Assert.notNull(command.getKey(), "Old key must not be null");
			Assert.notNull(command.getNewKey(), "New key must not be null");

			if (ClusterSlotHashUtil.isSameSlotForAllKeys(command.getKey(), command.getNewKey())) {
				return super.rename(Mono.just(command));
			}

			Mono<Boolean> result = cmd.dump(command.getKey())
					.switchIfEmpty(Mono.error(new RedisSystemException("Cannot rename key that does not exist",
							new RedisException("ERR no such key."))))
					.flatMap(value -> restoreTtl(cmd, command.getKey())
							.flatMap(ttl -> cmd.restore(command.getNewKey(), value, RestoreArgs.Builder.ttl(ttl).replace(true)))
							.flatMap(res -> cmd.del(command.getKey())).map(Converters::toBoolean).defaultIfEmpty(Boolean.FALSE));

			return result.map(val -> new BooleanResponse<>(command, val));
		}));
	}

	@Override
	@SuppressWarnings("NullAway")
	public Flux<BooleanResponse<RenameCommand>> renameNX(Publisher<RenameCommand> commands) {

		return connection.execute(cmd -> Flux.from(commands).concatMap(command -> {

			Assert.notNull(command.getKey(), "Key must not be null");
			Assert.notNull(command.getNewKey(), "NewName must not be null");

			if (ClusterSlotHashUtil.isSameSlotForAllKeys(command.getKey(), command.getNewKey())) {
				return super.renameNX(Mono.just(command));
			}

			Mono<Boolean> result = cmd.exists(command.getNewKey()).flatMap(exists -> {

				if (exists == 1) {
					return Mono.just(Boolean.FALSE);
				}

				return cmd.dump(command.getKey())
						.switchIfEmpty(Mono.error(new RedisSystemException("Cannot rename key that does not exist",
								new RedisException("ERR no such key."))))
						.flatMap(value -> restoreTtl(cmd, command.getKey())
								.flatMap(ttl -> cmd.restore(command.getNewKey(), value, RestoreArgs.Builder.ttl(ttl)))
								.flatMap(res -> cmd.del(command.getKey())).map(Converters::toBoolean).defaultIfEmpty(Boolean.FALSE));
			});

			return result.map(val -> new BooleanResponse<>(command, val));
		}));
	}

	/**
	 * Map the {@code PTTL} of {@code key} to the TTL argument of {@code RESTORE}, which uses {@code 0} for "no expiry".
	 * <ul>
	 * <li>{@code -2} (missing, e.g. expired after {@code DUMP}): empty</li>
	 * <li>{@code -1} (persistent): {@code 0}</li>
	 * <li>{@code 0} (expires within 1 ms): {@code 1}, to keep the key expiring</li>
	 * </ul>
	 */
	private static Mono<Long> restoreTtl(RedisKeyReactiveCommands<ByteBuffer, ByteBuffer> cmd, ByteBuffer key) {

		return cmd.pttl(key).flatMap(ttl -> {

			if (ttl == TimeToLive.MISSING.raw()) {
				return Mono.empty();
			}

			if (ttl == TimeToLive.PERSISTENT.raw()) {
				return Mono.just(0L);
			}

			return Mono.just(Math.max(1, ttl));
		});
	}

	@Override
	public Flux<BooleanResponse<MoveCommand>> move(Publisher<MoveCommand> commands) {
		throw new InvalidDataAccessApiUsageException("MOVE not supported in CLUSTER mode");
	}
}
