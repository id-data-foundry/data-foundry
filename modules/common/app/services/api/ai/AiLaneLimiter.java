package services.api.ai;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import javax.inject.Inject;
import javax.inject.Singleton;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;

import play.libs.Json;

/**
 * Per-category concurrency limiting that never parks a thread. A permit is a counter plus a queue of futures, not a
 * worker.
 */
@Singleton
public class AiLaneLimiter {

	/** Released exactly once; safe to call close() repeatedly. */
	public static final class Permit implements AutoCloseable {
		public static final Permit NOOP = new Permit(() -> {
		});
		private final Runnable release;
		private boolean done;

		Permit(Runnable release) {
			this.release = release;
		}

		@Override
		public void close() {
			if (!done) {
				done = true;
				release.run();
			}
		}
	}

	/** Thrown (as a failed stage) when a lane's wait queue is full → map to HTTP 429. */
	public static final class LaneFull extends RuntimeException {
		private static final long serialVersionUID = 1L;
		public final AiLane lane;

		public LaneFull(AiLane lane) {
			super("Lane " + lane + " queue is full");
			this.lane = lane;
		}
	}

	private static final class Waiter {
		final CompletableFuture<Permit> future;
		final String userKey;

		Waiter(CompletableFuture<Permit> future, String userKey) {
			this.future = future;
			this.userKey = userKey;
		}
	}

	private static final class Gate {
		final int limit;
		final int maxQueue;
		final int maxPerUser;
		int inFlight;
		final Deque<Waiter> waiting = new ArrayDeque<>();
		final Map<String, Integer> activePerUser = new HashMap<>();
		final AtomicInteger rejected = new AtomicInteger();

		Gate(int limit, int maxQueue, int maxPerUser) {
			this.limit = limit;
			this.maxQueue = maxQueue;
			this.maxPerUser = maxPerUser;
		}
	}

	private final Map<AiLane, Gate> gates = new EnumMap<>(AiLane.class);

	@Inject
	public AiLaneLimiter(Config config) {
		for (AiLane lane : AiLane.values()) {
			String laneKey = lane.name().toLowerCase();
			String base = "df.processing.ai.lanes." + laneKey;
			if (!config.hasPath(base + ".concurrency") && config.hasPath("df.ai.lanes." + laneKey + ".concurrency")) {
				base = "df.ai.lanes." + laneKey;
			}
			int limit = config.hasPath(base + ".concurrency") ? config.getInt(base + ".concurrency")
					: lane.concurrency();
			int queue = config.hasPath(base + ".queue") ? config.getInt(base + ".queue") : 64;
			int maxPerUser = config.hasPath(base + ".max_per_user") ? config.getInt(base + ".max_per_user")
					: (lane == AiLane.IMAGE ? 2 : -1);
			gates.put(lane, new Gate(limit, queue, maxPerUser));
		}
	}

	public CompletionStage<Permit> acquire(AiLane lane) {
		return acquire(lane, "");
	}

	public CompletionStage<Permit> acquire(AiLane lane, String userKey) {
		Gate g = gates.get(lane);
		if (g.limit <= 0) { // unlimited lane
			return CompletableFuture.completedFuture(Permit.NOOP);
		}
		synchronized (g) {
			if (g.maxPerUser > 0 && userKey != null && !userKey.isEmpty()) {
				int current = g.activePerUser.getOrDefault(userKey, 0);
				if (current >= g.maxPerUser) {
					g.rejected.incrementAndGet();
					return CompletableFuture.failedFuture(new LaneFull(lane));
				}
			}
			if (g.inFlight < g.limit) {
				g.inFlight++;
				incrementUser(g, userKey);
				return CompletableFuture.completedFuture(new Permit(() -> release(lane, userKey)));
			}
			if (g.waiting.size() >= g.maxQueue) {
				g.rejected.incrementAndGet();
				return CompletableFuture.failedFuture(new LaneFull(lane));
			}
			incrementUser(g, userKey);
			CompletableFuture<Permit> f = new CompletableFuture<>();
			Waiter w = new Waiter(f, userKey);
			f.whenComplete((p, err) -> {
				if (err != null) {
					synchronized (g) {
						decrementUser(g, userKey);
						g.waiting.remove(w);
					}
				}
			});
			g.waiting.add(w); // no thread parked here
			return f;
		}
	}

	private void release(AiLane lane, String userKey) {
		Gate g = gates.get(lane);
		String currentUserToDecrement = userKey;
		while (true) {
			Waiter next;
			synchronized (g) {
				decrementUser(g, currentUserToDecrement);
				next = g.waiting.poll();
				if (next == null) { // nobody waiting
					g.inFlight--;
					return;
				}
			}
			// complete OUTSIDE the lock so downstream callbacks don't run holding the gate
			final String nextUserKey = next.userKey;
			if (next.future.complete(new Permit(() -> release(lane, nextUserKey)))) {
				return;
			}
			// that waiter already gave up (timed out) — keep the slot, try the next one
			// waiter's whenComplete handles its own decrementUser, so reset for subsequent iterations
			currentUserToDecrement = "";
		}
	}

	private void incrementUser(Gate g, String userKey) {
		if (userKey != null && !userKey.isEmpty()) {
			g.activePerUser.put(userKey, g.activePerUser.getOrDefault(userKey, 0) + 1);
		}
	}

	private void decrementUser(Gate g, String userKey) {
		if (userKey != null && !userKey.isEmpty()) {
			int count = g.activePerUser.getOrDefault(userKey, 1) - 1;
			if (count <= 0) {
				g.activePerUser.remove(userKey);
			} else {
				g.activePerUser.put(userKey, count);
			}
		}
	}

	public int limit(AiLane lane) {
		return gates.get(lane).limit;
	}

	public int maxPerUser(AiLane lane) {
		return gates.get(lane).maxPerUser;
	}

	public int activeForUser(AiLane lane, String userKey) {
		Gate g = gates.get(lane);
		synchronized (g) {
			return g.activePerUser.getOrDefault(userKey, 0);
		}
	}

	public int rejected(AiLane lane) {
		return gates.get(lane).rejected.get();
	}

	public int inFlight(AiLane lane) {
		Gate g = gates.get(lane);
		synchronized (g) {
			return g.inFlight;
		}
	}

	public int queued(AiLane lane) {
		Gate g = gates.get(lane);
		synchronized (g) {
			return g.waiting.size();
		}
	}

	public ObjectNode snapshot() {
		ObjectNode on = Json.newObject();
		for (AiLane lane : AiLane.values()) {
			on.putObject(lane.name().toLowerCase()).put("limit", limit(lane)).put("inFlight", inFlight(lane))
					.put("queued", queued(lane)).put("rejected", rejected(lane))
					.put("maxPerUser", maxPerUser(lane));
		}
		return on;
	}
}
