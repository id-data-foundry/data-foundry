package services.maintenance;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.pekko.actor.ActorSystem;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import scala.concurrent.ExecutionContext;
import services.api.remoting.RemoteApiRequest;

@Singleton
public class RealTimeNotificationService {

	public record ActiveUser(String initials, String name) {}

	private static final class ActiveUserEntry {
		final ActiveUser user;
		volatile long lastSeenMs;

		ActiveUserEntry(ActiveUser user, long lastSeenMs) {
			this.user = user;
			this.lastSeenMs = lastSeenMs;
		}
	}

	// collectors
	AtomicInteger incomingDataCount = new AtomicInteger();
	Map<String, Date> activeUsers = new ConcurrentHashMap<>();
	Map<String, ActiveUserEntry> activeUserEntries = new ConcurrentHashMap<>();
	int RUNNING_REQUESTS_CAPACITY = 20;
	Queue<RemoteApiRequest> runningRequests = new ConcurrentLinkedQueue<>();

	// stats
	float currentIncomingDataRate = 0;

	@Inject
	public RealTimeNotificationService(ActorSystem actorSystem, ExecutionContext executionContext) {
		actorSystem.scheduler().scheduleAtFixedRate(Duration.ofSeconds(10), Duration.ofSeconds(5), () -> {
			// calculate current stats
			currentIncomingDataRate = Math.round(10 * incomingDataCount.getAndSet(0) / 5.f) / 10.f;

			// prune the list of active users
			long cutoffMs = System.currentTimeMillis() - 1000L * 60 * 5;
			Date now = new Date(cutoffMs);
			activeUsers.forEach((s, d) -> {
				if (now.after(d)) {
					activeUsers.remove(s);
				}
			});
			activeUserEntries.entrySet().removeIf(entry -> entry.getValue().lastSeenMs < cutoffMs);

			synchronized (runningRequests) {
				// discard old events
				for (RemoteApiRequest remoteApiRequest : runningRequests) {
					switch (remoteApiRequest.getState()) {
					case "invalid":
					case "timeout":
					case "finished":
						runningRequests.remove(remoteApiRequest);
					}
				}

				// check capacity, poll if full
				while (runningRequests.size() > RUNNING_REQUESTS_CAPACITY - 1) {
					runningRequests.poll();
				}
			}
		}, executionContext);
	}

	public void notifyRemoteApiRequest(RemoteApiRequest request) {
		runningRequests.offer(request);
	}

	public void notifyIncomingData(String inlet) {
		incomingDataCount.incrementAndGet();
	}

	public void notifyUser(String username) {
		notifyUser(username, username);
	}

	/**
	 * Record an active user by initials together with their full display name.
	 */
	public void notifyUser(String initials, String displayName) {
		if (initials == null || initials.isEmpty()) {
			return;
		}
		long now = System.currentTimeMillis();
		activeUsers.computeIfAbsent(initials, (s) -> new Date()).setTime(now);
		String safeName = (displayName != null && !displayName.trim().isEmpty()) ? displayName.trim() : initials;
		String key = initials + "\0" + safeName;
		activeUserEntries.computeIfAbsent(key, k -> new ActiveUserEntry(new ActiveUser(initials, safeName), now)).lastSeenMs = now;
	}

	public Collection<RemoteApiRequest> runningRequests() {
		return Collections.unmodifiableCollection(runningRequests);
	}

	public Collection<String> activeUsers() {
		return Collections.unmodifiableCollection(activeUsers.keySet());
	}

	/**
	 * Return currently active users with initials and clear display names.
	 */
	public Collection<ActiveUser> activeUserDetails() {
		return activeUserEntries.values().stream()
				.map(entry -> entry.user)
				.sorted(Comparator.comparing(ActiveUser::initials, String.CASE_INSENSITIVE_ORDER)
						.thenComparing(ActiveUser::name, String.CASE_INSENSITIVE_ORDER))
				.collect(Collectors.toUnmodifiableList());
	}

	public float getIncomingRequestRate() {
		return currentIncomingDataRate;
	}

}
