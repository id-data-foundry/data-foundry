package controllers;

import java.net.InetAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import javax.inject.Inject;
import javax.inject.Singleton;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.net.InetAddresses;

import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import play.libs.Json;
import play.mvc.Controller;
import play.mvc.Http.MimeTypes;
import play.mvc.Http.Request;
import play.mvc.Result;
import services.maintenance.HealthCheckService;

/**
 * Exposes minimal liveness (/healthz) and loopback-restricted readiness (/readyz)
 * endpoints. All responses explicitly avoid session cookies and ErrorHandler redirects.
 */
@Singleton
public class HealthController extends Controller {

	private static final int RATE_LIMIT_CAPACITY = 30;
	private static final int RATE_LIMIT_REFILL_PER_SECOND = 5;

	private final HealthCheckService healthCheckService;
	private final Cache<String, Bucket> rateLimitBuckets = Caffeine.newBuilder()
			.maximumSize(10_000)
			.expireAfterAccess(Duration.ofMinutes(10))
			.build();

	@Inject
	public HealthController(HealthCheckService healthCheckService) {
		this.healthCheckService = healthCheckService;
	}

	/**
	 * Public liveness probe: zero DB/disk/session I/O, rate-limited per non-loopback IP.
	 * Intentionally remains 200 during graceful drain so orchestrators do not SIGKILL
	 * active requests while /readyz returns 503.
	 */
	public Result healthz(Request request) {
		try {
			String remoteAddr = request != null ? request.remoteAddress() : "";
			if (!isLoopbackAddress(remoteAddr) && !tryConsumeRateLimit(remoteAddr)) {
				return jsonResponse(429, "rate_limited")
						.withHeader("Retry-After", "1");
			}
			return jsonResponse(OK, "ok");
		} catch (Throwable t) {
			return jsonResponse(SERVICE_UNAVAILABLE, "unavailable");
		}
	}

	/**
	 * Non-public readiness probe: restricted to loopback callers (container HEALTHCHECK
	 * and local sidecars/proxies) and backed by a single-flight cached check.
	 */
	public CompletionStage<Result> readyz(Request request) {
		try {
			String remoteAddr = request != null ? request.remoteAddress() : "";
			if (!isLoopbackAddress(remoteAddr)) {
				return CompletableFuture.completedFuture(jsonResponse(FORBIDDEN, "forbidden"));
			}
			return healthCheckService.checkReadiness()
					.thenApply(status -> status.ready()
							? jsonResponse(OK, "ok")
							: jsonResponse(SERVICE_UNAVAILABLE, "unavailable"))
					.exceptionally(ex -> jsonResponse(SERVICE_UNAVAILABLE, "unavailable"));
		} catch (Throwable t) {
			return CompletableFuture.completedFuture(jsonResponse(SERVICE_UNAVAILABLE, "unavailable"));
		}
	}

	private boolean tryConsumeRateLimit(String remoteAddr) {
		String key = (remoteAddr == null || remoteAddr.isEmpty()) ? "unknown" : remoteAddr;
		Bucket bucket = rateLimitBuckets.get(key, k -> Bucket.builder()
				.addLimit(Bandwidth.classic(
						RATE_LIMIT_CAPACITY,
						Refill.greedy(RATE_LIMIT_REFILL_PER_SECOND, Duration.ofSeconds(1))))
				.build());
		return bucket.tryConsume(1);
	}

	private static Result jsonResponse(int statusCode, String statusValue) {
		ObjectNode body = Json.newObject().put("status", statusValue);
		return status(statusCode, body)
				.as(MimeTypes.JSON)
				.withHeader("Cache-Control", "no-store");
	}

	/**
	 * Checks whether the given address is a literal loopback IP without performing DNS lookups.
	 */
	static boolean isLoopbackAddress(String rawAddress) {
		if (rawAddress == null) {
			return false;
		}
		String addr = rawAddress.trim();
		if (addr.isEmpty()) {
			return false;
		}
		if (addr.startsWith("[")) {
			int closing = addr.indexOf(']');
			if (closing > 1) {
				addr = addr.substring(1, closing);
			}
		} else {
			int firstColon = addr.indexOf(':');
			int lastColon = addr.lastIndexOf(':');
			// Strip :port on IPv4 host:port (single colon) while leaving IPv6 literals intact
			if (firstColon > 0 && firstColon == lastColon) {
				addr = addr.substring(0, firstColon);
			}
		}
		int zoneIndex = addr.indexOf('%');
		if (zoneIndex > 0) {
			addr = addr.substring(0, zoneIndex);
		}
		if (!InetAddresses.isInetAddress(addr)) {
			return false;
		}
		InetAddress parsed = InetAddresses.forString(addr);
		return parsed.isLoopbackAddress();
	}
}
