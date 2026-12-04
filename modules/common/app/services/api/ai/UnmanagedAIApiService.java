package services.api.ai;

import java.io.File;
import java.time.Duration;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import javax.inject.Inject;
import javax.inject.Singleton;

import org.apache.pekko.stream.Materializer;
import org.apache.pekko.stream.javadsl.FileIO;
import org.apache.pekko.stream.javadsl.Framing;
import org.apache.pekko.stream.javadsl.FramingTruncation;
import org.apache.pekko.stream.javadsl.Source;
import org.apache.pekko.util.ByteString;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;

import datasets.DatasetConnector;
import models.Person;
import play.Logger;
import play.cache.SyncCacheApi;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.libs.ws.WSBodyReadables;
import play.libs.ws.WSClient;
import play.libs.ws.WSRequest;
import play.libs.ws.WSResponse;
import play.mvc.Http;
import play.mvc.Http.MultipartFormData;
import play.mvc.Http.MultipartFormData.DataPart;
import play.mvc.Http.MultipartFormData.FilePart;
import services.api.ApiServiceConstants;
import services.api.ai.LocalModelMetadata.ModelMetadata;
import services.api.remoting.RemoteApiRequest;
import services.api.remoting.RemoteApiRequest.Outcome;
import services.inlets.ScheduledService;
import services.notifications.NotificationLevel;
import services.notifications.NotificationMessage;
import services.notifications.SystemNotificationService;
import utils.admin.AdminUtils;
import utils.auth.TokenResolverUtil;
import utils.conf.ConfigurationUtils;

@Singleton
public class UnmanagedAIApiService extends AbstractAIApiService implements ApiServiceConstants, ScheduledService {

	private static final Logger.ALogger logger = Logger.of(UnmanagedAIApiService.class);
	private static final java.util.regex.Pattern TOTAL_TOKENS_PATTERN = java.util.regex.Pattern
			.compile("\"total_tokens\"\\s*:\\s*(\\d+)");
	private static final ByteString SSE_SEP = ByteString.fromString("\n\n");
	private static final int MAX_SSE_FRAME = 1 << 20; // 1 MiB per event

	private final Config configuration;
	private final AiLaneLimiter laneLimiter;
	private final WSClient wsClient;
	private final SyncCacheApi cache;
	private final Materializer materializer;
	private final SystemNotificationService notificationService;

	private final Duration streamIdleTimeout;
	private final Duration streamMaxDuration;

	private final String imagesUrl;
	private final String sttLongformUrl;
	private final String sttRealtimeUrl;

	private final AtomicBoolean isAiOnline = new AtomicBoolean(true);
	private final AtomicReference<Boolean> lastProbeReachable = new AtomicReference<>(null);
	private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
	private final int failureThreshold;
	private final boolean alertOnOffline;
	private final boolean alertOnRecovery;
	private final ConcurrentHashMap<String, CompletableFuture<Void>> inFlightWarmups = new ConcurrentHashMap<>();

	// generate an internal API key on every start
	private final String internalDocumentationAPIKey = "df-internal-"
			+ UUID.randomUUID().toString().replace("-", "").substring(0, 16);

	// unexposed internal system key strictly for backend JVM services (CodingAgent, Chatbot, refresh probes)
	private final String internalSystemKey = "df-system-"
			+ UUID.randomUUID().toString().replace("-", "").substring(0, 16);

	// dedicated single-threaded daemon executor to offload usage logging from the request completion path
	private final ExecutorService dbLogExecutor = Executors.newSingleThreadExecutor(r -> {
		Thread t = new Thread(r, "df-ai-usage-logger");
		t.setDaemon(true);
		return t;
	});

	@Inject
	protected UnmanagedAIApiService(Config configuration, SyncCacheApi cache, AdminUtils adminUtils,
			DatasetConnector datasetConnector, TokenResolverUtil tokenResolver, AiLaneLimiter laneLimiter,
			WSClient wsClient, Materializer materializer, LocalModelMetadata lmmd,
			SystemNotificationService notificationService) {
		super(configuration, adminUtils, datasetConnector, tokenResolver, lmmd);
		this.configuration = configuration;
		this.cache = cache;
		this.laneLimiter = laneLimiter;
		this.wsClient = wsClient;
		this.materializer = materializer;
		this.notificationService = notificationService;

		this.failureThreshold = configuration.hasPath(ConfigurationUtils.DF_NOTIFICATIONS_AI_THRESHOLD)
				? configuration.getInt(ConfigurationUtils.DF_NOTIFICATIONS_AI_THRESHOLD)
				: 2;
		this.alertOnOffline = !configuration.hasPath(ConfigurationUtils.DF_NOTIFICATIONS_AI_OFFLINE)
				|| configuration.getBoolean(ConfigurationUtils.DF_NOTIFICATIONS_AI_OFFLINE);
		this.alertOnRecovery = !configuration.hasPath(ConfigurationUtils.DF_NOTIFICATIONS_AI_RECOVERY)
				|| configuration.getBoolean(ConfigurationUtils.DF_NOTIFICATIONS_AI_RECOVERY);

		this.streamIdleTimeout = configuration.hasPath(ConfigurationUtils.DF_AI_STREAM_IDLE_TIMEOUT)
				? configuration.getDuration(ConfigurationUtils.DF_AI_STREAM_IDLE_TIMEOUT)
				: Duration.ofSeconds(90);
		this.streamMaxDuration = configuration.hasPath(ConfigurationUtils.DF_AI_STREAM_MAX_DURATION)
				? configuration.getDuration(ConfigurationUtils.DF_AI_STREAM_MAX_DURATION)
				: Duration.ofMinutes(30);

		this.imagesUrl = configuration.hasPath(ConfigurationUtils.DF_AI_IMAGES_URL)
				? configuration.getString(ConfigurationUtils.DF_AI_IMAGES_URL)
				: "";
		this.sttLongformUrl = configuration.hasPath(ConfigurationUtils.DF_AI_STT_LONGFORM_URL)
				? configuration.getString(ConfigurationUtils.DF_AI_STT_LONGFORM_URL)
				: "";
		this.sttRealtimeUrl = configuration.hasPath(ConfigurationUtils.DF_AI_STT_REALTIME_URL)
				? configuration.getString(ConfigurationUtils.DF_AI_STT_REALTIME_URL)
				: "ws://localhost:8093/v1/audio/stream";

		// check whether local AI is defined
		if (ConfigurationUtils.checkConfiguration(configuration, ConfigurationUtils.DF_AI_BASEURL)) {
			logger.info("AI service is defined: " + configuration.getString(ConfigurationUtils.DF_AI_BASEURL));
		} else {
			logger.info("AI service is not defined.");
		}
	}

	public boolean isOnline() {
		return isAiOnline.get();
	}

	/**
	 * Returns tri-state reachability from the most recent AI refresh probe:
	 * {@code true} if reachable, {@code false} if the last probe failed, or
	 * {@code null} if no probe has completed yet (or AI is unconfigured).
	 */
	public Boolean getLastProbeReachable() {
		return lastProbeReachable.get();
	}

	public int getConsecutiveFailures() {
		return consecutiveFailures.get();
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public static final int REFRESH_PROBE_TIMEOUT_MS = 10_000;

	protected RemoteApiRequest createModelsRequestForRefresh() {
		return new RemoteApiRequest(REQUEST_TASK_MODELS, REFRESH_PROBE_TIMEOUT_MS, "SYSTEM",
				getInternalSystemKey(), -1L);
	}

	@Override
	public void refresh() {
		if (!ConfigurationUtils.checkConfiguration(configuration, ConfigurationUtils.DF_AI_BASEURL)) {
			lastProbeReachable.set(null);
			localModelMetadata.clearModels();
			probeDedicatedSidecars();
			return;
		}

		// start request to discover available models asynchronously without blocking threads
		try {
			RemoteApiRequest internalAPIRequest = createModelsRequestForRefresh();

			submitApiRequest(internalAPIRequest).thenAccept(v -> {
				try {
					// ok, parse and make a mapping data structure
					String modelJson = internalAPIRequest.getResult();
					if (modelJson == null || modelJson.trim().isEmpty()) {
						throw new IllegalStateException("Empty response from AI backend");
					}

					String errorMsg = extractErrorMessageIfPresent(modelJson);
					if (errorMsg != null) {
						throw new IllegalStateException(errorMsg);
					}

					boolean modelsLoaded = localModelMetadata.updateModels(modelJson);
					if (!modelsLoaded) {
						throw new IllegalStateException("No models returned by AI backend");
					}

					// additionally ping endpoints for capabilities
					pingEndpoint("/chat/completions").thenAccept(localModelMetadata::setTextToTextAvailable);

					// Image generation & editing ping (dedicated service or general gateway)
					String cleanImagesUrl = normalizeBaseUrl(imagesUrl);
					probeImages(!cleanImagesUrl.isEmpty() ? cleanImagesUrl : aiBaseUrl);

					// Longform STT ping (dedicated service or general gateway)
					String cleanSttLongformUrl = normalizeBaseUrl(sttLongformUrl);
					probeLongformStt(!cleanSttLongformUrl.isEmpty() ? cleanSttLongformUrl : aiBaseUrl);

					// Real-time STT health check
					probeRealtimeStt();

					pingEndpoint("/audio/speech").thenAccept(localModelMetadata::setTextToSpeechAvailable);

					// Success! Mark reachable, reset consecutive failure counter, and check for recovery transition
					lastProbeReachable.set(Boolean.TRUE);
					consecutiveFailures.set(0);
					if (isAiOnline.compareAndSet(false, true)) {
						logger.info("✅ AI backend at " + aiBaseUrl + " is back ONLINE");
						if (alertOnRecovery && notificationService != null) {
							notificationService.send(NotificationMessage.builder().title("AI Service Online")
									.message("AI service at " + aiBaseUrl + " has recovered and is now reachable.")
									.level(NotificationLevel.INFO).tag("robot").tag("white_check_mark").build());
						}
					}
				} catch (Exception e) {
					handleRefreshFailure(e);
				}
			}).exceptionally(e -> {
				handleRefreshFailure(e);
				return null;
			});

		} catch (Exception e) {
			handleRefreshFailure(e);
		}
	}

	private static String normalizeBaseUrl(String url) {
		if (url == null) {
			return "";
		}
		String trimmed = url.trim();
		while (trimmed.endsWith("/")) {
			trimmed = trimmed.substring(0, trimmed.length() - 1);
		}
		return trimmed;
	}

	protected void probeDedicatedSidecars() {
		String cleanImagesUrl = normalizeBaseUrl(imagesUrl);
		if (!cleanImagesUrl.isEmpty()) {
			probeImages(cleanImagesUrl);
		}

		String cleanSttLongformUrl = normalizeBaseUrl(sttLongformUrl);
		if (!cleanSttLongformUrl.isEmpty()) {
			probeLongformStt(cleanSttLongformUrl);
		}

		if (configuration != null && configuration.hasPath(ConfigurationUtils.DF_AI_STT_REALTIME_URL)) {
			probeRealtimeStt();
		}
	}

	private void probeImages(String baseUrl) {
		pingEndpoint(baseUrl, "/images/generations").thenAccept(avail -> {
			localModelMetadata.setTextToImageAvailable(avail);
			localModelMetadata.setImageToImageAvailable(avail);
		});
		pingEndpoint(baseUrl, "/images/edits").thenAccept(localModelMetadata::setImageEditAvailable);
	}

	private void probeLongformStt(String baseUrl) {
		pingEndpoint(baseUrl, "/audio/transcriptions").thenAccept(localModelMetadata::setSpeechToTextAvailable);
	}

	private void probeRealtimeStt() {
		String realtimeHttpUrl = sttRealtimeUrl.replaceFirst("^ws:", "http:").replaceFirst("^wss:", "https:")
				.replaceAll("/v1/audio/stream/?$", "/health");
		if (wsClient != null && !realtimeHttpUrl.isEmpty()) {
			wsClient.url(realtimeHttpUrl).setRequestTimeout(Duration.ofSeconds(2)).get()
					.thenApply(res -> res.getStatus() == 200)
					.exceptionally(err -> false)
					.thenAccept(localModelMetadata::setSpeechToTextRealtimeAvailable);
		}
	}

	private void handleRefreshFailure(Throwable e) {
		logger.error("❌ Failed to fetch models from AI backend: " + e.getMessage());
		if (e.getMessage() != null && e.getMessage().contains("401")) {
			logger.warn("⚠️ HTTP 401 Unauthorized received from AI backend. Please verify that "
					+ ConfigurationUtils.DF_AI_API_KEY + " is configured with a valid API key.");
		}
		localModelMetadata.clearModels();
		probeDedicatedSidecars();

		lastProbeReachable.set(Boolean.FALSE);
		int failures = consecutiveFailures.incrementAndGet();
		if (failures >= failureThreshold && isAiOnline.compareAndSet(true, false)) {
			logger.warn("🚨 AI backend at " + aiBaseUrl + " marked OFFLINE after " + failures + " failures");
			if (alertOnOffline && notificationService != null) {
				notificationService.send(NotificationMessage.builder().title("AI Service Offline")
						.message("AI service at " + aiBaseUrl + " is unreachable (failures: " + failures + "): "
								+ e.getMessage())
						.level(NotificationLevel.CRITICAL).tag("robot").tag("warning").tag("plug").build());
			}
		}
	}

	/**
	 * ping the given endpoint path and check for availability (anything but 404, 401, 403 or connection error)
	 *
	 * @param baseUrl
	 * @param path
	 * @return
	 */
	protected CompletableFuture<Boolean> pingEndpoint(String baseUrl, String path) {
		if (wsClient == null || baseUrl == null || baseUrl.isEmpty()) {
			return CompletableFuture.completedFuture(false);
		}
		WSRequest req = prepareWSRequest(baseUrl, path, Duration.ofSeconds(2));
		if (req == null) {
			return CompletableFuture.completedFuture(false);
		}
		return req.get().thenApply(res -> {
			int status = res.getStatus();
			return status < 500 && status != 404 && status != 401 && status != 403;
		}).exceptionally(e -> false).toCompletableFuture();
	}

	protected CompletableFuture<Boolean> pingEndpoint(String path) {
		return pingEndpoint(aiBaseUrl, path);
	}

	private String extractErrorMessageIfPresent(String json) {
		if (json == null || json.trim().isEmpty()) {
			return null;
		}
		try {
			JsonNode node = Json.parse(json);
			if (node.has("error")) {
				JsonNode errorNode = node.get("error");
				if (errorNode.isTextual()) {
					return errorNode.asText();
				} else if (errorNode.has("message") && errorNode.get("message").isTextual()) {
					return errorNode.get("message").asText();
				}
				return errorNode.toString();
			}
		} catch (Exception e) {
			// not valid JSON or parsing error
		}
		return null;
	}

	@Override
	public void stop() {
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public CompletableFuture<Void> submitApiRequest(RemoteApiRequest request) {

		// 1. check if we have an API token set and whether this token is valid
		switch (request.getInternalApiKey()) {
		case "":
			request.setOutcome(Outcome.UNAUTHORIZED);
			request.setResult(Optional.of(Json.newObject().put(RESPONSE_ERROR, "No api-key available.").toString()));
			logger.info("ai.request id={} lane={} model={} user={} queueMs=0 upstreamMs=0 totalMs={} outcome={}",
					request.getId(), request.getLane(), request.getModel(), request.getUsername(),
					request.getTotalDurationMs(), request.getOutcome());
			return CompletableFuture.completedFuture(null);
		default:
			break;
		}

		// 2.1 fast track credit requests
		if (request.isCreditRequest()) {
			request.setOutcome(Outcome.OK);
			request.setResult(checkCredits(request.getUserApiKey()));
			logger.info("ai.request id={} lane={} model={} user={} queueMs=0 upstreamMs=0 totalMs={} outcome={}",
					request.getId(), request.getLane(), request.getModel(), request.getUsername(),
					request.getTotalDurationMs(), request.getOutcome());
			return CompletableFuture.completedFuture(null);
		}

		// 2.2 fast track models request
		if (request.isModelsRequest()) {
			return dispatchWithPermit(request);
		}

		// 3. check and map requested model
		preProcessRequest(request);

		// 4. fast track local documentation API requests and internal system requests
		if ((request.getUserApiKey().equals(getInternalDocumentationAPIKey()) && request.getRequestedTokens() <= 1)
				|| request.getUserApiKey().equals(getInternalSystemKey())) {
			return dispatchWithPermit(request);
		}

		// 5. check authorization from DB: check available credits for this request, if sufficient update credits
		Optional<String> errorResponse = checkAndUpdateCredits(request.getUserApiKey(), request.getRequestedTokens());
		// if an error response is returned, abort and return it directly
		if (errorResponse.isPresent()) {
			if (errorResponse.get().contains("No valid API key")) {
				request.setOutcome(Outcome.UNAUTHORIZED);
			} else {
				request.setOutcome(Outcome.NO_CREDITS);
			}
			request.setResult(errorResponse);
			request.cancel();

			logger.info("ai.request id={} lane={} model={} user={} queueMs=0 upstreamMs=0 totalMs={} outcome={}",
					request.getId(), request.getLane(), request.getModel(), request.getUsername(),
					request.getTotalDurationMs(), request.getOutcome());

			return CompletableFuture.completedFuture(null);
		}

		// 6. submit and wait for timeout
		return dispatchWithPermit(request);
	}

	private CompletableFuture<Void> dispatchWithPermit(RemoteApiRequest request) {
		String userKey = (request.getUserApiKey() != null && !request.getUserApiKey().isEmpty())
				? request.getUserApiKey()
				: request.getUsername();
		return laneLimiter.acquire(request.getLane(), userKey).thenCompose(permit -> {
			request.markDispatched();
			if (request.isCanceled()) {
				try {
					permit.close();
				} catch (Exception ex) {
					// ignore
				}
				request.setOutcome(Outcome.TIMEOUT);
				return CompletableFuture.completedFuture(null);
			}
			return processRequest(request).whenComplete((v, e) -> {
				try {
					permit.close();
				} catch (Exception ex) {
					// ignore
				} finally {
					logger.info(
							"ai.request id={} lane={} model={} user={} queueMs={} upstreamMs={} totalMs={} outcome={}",
							request.getId(), request.getLane(), request.getModel(), request.getUsername(),
							request.getQueueDurationMs(), request.getUpstreamDurationMs(), request.getTotalDurationMs(),
							request.getOutcome());
				}
			});
		}).toCompletableFuture();
	}

	/**
	 * run a remote API request for max. msTimeout millisecond; abort on timeout (synchronous wrapper)
	 *
	 * @param request
	 * @return
	 */
	public String submitApiRequestSync(RemoteApiRequest request) {
		try {
			this.submitApiRequest(request).toCompletableFuture().get(request.getMsTimeout() + 1000,
					TimeUnit.MILLISECONDS);
		} catch (Exception e) {
			// ignore
		}
		return request.getResult();
	}

	public CompletionStage<Source<ByteString, ?>> openStream(RemoteApiRequest request) {
		// 1. must have an internal key
		if (request.getInternalApiKey() == null || request.getInternalApiKey().isEmpty()) {
			request.setOutcome(Outcome.UNAUTHORIZED);
			logger.info("ai.request id={} lane={} model={} user={} queueMs=0 upstreamMs=0 totalMs={} outcome={}",
					request.getId(), request.getLane(), request.getModel(), request.getUsername(),
					request.getTotalDurationMs(), request.getOutcome());
			return CompletableFuture.completedFuture(Source.single(sseError("No api-key available.")));
		}
		// 2. map model, apply defaults (same as the buffered path)
		preProcessRequest(request);

		// 3. credits + throttle, unless this is the internal documentation key or internal system key
		boolean internalBypass = (request.getUserApiKey().equals(getInternalDocumentationAPIKey())
				&& request.getRequestedTokens() <= 1) || request.getUserApiKey().equals(getInternalSystemKey());
		if (!internalBypass) {
			Optional<String> error = checkAndUpdateCredits(request.getUserApiKey(), request.getRequestedTokens());
			if (error.isPresent()) {
				if (error.get().contains("No valid API key")) {
					request.setOutcome(Outcome.UNAUTHORIZED);
				} else {
					request.setOutcome(Outcome.NO_CREDITS);
				}
				logger.info("ai.request id={} lane={} model={} user={} queueMs=0 upstreamMs=0 totalMs={} outcome={}",
						request.getId(), request.getLane(), request.getModel(), request.getUsername(),
						request.getTotalDurationMs(), request.getOutcome());
				return CompletableFuture.completedFuture(Source.single(sseRaw(error.get())));
			}
		}
		String userKey = (request.getUserApiKey() != null && !request.getUserApiKey().isEmpty())
				? request.getUserApiKey()
				: request.getUsername();
		return laneLimiter.acquire(request.getLane(), userKey).thenCompose(permit -> {
			request.markDispatched();
			if (request.isCanceled()) {
				try {
					permit.close();
				} catch (Exception ex) {
					// ignore
				}
				request.setOutcome(Outcome.TIMEOUT);
				return CompletableFuture.completedFuture(Source.single(sseError("Request canceled or timed out.")));
			}
			return doOpenStream(request, permit);
		});
	}

	private CompletionStage<Source<ByteString, ?>> doOpenStream(RemoteApiRequest request, AutoCloseable permit) {
		return doOpenStream(request, permit, true, System.currentTimeMillis());
	}

	private CompletionStage<Source<ByteString, ?>> doOpenStream(RemoteApiRequest request, AutoCloseable permit,
			boolean allowColdLoadRetry, long start) {
		if (request.isCanceled()) {
			closeQuietly(permit);
			request.setOutcome(Outcome.TIMEOUT);
			return CompletableFuture.completedFuture(Source.single(sseError("Request canceled or timed out.")));
		}
		final AtomicInteger tokens = new AtomicInteger(0);

		ObjectNode params = request.getParams();
		if (params != null && !params.has("stream_options")) {
			params.set("stream_options", Json.newObject().put("include_usage", true));
		}

		WSRequest wsReq = prepareWSRequest(request.getPath(), streamMaxDuration);
		if (wsReq == null) {
			closeQuietly(permit);
			return CompletableFuture.completedFuture(Source.single(sseError("WSClient is not available")));
		}

		return wsReq.setMethod(REQUEST_METHOD_POST).setBody(params)
				.addHeader(ApiServiceConstants.X_API_MODEL, nss(request.getModel())).stream().thenCompose(res -> {
					if (res.getStatus() != Http.Status.OK) {
						return res.getBody(WSBodyReadables.instance.source()).take(4)
								.runFold(ByteString.emptyByteString(), ByteString::concat, materializer)
								.thenCompose(bs -> {
									String errBody = bs.utf8String();
									if (allowColdLoadRetry
											&& shouldWarmUpUnloadedModel(request, res.getStatus(), errBody)) {
										logger.info(
												"ai.request id={} model={} rejected with status {} while unloaded with response_format; warming up model before retry",
												request.getId(), request.getModel(), res.getStatus());
										return warmUpModel(request.getModel(), remainingTimeout(request)).thenCompose(
												ignored -> doOpenStream(request, permit, false, start));
									}

									closeQuietly(permit);
									request.setOutcome(Outcome.UPSTREAM_ERROR);
									String errMsg = extractErrorMessageIfPresent(errBody);
									String fullMsg = "upstream returned status " + res.getStatus()
											+ (errMsg != null && !errMsg.isEmpty() ? ": " + errMsg
													: (!errBody.isEmpty() ? ": " + errBody : ""));
									logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
											request.getRequestedTokens(), false, fullMsg,
											System.currentTimeMillis() - start);
									logger.warn("ai.request id={} upstream failed: {}", request.getId(), fullMsg);
									logger.info(
											"ai.request id={} lane={} model={} user={} queueMs={} upstreamMs={} totalMs={} outcome={}",
											request.getId(), request.getLane(), request.getModel(), request.getUsername(),
											request.getQueueDurationMs(), request.getUpstreamDurationMs(),
											request.getTotalDurationMs(), request.getOutcome());
									return CompletableFuture.completedFuture(Source.single(sseError(fullMsg)));
								});
					}
					Source<ByteString, ?> streamSource = res.getBody(WSBodyReadables.instance.source())
							// liveness measured on RAW bytes, before framing
							.idleTimeout(streamIdleTimeout)
							// whole SSE events, so a sentinel can never split or be faked by content
							.via(Framing.delimiter(SSE_SEP, MAX_SSE_FRAME, FramingTruncation.ALLOW)).map(frame -> {
								String text = frame.utf8String();
								int total = extractTokensFromChunk(text);
								if (total > 0) {
									tokens.set(total);
								} else if (text.contains("\"content\"")) {
									tokens.incrementAndGet();
								}
								return frame.concat(SSE_SEP);
							})
							// log the REAL outcome (must sit above recover)
							.watchTermination((mat, done) -> {
								done.whenComplete((d, e) -> {
									closeQuietly(permit);
									if (e != null) {
										request.setOutcome(Outcome.UPSTREAM_ERROR);
									}
									logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
											tokens.get() > 0 ? tokens.get() : request.getRequestedTokens(), e == null,
											e == null ? null : e.getLocalizedMessage(),
											System.currentTimeMillis() - start);
									logger.info(
											"ai.request id={} lane={} model={} user={} queueMs={} upstreamMs={} totalMs={} outcome={}",
											request.getId(), request.getLane(), request.getModel(),
											request.getUsername(), request.getQueueDurationMs(),
											request.getUpstreamDurationMs(), request.getTotalDurationMs(),
											request.getOutcome());
								});
								return mat;
							})
							// client always gets a clean terminator instead of a silent cut
							.recover(Throwable.class, () -> sseError("stream ended early"));
					return CompletableFuture.completedFuture(streamSource);
				}).exceptionally(e -> {
					closeQuietly(permit);
					request.setOutcome(Outcome.UPSTREAM_ERROR);
					logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
							request.getRequestedTokens(), false, e.getLocalizedMessage(),
							System.currentTimeMillis() - start);
					logger.info(
							"ai.request id={} lane={} model={} user={} queueMs={} upstreamMs={} totalMs={} outcome={}",
							request.getId(), request.getLane(), request.getModel(), request.getUsername(),
							request.getQueueDurationMs(), request.getUpstreamDurationMs(), request.getTotalDurationMs(),
							request.getOutcome());
					return Source.single(sseError(e.getLocalizedMessage()));
				});
	}

	/** one SSE error event followed by a terminator, so clients always close cleanly */
	private ByteString sseError(String message) {
		return sseRaw(Json.newObject()
				.set("error", Json.newObject().put("message", message).put("type", "upstream_error")).toString());
	}

	private ByteString sseRaw(String jsonPayload) {
		return ByteString.fromString("data: " + jsonPayload + "\n\ndata: [DONE]\n\n");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * retrieve a sorted list of models as list of modelmetadata instances
	 * 
	 * @return
	 */
	public List<ModelMetadata> getModels() {
		return localModelMetadata.getModels();
	}

	/**
	 * resolve a model ID or placeholder (such as "default", "chat", "coding", "vision") to the actual model ID
	 * 
	 * @param modelId
	 * @return resolved model ID
	 */
	public String resolveModel(String modelId) {
		return localModelMetadata.mapModelId(modelId);
	}

	/**
	 * resolve a model ID with a fallback placeholder if the provided modelId is null or empty
	 * 
	 * @param modelId
	 * @param fallbackPlaceholder
	 * @return resolved model ID
	 */
	public String resolveModel(String modelId, String fallbackPlaceholder) {
		if (modelId == null || modelId.trim().isEmpty()
				|| (fallbackPlaceholder != null
						&& !LocalModelMetadata.PLACEHOLDER_DEFAULT.equalsIgnoreCase(fallbackPlaceholder)
						&& LocalModelMetadata.PLACEHOLDER_DEFAULT.equalsIgnoreCase(modelId.trim()))) {
			modelId = fallbackPlaceholder;
		}
		return localModelMetadata.mapModelId(modelId);
	}

	public LocalModelMetadata getLocalModelMetadata() {
		return localModelMetadata;
	}

	public boolean isLlmConfigured() {
		return aiBaseUrl != null && !aiBaseUrl.trim().isEmpty();
	}

	public boolean isSttConfigured() {
		return isLlmConfigured() || !normalizeBaseUrl(sttLongformUrl).isEmpty();
	}

	public boolean isAiConfigured() {
		return isLlmConfigured() || isSttConfigured();
	}

	public boolean isLlmAvailable() {
		return isLlmConfigured() && localModelMetadata != null && localModelMetadata.isTextToTextReady();
	}

	public boolean isSttAvailable() {
		return isSttConfigured() && localModelMetadata != null && localModelMetadata.isSpeechToTextAvailable();
	}

	public record ApiKeyVerificationFailure(int statusCode, String message, String errorType) {
	}

	/**
	 * Check if the given API key is valid (either internal documentation key or valid in the datastore).
	 *
	 * @param apiKey
	 * @return true if valid, false otherwise
	 */
	public boolean isValidApiKey(String apiKey) {
		return isValidApiKey(apiKey, false);
	}

	/**
	 * Check if the given API key is valid, optionally failing closed if the backing datastore is unavailable.
	 *
	 * @param apiKey
	 * @param failClosedIfNoDatastore true in production so an unavailable datastore rejects unknown keys
	 * @return true if valid, false otherwise
	 */
	public boolean isValidApiKey(String apiKey, boolean failClosedIfNoDatastore) {
		if (apiKey == null || apiKey.trim().isEmpty()) {
			return false;
		}
		if (apiKey.equals(getInternalDocumentationAPIKey()) || apiKey.equals(getInternalSystemKey())) {
			return true;
		}
		initDatastoreIfNeeded();
		if (failClosedIfNoDatastore && (datastoreDSId == -1L || datastore == null)) {
			return false;
		}
		Optional<String> check = checkCredits(apiKey);
		return check.isEmpty() || !check.get().contains(RESPONSE_ERROR);
	}

	/**
	 * Validate an API key, apply per-token burst throttling, and deduct {@code requestedTokens} credits when
	 * applicable (skipping credit deduction for internal documentation and system keys).
	 *
	 * @param apiKey                  resolved caller API key
	 * @param requestedTokens         credits to charge for the invocation
	 * @param failClosedIfNoDatastore true in production so an unavailable datastore cannot silently accept arbitrary keys
	 * @return empty if authorized, otherwise structured failure details
	 */
	public Optional<ApiKeyVerificationFailure> verifyAndChargeApiKey(String apiKey, int requestedTokens,
			boolean failClosedIfNoDatastore) {
		if (apiKey == null || apiKey.trim().isEmpty()) {
			return Optional.of(new ApiKeyVerificationFailure(Http.Status.UNAUTHORIZED,
					"Authorization header missing or invalid", "unauthorized"));
		}
		if (apiKey.equals(getInternalDocumentationAPIKey()) || apiKey.equals(getInternalSystemKey())) {
			return Optional.empty();
		}
		initDatastoreIfNeeded();
		if (failClosedIfNoDatastore && (datastoreDSId == -1L || datastore == null)) {
			return Optional.of(new ApiKeyVerificationFailure(Http.Status.SERVICE_UNAVAILABLE,
					"API key verification service unavailable", "service_unavailable"));
		}
		Optional<String> error = checkAndUpdateCredits(apiKey, requestedTokens);
		if (error.isEmpty()) {
			return Optional.empty();
		}
		String errorJson = error.get();
		if (errorJson.contains("Too many requests")) {
			return Optional.of(new ApiKeyVerificationFailure(Http.Status.TOO_MANY_REQUESTS,
					"Too many requests. Please slow down.", "rate_limit_exceeded"));
		}
		if (errorJson.contains("No token credits remaining")) {
			return Optional.of(new ApiKeyVerificationFailure(Http.Status.PAYMENT_REQUIRED,
					"No token credits remaining.", "insufficient_quota"));
		}
		return Optional.of(new ApiKeyVerificationFailure(Http.Status.UNAUTHORIZED,
				"Invalid API key.", "unauthorized"));
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	private CompletionStage<Void> processRequest(RemoteApiRequest request) {
		if (request.isCanceled()) {
			request.setOutcome(Outcome.TIMEOUT);
			return CompletableFuture.completedFuture(null);
		}
		return runApiRequest(request);
	}

	private CompletionStage<Void> runApiRequest(RemoteApiRequest request) {
		return runApiRequest(request, true, System.currentTimeMillis());
	}

	private CompletionStage<Void> runApiRequest(RemoteApiRequest request, boolean allowColdLoadRetry, long start) {
		if (request.isCanceled()) {
			request.setOutcome(Outcome.TIMEOUT);
			return CompletableFuture.completedFuture(null);
		}
		CompletionStage<WSResponse> requestCompletionStage;

		// check request method
		if (request.getMethod().equals(REQUEST_METHOD_POST)) {
			// POST request
			// if a file was posted, we just repost the file
			MultipartFormData<TemporaryFile> formData = request.getMultipartFormData();
			if (formData != null) {
				List<Http.MultipartFormData.FilePart<Source<ByteString, ?>>> fileParts = new LinkedList<>();
				formData.getFiles().forEach(tf -> {
					Source<ByteString, ?> file = FileIO.fromPath(tf.getRef().path());
					FilePart<Source<ByteString, ?>> fp = new FilePart<>(tf.getKey(), tf.getFilename(),
							tf.getContentType(), file, tf.getFileSize());
					fileParts.add(fp);
				});
				List<DataPart> dataParts = new LinkedList<>();
				formData.asFormUrlEncoded().entrySet().forEach(e -> {
					if (e.getValue().length == 1) {
						dataParts.add(new DataPart(e.getKey(), e.getValue()[0]));
					}
				});

				// check if all properties are present based on task
				if (request.getType().equals(REQUEST_TASK_AUDIO_TRANSCRIPTION)) {
					if (fileParts.size() < 1) {
						request.setOutcome(Outcome.BAD_REQUEST);
						request.setResult(Optional.of(Json.newObject()
								.put(RESPONSE_ERROR, "Audio file property missing from request.").toString()));
						return CompletableFuture.completedFuture(null);
					} else if (dataParts.size() < 1 || dataParts.stream().noneMatch(dp -> dp.getKey().equals("model"))) {
						request.setOutcome(Outcome.BAD_REQUEST);
						request.setResult(Optional.of(
								Json.newObject().put(RESPONSE_ERROR, "Model property missing from request.").toString()));
						return CompletableFuture.completedFuture(null);
					}
					// ensure that the model is set on outgoing requests
					request.setModel(dataParts.stream().filter(dp -> dp.getKey().equals("model")).map(dp -> dp.getValue())
							.findAny().orElse(""));
				} else if (request.getType().equals(REQUEST_TASK_IMAGE_EDIT)
						|| request.getType().equals(REQUEST_TASK_IMAGE_VARIATION)) {
					if (fileParts.size() < 1) {
						request.setOutcome(Outcome.BAD_REQUEST);
						request.setResult(Optional.of(Json.newObject()
								.put(RESPONSE_ERROR, "Image file property missing from request.").toString()));
						return CompletableFuture.completedFuture(null);
					}
					// ensure model is present in dataParts; if not, inject request model
					if (dataParts.stream().noneMatch(dp -> dp.getKey().equals("model"))) {
						dataParts.add(new DataPart("model", request.getModel()));
					} else {
						request.setModel(dataParts.stream().filter(dp -> dp.getKey().equals("model"))
								.map(dp -> dp.getValue()).findAny().orElse(request.getModel()));
					}
				} else {
					if (fileParts.size() < 1) {
						request.setOutcome(Outcome.BAD_REQUEST);
						request.setResult(Optional.of(Json.newObject()
								.put(RESPONSE_ERROR, "File property missing from request.").toString()));
						return CompletableFuture.completedFuture(null);
					}
					if (dataParts.stream().anyMatch(dp -> dp.getKey().equals("model"))) {
						request.setModel(dataParts.stream().filter(dp -> dp.getKey().equals("model"))
								.map(dp -> dp.getValue()).findAny().orElse(request.getModel()));
					}
				}

				// prepare all items for the request
				List<Object> ll = new LinkedList<>();
				ll.addAll(fileParts);
				ll.addAll(dataParts);
				WSRequest multipartReq = prepareWSRemoteAPIRequest(request);
				if (multipartReq == null) {
					request.setOutcome(Outcome.UPSTREAM_ERROR);
					request.setResult(Optional.of(request.errorMessage("WSClient is not available").toString()));
					return CompletableFuture.completedFuture(null);
				}
				requestCompletionStage = multipartReq.post(Source.from(ll));
			}
			// otherwise we post the request params
			else {
				WSRequest postReq = prepareWSRemoteAPIRequest(request);
				if (postReq == null) {
					request.setOutcome(Outcome.UPSTREAM_ERROR);
					request.setResult(Optional.of(request.errorMessage("WSClient is not available").toString()));
					return CompletableFuture.completedFuture(null);
				}
				requestCompletionStage = postReq.post(request.getParams());
			}
		} else {
			// GET request
			WSRequest getReq = prepareWSRemoteAPIRequest(request);
			if (getReq == null) {
				request.setOutcome(Outcome.UPSTREAM_ERROR);
				request.setResult(Optional.of(request.errorMessage("WSClient is not available").toString()));
				return CompletableFuture.completedFuture(null);
			}
			requestCompletionStage = getReq.get();
		}

		// run request asynchronously without blocking threads
		return requestCompletionStage.thenCompose(res -> {
			logger.trace("AI API request: " + aiBaseUrl + request.getPath() + " -> " + request.getModel() + " ["
					+ (System.currentTimeMillis() - start) + "ms]");

			// 1. Check for non-200 status codes
			if (res.getStatus() != Http.Status.OK) {
				String errorMsg = res.getBody();
				if (allowColdLoadRetry && shouldWarmUpUnloadedModel(request, res.getStatus(), errorMsg)) {
					logger.info(
							"ai.request id={} model={} rejected with status {} while unloaded with response_format; warming up model before retry",
							request.getId(), request.getModel(), res.getStatus());
					return warmUpModel(request.getModel(), remainingTimeout(request))
							.thenCompose(ignored -> runApiRequest(request, false, start));
				}
				logger.warn("ai.request id={} upstream failed with status {}: {}", request.getId(), res.getStatus(),
						errorMsg);
				request.setOutcome(Outcome.UPSTREAM_ERROR);
				request.setResult(Optional.of(
						request.errorMessage("API returned status " + res.getStatus() + ": " + errorMsg).toString()));
				if (!request.isModelsRequest()) {
					logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
							request.getRequestedTokens(), false, "API returned status " + res.getStatus(),
							System.currentTimeMillis() - start);
				}
				return CompletableFuture.completedFuture(null);
			}

			// 2. Handle binary responses with streaming
			if (request.getType().equals(REQUEST_TASK_IMAGE_GENERATION)
					|| request.getType().equals(REQUEST_TASK_IMAGE_EDIT)
					|| request.getType().equals(REQUEST_TASK_IMAGE_VARIATION)) {
				String token = UUID.randomUUID().toString();
				TemporaryFile tif = play.libs.Files.singletonTemporaryFileCreator().create("generatedImage", ".png");
				File tempImageFile = tif.path().toFile();

				return res.getBody(WSBodyReadables.instance.source())
						.runWith(FileIO.toPath(tempImageFile.toPath()), materializer).thenAccept(ioResult -> {
							// cache for 1 minute
							cache.set("ai_image_" + token, tempImageFile.getAbsolutePath(),
									(int) Duration.ofMinutes(1).toSeconds());
							String ownerKey = (request.getUserApiKey() != null && !request.getUserApiKey().isEmpty())
									? request.getUserApiKey()
									: (request.getUsername() != null ? request.getUsername() : "");
							if (!ownerKey.isEmpty()) {
								cache.set("ai_image_owner_" + token, ownerKey,
										(int) Duration.ofMinutes(1).toSeconds());
							}
							request.setOutcome(Outcome.OK);
							String prompt = "";
							if (request.getParams() != null && request.getParams().has(REQUEST_PROMPT)) {
								prompt = request.getParams().path(REQUEST_PROMPT).asText("");
							} else if (request.getMultipartFormData() != null) {
								String[] promptArr = request.getMultipartFormData().asFormUrlEncoded().get(REQUEST_PROMPT);
								if (promptArr != null && promptArr.length > 0) {
									prompt = promptArr[0];
								}
							}
							request.setResult(Optional.of(Json.newObject().put("image_id", token)
									.put("prompt", prompt).toString()));
							if (!request.isModelsRequest()) {
								logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
										request.getRequestedTokens(), true, null, System.currentTimeMillis() - start);
							}
						});
			} else if (request.getType().equals(REQUEST_TASK_SPEECH_GENERATION)) {
				TemporaryFile tif = play.libs.Files.singletonTemporaryFileCreator().create("generatedSpeech", ".mp3");
				File tempSpeechFile = tif.path().toFile();

				return res.getBody(WSBodyReadables.instance.source())
						.runWith(FileIO.toPath(tempSpeechFile.toPath()), materializer).thenAccept(ioResult -> {
							request.setOutcome(Outcome.OK);
							request.setResult(Optional.of(tempSpeechFile.getAbsolutePath()));
							if (!request.isModelsRequest()) {
								logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
										request.getRequestedTokens(), true, null, System.currentTimeMillis() - start);
							}
						});
			}
			// Handle textual responses directly in memory
			else {
				String responseBody = res.getBody();
				if (request.isModelsRequest()) {
					boolean forceSidecarRefresh = "SYSTEM".equals(request.getUsername());
					return enrichModelsResponseFromSidecars(responseBody, forceSidecarRefresh).thenAccept(mergedBody -> {
						request.setOutcome(Outcome.OK);
						request.setResult(Optional.of(mergedBody));
					});
				}
				request.setOutcome(Outcome.OK);
				request.setResult(Optional.of(responseBody));
				if (!request.isModelsRequest()) {
					int actualTokens = 1;
					try {
						JsonNode responseJson = Json.parse(responseBody);
						if (responseJson.has("usage") && responseJson.get("usage").has("total_tokens")) {
							actualTokens = responseJson.get("usage").path("total_tokens").asInt(1);
						} else {
							actualTokens = estimatePromptTokens(request.getParams())
									+ estimateResponseTokens(responseJson);
						}
					} catch (Exception e) {
						actualTokens = request.getRequestedTokens();
					}
					logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()), actualTokens,
							true, null, System.currentTimeMillis() - start);
				}
				return CompletableFuture.completedFuture(null);
			}
		}).exceptionally((e) -> {
			request.setOutcome(Outcome.UPSTREAM_ERROR);
			request.setResult(Optional
					.of(request.errorMessage("API request execution problem: " + e.getLocalizedMessage()).toString()));
			logger.error("AI API request: " + aiBaseUrl + request.getPath() + " ["
					+ (System.currentTimeMillis() - start) + "ms]: " + e.getLocalizedMessage());
			if (!request.isModelsRequest()) {
				logModelInvocation(request, request.getModel(), mapTaskToType(request.getType()),
						request.getRequestedTokens(), false, e.getLocalizedMessage(),
						System.currentTimeMillis() - start);
			}
			return null;
		});
	}

	/**
	 * Determines whether an upstream error looks like an inference backend (specifically LM Studio)
	 * rejecting an unloaded model because structured output ({@code response_format}) was requested
	 * on a cold start.
	 *
	 * <p><strong>Why this happens:</strong> LM Studio's {@code /v1/chat/completions} endpoint supports
	 * Just-In-Time (JIT) loading of unloaded models on plain chat requests (such as the Local AI
	 * documentation examples). However, when {@code response_format} (e.g. {@code json_schema} used by
	 * the Text Analysis tool) is present while the target model is not yet loaded in memory, LM Studio
	 * validates structured-output/grammar state before JIT loading completes and rejects the request as
	 * "not loaded" or "model not found", which Data Foundry surfaces as HTTP 502.
	 *
	 * <p><strong>How we recover:</strong> When this signature is detected on a structured-output chat
	 * completion, {@link #warmUpModel(String, Duration)} sends one minimal plain {@code /chat/completions}
	 * request (no {@code response_format}, {@code max_tokens: 1}) for the same model and {@code X-API-Model}
	 * routing header to trigger JIT loading, and the caller retries the original request exactly once.
	 */
	protected boolean shouldWarmUpUnloadedModel(RemoteApiRequest request, int status, String errorBody) {
		if (request == null || !request.isChatCompletionRequest()) {
			return false;
		}
		String model = request.getModel();
		if (model == null || model.trim().isEmpty()) {
			return false;
		}
		ObjectNode params = request.getParams();
		if (params == null || !params.hasNonNull("response_format")) {
			return false;
		}
		// Never retry auth/rate-limit errors; only intercept unloaded-model rejections.
		if (status != Http.Status.BAD_REQUEST && status != Http.Status.NOT_FOUND && status < 500) {
			return false;
		}
		return isUnloadedModelErrorMessage(errorBody);
	}

	private static boolean isUnloadedModelErrorMessage(String errorBody) {
		if (errorBody == null || errorBody.trim().isEmpty()) {
			return false;
		}
		String lower = errorBody.toLowerCase(Locale.ROOT);
		return lower.contains("not loaded")
				|| lower.contains("no models loaded")
				|| lower.contains("model_not_found")
				|| lower.contains("model not found")
				|| lower.contains("does not exist");
	}

	/**
	 * Sends a minimal plain {@code /chat/completions} request (without {@code response_format}) to
	 * trigger LM Studio JIT loading for {@code modelId}. Concurrent cold-start callers for the same
	 * model share a single in-flight warm-up future so the backend is not stampeded.
	 */
	protected CompletableFuture<Void> warmUpModel(String modelId, Duration timeout) {
		CompletableFuture<Void> created = new CompletableFuture<>();
		CompletableFuture<Void> existing = inFlightWarmups.putIfAbsent(modelId, created);
		if (existing != null) {
			return existing;
		}

		WSRequest warmUpReq = prepareWSRequest("/chat/completions", timeout);
		if (warmUpReq == null) {
			inFlightWarmups.remove(modelId, created);
			created.completeExceptionally(new IllegalStateException("WSClient is not available"));
			return created;
		}

		ObjectNode warmUpPayload = buildWarmUpPayload(modelId);
		// Preserve X-API-Model so nginx/dispatchers route the warm-up to the exact same backend pool.
		warmUpReq.addHeader(ApiServiceConstants.X_API_MODEL, nss(modelId))
				.post(warmUpPayload)
				.whenComplete((res, err) -> {
					inFlightWarmups.remove(modelId, created);
					if (err != null) {
						logger.warn("ai.warmup model={} failed: {}", modelId, err.getMessage());
						created.completeExceptionally(err);
					} else {
						logger.info("ai.warmup model={} completed with status {}", modelId, res.getStatus());
						created.complete(null);
					}
				});

		return created;
	}

	private static ObjectNode buildWarmUpPayload(String modelId) {
		ObjectNode payload = Json.newObject();
		payload.put(REQUEST_MODEL, modelId);
		payload.putArray(REQUEST_MESSAGES).addObject()
				.put("role", "user")
				.put("content", "hi");
		payload.put(REQUEST_MAX_TOKENS, 1);
		payload.put(REQUEST_STREAM, false);
		return payload;
	}

	private static Duration remainingTimeout(RemoteApiRequest request) {
		long elapsedMs = Math.max(0L, System.currentTimeMillis() - request.getCreatedAt());
		long remainingMs = Math.max(1000L, request.getMsTimeout() - elapsedMs);
		return Duration.ofMillis(remainingMs);
	}

	private static void closeQuietly(AutoCloseable resource) {
		if (resource != null) {
			try {
				resource.close();
			} catch (Exception ignored) {
				// ignore
			}
		}
	}

	public AiLaneLimiter getLaneLimiter() {
		return laneLimiter;
	}

	public String getImagesUrl() {
		return imagesUrl;
	}

	public String getSttLongformUrl() {
		return sttLongformUrl;
	}

	public String getSttRealtimeUrl() {
		return sttRealtimeUrl;
	}

	private volatile String cachedImagesModelsJson = "";
	private volatile String cachedSttModelsJson = "";

	private CompletableFuture<String> fetchSidecarModelsJson(String sidecarBaseUrl) {
		if (wsClient == null || sidecarBaseUrl == null || sidecarBaseUrl.trim().isEmpty()) {
			return CompletableFuture.completedFuture("");
		}
		String cleanBase = sidecarBaseUrl.endsWith("/")
				? sidecarBaseUrl.substring(0, sidecarBaseUrl.length() - 1)
				: sidecarBaseUrl;
		if (cleanBase.equalsIgnoreCase(aiBaseUrl)) {
			return CompletableFuture.completedFuture("");
		}
		WSRequest req = prepareWSRequest(cleanBase, "/models", Duration.ofSeconds(2));
		if (req == null) {
			return CompletableFuture.completedFuture("");
		}
		return req.get().thenApply(res -> res.getStatus() == Http.Status.OK ? res.getBody() : "")
				.exceptionally(e -> "").toCompletableFuture();
	}

	protected CompletableFuture<String> enrichModelsResponseFromSidecars(String primaryJson, boolean forceRefresh) {
		if (!forceRefresh && (!cachedImagesModelsJson.isEmpty() || !cachedSttModelsJson.isEmpty())) {
			List<String> cachedSidecars = new LinkedList<>();
			if (!cachedImagesModelsJson.isEmpty()) {
				cachedSidecars.add(cachedImagesModelsJson);
			}
			if (!cachedSttModelsJson.isEmpty()) {
				cachedSidecars.add(cachedSttModelsJson);
			}
			return CompletableFuture.completedFuture(
					localModelMetadata.mergeModelJsonResponses(primaryJson, cachedSidecars));
		}

		CompletableFuture<String> imgModelsFuture = fetchSidecarModelsJson(imagesUrl);
		CompletableFuture<String> sttModelsFuture = fetchSidecarModelsJson(sttLongformUrl);
		return CompletableFuture.allOf(imgModelsFuture, sttModelsFuture).thenApply(v -> {
			List<String> sidecarJsons = new LinkedList<>();
			String imgJson = imgModelsFuture.join();
			if (imgJson != null && !imgJson.isEmpty()) {
				cachedImagesModelsJson = imgJson;
				sidecarJsons.add(imgJson);
			}
			String sttJson = sttModelsFuture.join();
			if (sttJson != null && !sttJson.isEmpty()) {
				cachedSttModelsJson = sttJson;
				sidecarJsons.add(sttJson);
			}
			return sidecarJsons.isEmpty() ? primaryJson
					: localModelMetadata.mergeModelJsonResponses(primaryJson, sidecarJsons);
		});
	}

	protected WSRequest prepareWSRequest(String baseUrl, String path, Duration timeout) {
		if (wsClient == null || baseUrl == null || baseUrl.isEmpty()) {
			return null;
		}
		WSRequest req = wsClient.url(baseUrl + path).setRequestTimeout(timeout);
		if (localAIAPIKey != null && !localAIAPIKey.trim().isEmpty()) {
			String trimmedKey = localAIAPIKey.trim();
			String authHeader = trimmedKey.startsWith("Bearer ") ? trimmedKey : "Bearer " + trimmedKey;
			req = req.addHeader("Authorization", authHeader);
		}
		return req;
	}

	protected WSRequest prepareWSRequest(String path, Duration timeout) {
		return prepareWSRequest(aiBaseUrl, path, timeout);
	}

	protected WSRequest prepareWSRemoteAPIRequest(RemoteApiRequest request) {
		String targetBaseUrl = aiBaseUrl;
		String reqType = request.getType();
		if (REQUEST_TASK_AUDIO_TRANSCRIPTION.equals(reqType) && sttLongformUrl != null
				&& !sttLongformUrl.isEmpty()) {
			targetBaseUrl = sttLongformUrl.endsWith("/")
					? sttLongformUrl.substring(0, sttLongformUrl.length() - 1)
					: sttLongformUrl;
		} else if ((REQUEST_TASK_IMAGE_GENERATION.equals(reqType) || REQUEST_TASK_IMAGE_EDIT.equals(reqType)
				|| REQUEST_TASK_IMAGE_VARIATION.equals(reqType)) && imagesUrl != null && !imagesUrl.isEmpty()) {
			targetBaseUrl = imagesUrl.endsWith("/")
					? imagesUrl.substring(0, imagesUrl.length() - 1)
					: imagesUrl;
		}
		WSRequest req = prepareWSRequest(targetBaseUrl, request.getPath(), Duration.ofMillis(request.getMsTimeout()));
		if (req != null) {
			req = req.addHeader(ApiServiceConstants.X_API_MODEL, nss(request.getModel()));
		}
		return req;
	}

	public List<List<Double>> dispatchEmbeddingRequest(String username, List<String> contentToEmbed) {
		long start = System.currentTimeMillis();
		// create request
		ObjectNode jsonPayload = Json.newObject();
		jsonPayload.put("model", LOCALAI_EMBEDDING_MODEL_DEFAULT);
		jsonPayload.set("input", Json.toJson(contentToEmbed));

		try {
			WSRequest req = prepareWSRequest("/embeddings",
					Duration.ofMillis(ApiServiceConstants.API_REQUEST_DEFAULT_TIMEOUT_MS));
			if (req == null) {
				logger.error("❌ Failed to fetch embeddings from AI backend: wsClient is null");
				return new LinkedList<>();
			}
			WSResponse res = req.post(jsonPayload).toCompletableFuture()
					.get(ApiServiceConstants.API_REQUEST_DEFAULT_TIMEOUT_MS + 1000, TimeUnit.MILLISECONDS);

			if (res.getStatus() == Http.Status.OK) {
				JsonNode responseJson = res.asJson();
				if (responseJson.has("data") && responseJson.get("data").isArray()) {
					int embeddingTokens = 1;
					if (responseJson.has("usage") && responseJson.get("usage").has("total_tokens")) {
						embeddingTokens = responseJson.get("usage").path("total_tokens").asInt(1);
					} else {
						int charCount = contentToEmbed.stream().mapToInt(String::length).sum();
						embeddingTokens = Math.max(1, charCount / 4);
					}
					logModelInvocation("SYSTEM", username, LOCALAI_EMBEDDING_MODEL_DEFAULT, "embeddings",
							embeddingTokens, true, null, System.currentTimeMillis() - start);
					return StreamSupport.stream(responseJson.get("data").spliterator(), false).map(item -> {
						JsonNode embeddingNode = item.get("embedding");
						return StreamSupport.stream(embeddingNode.spliterator(), false).map(JsonNode::asDouble)
								.collect(Collectors.toList());
					}).collect(Collectors.toList());
				}
			}
			logModelInvocation("SYSTEM", username, LOCALAI_EMBEDDING_MODEL_DEFAULT, "embeddings", 1, false,
					"Status code: " + res.getStatus(), System.currentTimeMillis() - start);
		} catch (Exception e) {
			logger.error("❌ Failed to fetch embeddings from AI backend: " + e.getMessage());
			logModelInvocation("SYSTEM", username, LOCALAI_EMBEDDING_MODEL_DEFAULT, "embeddings", 1, false,
					e.getMessage(), System.currentTimeMillis() - start);
		}

		return new LinkedList<>();
	}

	public String getInternalDocumentationAPIKey() {
		return internalDocumentationAPIKey;
	}

	public String getInternalSystemKey() {
		return internalSystemKey;
	}

	/**
	 * parse a chat completion response from the AI backend
	 *
	 * @param jsonResponse
	 * @return
	 */
	public ObjectNode parseChatCompletionResponse(String jsonResponse) {
		ObjectNode result = Json.newObject();
		try {
			JsonNode jn = Json.parse(jsonResponse);

			// check for error
			if (jn.has(RESPONSE_ERROR)) {
				result.set(RESPONSE_ERROR, jn.get(RESPONSE_ERROR));
				return result;
			}

			// check for choices
			if (jn.has("choices") && jn.get("choices").isArray() && jn.get("choices").size() > 0) {
				JsonNode choice = jn.get("choices").get(0);
				if (choice.has("message")) {
					JsonNode message = choice.get("message");
					result.put(RESPONSE_ROLE, message.path(RESPONSE_ROLE).asText("assistant"));
					result.put(RESPONSE_CONTENT, message.path(RESPONSE_CONTENT).asText(""));
				}
				result.put(RESPONSE_FINISH_REASON, choice.path("finish_reason").asText(""));
			} else if (jn.has(RESPONSE_CONTENT)) {
				// fallback for non-OpenAI responses that might already be flat
				result.put(RESPONSE_ROLE, jn.path(RESPONSE_ROLE).asText("assistant"));
				result.put(RESPONSE_CONTENT, jn.path(RESPONSE_CONTENT).asText(""));
			}

			// extract usage/cost
			if (jn.has("usage")) {
				result.put(RESPONSE_COST, jn.get("usage").path("total_tokens").asInt(0));
			}

		} catch (Exception e) {
			result.put(RESPONSE_ERROR, "Failed to parse AI response: " + e.getMessage());
		}
		return result;
	}

	private String mapTaskToType(String task) {
		if (task == null) {
			return "unknown";
		}
		switch (task) {
		case REQUEST_TASK_CHAT_COMPLETION:
		case REQUEST_TASK_COMPLETION:
			return "t2t";
		case REQUEST_TASK_IMAGE_GENERATION:
			return "tti";
		case REQUEST_TASK_IMAGE_EDIT:
			return "image_edit";
		case REQUEST_TASK_IMAGE_VARIATION:
			return "i2i";
		case REQUEST_TASK_SPEECH_GENERATION:
			return "tts";
		case REQUEST_TASK_AUDIO_TRANSCRIPTION:
			return "stt";
		case REQUEST_TASK_EMBEDDING:
			return "embeddings";
		default:
			return task;
		}
	}

	private static final int MAX_STORED_PROMPT_LENGTH = 4000;

	public Optional<Person> findPersonByEmailSafely(String email) {
		if (email == null || email.trim().isEmpty()) {
			return Optional.empty();
		}
		try {
			return Person.findByEmail(email.trim());
		} catch (Exception | LinkageError ignored) {
			// Ebean DB may be unavailable in isolated unit tests
			return Optional.empty();
		}
	}

	private static String extractAuditPrompt(RemoteApiRequest request) {
		if (request == null) {
			return "";
		}
		if (!request.getAuditPrompt().isEmpty()) {
			return request.getAuditPrompt();
		}
		if (request.getParams() != null && request.getParams().has(REQUEST_PROMPT)) {
			return request.getParams().path(REQUEST_PROMPT).asText("");
		}
		if (request.getMultipartFormData() != null && request.getMultipartFormData().asFormUrlEncoded() != null) {
			String[] promptArr = request.getMultipartFormData().asFormUrlEncoded().get(REQUEST_PROMPT);
			if (promptArr != null && promptArr.length > 0 && promptArr[0] != null) {
				return promptArr[0];
			}
		}
		return "";
	}

	public void logModelInvocation(RemoteApiRequest request, String model, String modelType, int requestedTokens,
			boolean success, String errorMessage, long durationMs) {
		String explicitUser = request != null ? request.getUsername() : null;
		String apiKey = request != null ? request.getUserApiKey() : null;
		long explicitUserId = request != null ? request.getUserId() : -1L;
		long explicitProjectId = request != null ? request.getProjectId() : -1L;
		String auditPrompt = ("image_edit".equals(modelType) || "i2i".equals(modelType))
				? extractAuditPrompt(request)
				: null;
		logModelInvocation(apiKey, explicitUser, explicitUserId, explicitProjectId, auditPrompt, model, modelType,
				requestedTokens, success, errorMessage, durationMs);
	}

	public void logModelInvocation(String apiKey, String model, String modelType, int requestedTokens, boolean success,
			String errorMessage, long durationMs) {
		logModelInvocation(apiKey, null, -1L, -1L, null, model, modelType, requestedTokens, success, errorMessage,
				durationMs);
	}

	public void logModelInvocation(String apiKey, String explicitUsername, String model, String modelType,
			int requestedTokens, boolean success, String errorMessage, long durationMs) {
		logModelInvocation(apiKey, explicitUsername, -1L, -1L, null, model, modelType, requestedTokens, success,
				errorMessage, durationMs);
	}

	private void logModelInvocation(String apiKey, String explicitUsername, long explicitUserId, long explicitProjectId,
			String prompt, String model, String modelType, int requestedTokens, boolean success, String errorMessage,
			long durationMs) {
		dbLogExecutor.submit(() -> {
			try {
				initDatastoreIfNeeded();
				if (localAiUsageStore == null) {
					return;
				}

				String username = "SYSTEM";
				String email = "system@df";
				long projectId = explicitProjectId;
				long userId = explicitUserId;

				if (apiKey != null && !apiKey.isEmpty() && !apiKey.equals("SYSTEM")) {
					ApiKeyDetails details = getApiKeyDetails(apiKey);
					if (details != null) {
						if (details.userId() > 0) {
							userId = details.userId();
						}
						username = (details.username() != null && !details.username().isEmpty()) ? details.username()
								: (explicitUsername != null && !explicitUsername.trim().isEmpty() ? explicitUsername
										: details.email());
						email = details.email();
						projectId = details.projectId();
					} else if (apiKey.equals(getInternalDocumentationAPIKey())
							|| apiKey.equals(getInternalSystemKey())) {
						if (explicitUsername != null && !explicitUsername.trim().isEmpty()
								&& !"SYSTEM".equalsIgnoreCase(explicitUsername)) {
							username = explicitUsername;
							email = explicitUsername.contains("@") ? explicitUsername : explicitUsername + "@df";
						} else {
							username = "SYSTEM";
							email = "system@df";
						}
					} else {
						username = explicitUsername != null && !explicitUsername.trim().isEmpty() ? explicitUsername
								: "UNKNOWN";
						email = apiKey;
					}
				} else if ("SYSTEM".equals(apiKey)) {
					if (explicitUsername != null && !explicitUsername.trim().isEmpty()
							&& !"SYSTEM".equalsIgnoreCase(explicitUsername)) {
						username = explicitUsername;
						email = explicitUsername.contains("@") ? explicitUsername : explicitUsername + "@df";
					} else {
						username = "SYSTEM";
						email = "system@df";
					}
				}

				if (userId <= 0 && username != null && !username.isEmpty() && !"SYSTEM".equalsIgnoreCase(username)
						&& !"UNKNOWN".equalsIgnoreCase(username)) {
					String lookupEmail = email.contains("@") ? email : username;
					Optional<Person> personOpt = findPersonByEmailSafely(lookupEmail);
					if (personOpt.isPresent() && personOpt.get().getId() != null) {
						Person p = personOpt.get();
						userId = p.getId();
						String resolvedEmail = resolvePersonUsername(p, username);
						if (!resolvedEmail.isEmpty()) {
							username = resolvedEmail;
						}
						if (!p.getEmail().trim().isEmpty()) {
							email = p.getEmail().trim();
						}
					}
				}

				ObjectNode dataNode = Json.newObject();
				dataNode.put("success", success);
				dataNode.put("tokens", requestedTokens);
				dataNode.put("duration", durationMs);
				dataNode.put("projectId", projectId);
				if (userId > 0) {
					dataNode.put("userId", userId);
				}
				dataNode.put("email", email);
				if (prompt != null && !prompt.isEmpty()
						&& ("image_edit".equals(modelType) || "i2i".equals(modelType))) {
					String storedPrompt = prompt.length() > MAX_STORED_PROMPT_LENGTH
							? prompt.substring(0, MAX_STORED_PROMPT_LENGTH)
							: prompt;
					dataNode.put("prompt", storedPrompt);
				}
				if (errorMessage != null && !errorMessage.isEmpty()) {
					dataNode.put("error", errorMessage);
				}

				String pp3Value = success ? "success" : "error";

				localAiUsageStore.internalAddRecord("local_ai_service", username, modelType, pp3Value,
						new java.util.Date(), model != null ? model : "unknown", dataNode);
			} catch (Exception e) {
				logger.error("Failed to log model invocation: ", e);
			}
		});
	}

	/**
	 * Extracts total_tokens from an SSE stream chunk using pattern matching.
	 *
	 * @param chunk the Server-Sent Event stream chunk
	 * @return the total tokens value if present, otherwise 0
	 */
	private int extractTokensFromChunk(String chunk) {
		if (chunk == null) {
			return 0;
		}
		try {
			java.util.regex.Matcher m = TOTAL_TOKENS_PATTERN.matcher(chunk);
			if (m.find()) {
				return Integer.parseInt(m.group(1));
			}
		} catch (Exception e) {
			// ignore
		}
		return 0;
	}

	/**
	 * Estimates the number of prompt tokens from request parameters based on character count as a fallback for legacy
	 * or non-compliant backends (Option A fallback).
	 *
	 * @param params the JSON parameters of the request
	 * @return estimated prompt token count (approx. 1 token per 4 characters)
	 */
	private int estimatePromptTokens(JsonNode params) {
		if (params == null) {
			return 0;
		}
		int charCount = 0;
		if (params.has("messages") && params.get("messages").isArray()) {
			for (JsonNode msg : params.get("messages")) {
				charCount += msg.path("content").asText("").length();
			}
		} else if (params.has("prompt")) {
			charCount += params.get("prompt").asText("").length();
		}
		return Math.max(1, charCount / 4);
	}

	/**
	 * Estimates the number of response tokens from a JSON response payload based on character count as a fallback for
	 * legacy or non-compliant backends (Option A fallback).
	 *
	 * @param responseJson the JSON response returned by the backend
	 * @return estimated response token count (approx. 1 token per 4 characters)
	 */
	private int estimateResponseTokens(JsonNode responseJson) {
		if (responseJson == null) {
			return 0;
		}
		int charCount = 0;
		if (responseJson.has("choices") && responseJson.get("choices").isArray()
				&& responseJson.get("choices").size() > 0) {
			JsonNode choice = responseJson.get("choices").get(0);
			if (choice.has("message")) {
				charCount += choice.get("message").path("content").asText("").length();
			} else if (choice.has("text")) {
				charCount += choice.get("text").asText("").length();
			}
		}
		return Math.max(1, charCount / 4);
	}

}
