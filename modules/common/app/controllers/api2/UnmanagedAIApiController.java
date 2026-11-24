package controllers.api2;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedList;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.inject.Inject;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import controllers.auth.UserAuth;
import models.Person;
import play.Environment;
import play.Logger;
import play.cache.SyncCacheApi;
import play.libs.F;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.mvc.Controller;
import play.mvc.Http.MultipartFormData;
import play.mvc.Http.MultipartFormData.FilePart;
import play.mvc.Http.Request;
import play.mvc.Http.RequestHeader;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import play.mvc.WebSocket;
import services.api.ApiServiceConstants;
import services.api.GenericApiService;
import services.api.GenericApiService.ApiKeyDetails;
import services.api.ai.AiLane;
import services.api.ai.AiLaneLimiter;
import services.api.ai.LocalModelMetadata;
import services.api.ai.UnmanagedAIApiService;
import services.api.ai.tts.FreeTtsSynthesizer;
import services.api.ai.tts.RobotAudioDsp;
import services.api.ai.tts.SamSynthesizer;
import services.api.remoting.RemoteApiRequest;
import services.api.remoting.RemoteApiRequest.Outcome;

import org.apache.pekko.NotUsed;
import org.apache.pekko.japi.Pair;
import org.apache.pekko.stream.Materializer;
import org.apache.pekko.stream.OverflowStrategy;
import org.apache.pekko.stream.javadsl.Flow;
import org.apache.pekko.stream.javadsl.Sink;
import org.apache.pekko.stream.javadsl.Source;
import org.apache.pekko.stream.javadsl.SourceQueueWithComplete;

public class UnmanagedAIApiController extends Controller implements ApiServiceConstants {

	private static final Logger.ALogger logger = Logger.of(UnmanagedAIApiController.class);
	private static final int MAX_LOG_PROMPT_LENGTH = 2000;

	@Inject
	UnmanagedAIApiService aiApiService;

	@Inject
	SyncCacheApi cache;

	@Inject
	Environment environment;

	@Inject
	services.processing.MediaProcessingService mediaProcessingService;

	@Inject
	controllers.auth.UserAuth userAuth;

	@Inject
	Materializer materializer;

	private volatile java.net.http.HttpClient sharedWsHttpClient;

	java.net.http.HttpClient getSharedWsHttpClient() {
		java.net.http.HttpClient client = this.sharedWsHttpClient;
		if (client == null) {
			synchronized (this) {
				client = this.sharedWsHttpClient;
				if (client == null) {
					client = java.net.http.HttpClient.newBuilder()
							.connectTimeout(Duration.ofSeconds(10))
							.build();
					this.sharedWsHttpClient = client;
				}
			}
		}
		return client;
	}

	private boolean isFailClosedProd() {
		return environment != null && environment.isProd();
	}

	private CompletionStage<AiLaneLimiter.Permit> acquireLanePermit(AiLane lane, String userKey) {
		AiLaneLimiter limiter = aiApiService.getLaneLimiter();
		if (limiter == null) {
			return CompletableFuture.completedFuture(AiLaneLimiter.Permit.NOOP);
		}
		return limiter.acquire(lane, userKey);
	}

	public record ApiCall(String username, String apiKey) {
	}

	record AuditActor(long userId, String username, String email, long projectId, String authType) {
	}

	static String sanitizeForLog(String value) {
		if (value == null || value.isEmpty()) {
			return "";
		}
		int limit = Math.min(value.length(), MAX_LOG_PROMPT_LENGTH);
		StringBuilder sb = new StringBuilder(limit);
		for (int i = 0; i < limit; i++) {
			char c = value.charAt(i);
			if (c == '\r' || c == '\n' || c == '\t' || Character.isISOControl(c)) {
				sb.append(' ');
			} else if (c == '"') {
				sb.append("\\\"");
			} else {
				sb.append(c);
			}
		}
		if (value.length() > MAX_LOG_PROMPT_LENGTH) {
			sb.append("...[truncated]");
		}
		return sb.toString();
	}

	AuditActor resolveAuditActor(Request request, ApiCall call) {
		if (call == null) {
			return new AuditActor(-1L, "UNKNOWN", "", -1L, "unauthorized");
		}
		String apiKey = call.apiKey() != null ? call.apiKey() : "";
		String username = call.username() != null ? call.username().trim() : "";

		if (aiApiService != null && apiKey.equals(aiApiService.getInternalSystemKey())) {
			return new AuditActor(-1L, username.isEmpty() ? "SYSTEM" : username, "", -1L, "system");
		}

		if (aiApiService != null && apiKey.equals(aiApiService.getInternalDocumentationAPIKey())) {
			String sessionUser = (userAuth != null && request != null)
					? userAuth.getUsername(request).orElse("").trim()
					: "";
			if (username.isEmpty()) {
				username = sessionUser;
			}
			long userId = -1L;
			String email = username.contains("@") ? username : "";
			if (!sessionUser.isEmpty()) {
				Optional<Person> personOpt = aiApiService.findPersonByEmailSafely(sessionUser);
				if (personOpt.isPresent()) {
					Person p = personOpt.get();
					if (p.getId() != null) {
						userId = p.getId();
					}
					String resolvedEmail = GenericApiService.resolvePersonUsername(p, sessionUser);
					if (!resolvedEmail.isEmpty()) {
						username = resolvedEmail;
					}
					if (!p.getEmail().trim().isEmpty()) {
						email = p.getEmail().trim();
					}
				}
			}
			return new AuditActor(userId, username.isEmpty() ? "UNKNOWN" : username, email, -1L, "docs_session");
		}

		if (aiApiService != null && !apiKey.isEmpty()) {
			try {
				ApiKeyDetails details = aiApiService.getApiKeyDetails(apiKey);
				if (details != null) {
					String resolvedUsername = (details.username() != null && !details.username().trim().isEmpty())
							? details.username().trim()
							: (!username.isEmpty() ? username
									: (details.email() != null ? details.email() : "UNKNOWN"));
					String email = details.email() != null ? details.email() : "";
					return new AuditActor(details.userId(), resolvedUsername, email, details.projectId(), "api_key");
				}
			} catch (Exception ignored) {
				// Datastore may be unavailable in isolated unit tests
			}
		}

		return new AuditActor(-1L, username.isEmpty() ? "UNKNOWN" : username, "", -1L, "api_key");
	}

	private void logImageSecurityAudit(Request request, AuditActor actor, String requestId, String model,
			boolean hasMask, String status, String prompt) {
		logger.info(
				"ai.security.image_to_image requestId={} path={} authType={} userId={} username={} email={} projectId={} model={} hasMask={} status={} prompt=\"{}\"",
				requestId,
				request != null ? request.path() : "",
				actor.authType(),
				actor.userId(),
				sanitizeForLog(actor.username()),
				sanitizeForLog(actor.email()),
				actor.projectId(),
				sanitizeForLog(model),
				hasMask,
				status,
				sanitizeForLog(prompt));
	}

	Optional<ApiCall> authorize(Request request) {
		String authHeader = request.header("Authorization").orElse("");
		String authorization = "";
		if (authHeader.startsWith("Bearer ")) {
			authorization = authHeader.substring(7).trim();
		}
		String apiKey = checkDocumentationAPIKey(request, authorization);
		if (apiKey == null || apiKey.isEmpty()) {
			return Optional.empty();
		}
		// 1. Internal server-to-server calls (CodingAgent, Chatbot) using the unexposed system key
		if (apiKey.equals(aiApiService.getInternalSystemKey())) {
			String username = request.header(ApiServiceConstants.X_API_USER).orElse("SYSTEM");
			return Optional.of(new ApiCall(username, apiKey));
		}
		// 2. Require an active authenticated user session when using the internal documentation API key
		if (apiKey.equals(aiApiService.getInternalDocumentationAPIKey())) {
			Optional<String> sessionUser = (userAuth != null) ? userAuth.getUsername(request) : Optional.empty();
			if (sessionUser.isEmpty() || !UserAuth.isValidRequestContext(request)) {
				return Optional.empty();
			}
			String username = request.header(ApiServiceConstants.X_API_USER).orElse(sessionUser.get());
			return Optional.of(new ApiCall(username, apiKey));
		}
		String username = request.header(ApiServiceConstants.X_API_USER).orElse("");
		return Optional.of(new ApiCall(username, apiKey));
	}

	private ObjectNode err(String message, String type) {
		ObjectNode result = Json.newObject();
		result.putObject(RESPONSE_ERROR).put(RESPONSE_MESSAGE, message).put("type", type).putNull("param").put("code",
				"");
		return result;
	}

	private Result respond(RemoteApiRequest req, Throwable err, String contentType) {
		Throwable c = (err instanceof java.util.concurrent.CompletionException && err.getCause() != null)
				? err.getCause()
				: err;

		if (c instanceof TimeoutException) {
			return status(GATEWAY_TIMEOUT, err("Deadline of " + req.getMsTimeout() + " ms exceeded.", "timeout"))
					.as(contentType).withHeader("X-Request-Id", req.getId());
		}
		if (c instanceof AiLaneLimiter.LaneFull) {
			AiLaneLimiter.LaneFull full = (AiLaneLimiter.LaneFull) c;
			return status(TOO_MANY_REQUESTS, err("The " + full.lane + " queue is full.", "lane_full")).as(contentType)
					.withHeader("Retry-After", "5").withHeader("X-Request-Id", req.getId());
		}
		if (c != null) {
			return status(BAD_GATEWAY, err("Upstream failure: " + c.getMessage(), "upstream_error")).as(contentType)
					.withHeader("X-Request-Id", req.getId());
		}
		return switch (req.getOutcome()) {
		case OK -> ok(req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		case TIMEOUT ->
			status(GATEWAY_TIMEOUT, req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		case UPSTREAM_ERROR ->
			status(BAD_GATEWAY, req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		case NO_CREDITS ->
			status(PAYMENT_REQUIRED, req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		case UNAUTHORIZED -> unauthorized(req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		case BAD_REQUEST -> badRequest(req.getResult()).as(contentType).withHeader("X-Request-Id", req.getId());
		};
	}

	public CompletionStage<Result> chatCompletion(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		JsonNode json = request.body().asJson();
		if (json == null || !json.isObject()) {
			return CompletableFuture.completedFuture(badRequest(err("Expecting a JSON object", "bad_request")));
		}
		ApiCall call = callOpt.get();

		ObjectNode requestParams = (ObjectNode) json;
		String requestedModel = requestParams.path(REQUEST_MODEL).asText("");
		String resolvedModel = aiApiService.resolveModel(requestedModel, LocalModelMetadata.PLACEHOLDER_DEFAULT);
		requestParams.put(REQUEST_MODEL, resolvedModel);

		// ---- streaming: piped straight through, no actor, no buffer ----
		if (requestParams.path(REQUEST_STREAM).asBoolean(false)) {
			RemoteApiRequest streamRequest = new RemoteApiRequest(REQUEST_TASK_CHAT_COMPLETION, AiLane.LLM.timeoutMs(),
					call.username(), call.apiKey(), -1L, requestParams);
			return aiApiService.openStream(streamRequest)
					.thenApply(body -> ok().chunked(body).as("text/event-stream")
							.withHeader("Cache-Control", "no-cache").withHeader("X-Accel-Buffering", "no")
							.withHeader("X-Request-Id", streamRequest.getId()))
					.exceptionally(err -> respond(streamRequest, err, "application/json"));
		}

		// ---- buffered request ----
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_CHAT_COMPLETION, AiLane.LLM.timeoutMs(),
				call.username(), call.apiKey(), -1L, requestParams);
		return aiApiService.submitApiRequest(req).orTimeout(AiLane.LLM.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, err) -> respond(req, err, "application/json"));
	}

	public CompletionStage<Result> audioTranscription(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		MultipartFormData<TemporaryFile> mpfd = request.body().asMultipartFormData();
		if (mpfd == null || mpfd.isEmpty()) {
			return CompletableFuture.completedFuture(badRequest(err("File to transcribe missing.", "bad_request")));
		}
		ApiCall call = callOpt.get();
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_AUDIO_TRANSCRIPTION, AiLane.STT.timeoutMs(),
				call.username(), call.apiKey(), -1L, Json.newObject());
		req.setMultipartFormData(mpfd);

		return aiApiService.submitApiRequest(req).orTimeout(AiLane.STT.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, err) -> respond(req, err, "application/json"));
	}

	public WebSocket audioTranscriptionStream() {
		return WebSocket.Json.acceptOrResult(requestHeader -> {
			String token = requestHeader.getQueryString("token");
			if (token == null || token.isEmpty()) {
				token = requestHeader.getQueryString("api_token");
			}
			if (token == null || token.isEmpty()) {
				Optional<String> authOpt = requestHeader.header("Authorization");
				if (authOpt.isPresent() && authOpt.get().startsWith("Bearer ")) {
					token = authOpt.get().substring(7).trim();
				}
			}
			boolean validContext = UserAuth.isValidRequestContext(requestHeader);
			String sessionUsername = (userAuth != null && validContext)
					? userAuth.getUsername(requestHeader).orElse("")
					: "";
			if ((token == null || token.isEmpty()) && !sessionUsername.isEmpty()) {
				token = aiApiService.getInternalDocumentationAPIKey();
			}
			token = checkDocumentationAPIKey(requestHeader, token);
			if (token != null && token.equals(aiApiService.getInternalDocumentationAPIKey())
					&& (sessionUsername.isEmpty() || !validContext)) {
				return CompletableFuture
						.completedFuture(play.libs.F.Either.Left(unauthorized(err("Invalid or missing API key", "unauthorized"))));
			}

			Optional<UnmanagedAIApiService.ApiKeyVerificationFailure> authFailure = aiApiService
					.verifyAndChargeApiKey(token, 1, isFailClosedProd());
			if (authFailure.isPresent()) {
				UnmanagedAIApiService.ApiKeyVerificationFailure failure = authFailure.get();
				return CompletableFuture.completedFuture(play.libs.F.Either.Left(
						status(failure.statusCode(), err(failure.message(), failure.errorType()))));
			}

			String targetWsUrl = aiApiService.getSttRealtimeUrl();
			if (targetWsUrl == null || targetWsUrl.isEmpty()) {
				return CompletableFuture.completedFuture(
						play.libs.F.Either.Left(status(BAD_GATEWAY, "Real-time STT service not configured")));
			}

			final String effectiveApiKey = token;
			final boolean isInternalKey = effectiveApiKey.equals(aiApiService.getInternalDocumentationAPIKey())
					|| effectiveApiKey.equals(aiApiService.getInternalSystemKey());
			// For internal documentation sessions, key by the authenticated username (if any) rather than the shared docs key
			final String userKey = isInternalKey ? sessionUsername : effectiveApiKey;
			final long sessionStartMs = System.currentTimeMillis();

			return acquireLanePermit(AiLane.STT_REALTIME, userKey).thenApply(permit -> {
				Source<JsonNode, SourceQueueWithComplete<JsonNode>> source = Source.<JsonNode>queue(64,
						OverflowStrategy.dropHead());
				Pair<SourceQueueWithComplete<JsonNode>, Source<JsonNode, NotUsed>> pair = source
						.preMaterialize(materializer);
				SourceQueueWithComplete<JsonNode> downQueue = pair.first();
				Source<JsonNode, NotUsed> downSource = pair.second();

				final AtomicBoolean permitClosed = new AtomicBoolean(false);
				final Runnable closePermitOnce = () -> {
					if (permitClosed.compareAndSet(false, true)) {
						try {
							permit.close();
						} catch (Exception ignored) {
						}
					}
				};

				final AtomicBoolean logged = new AtomicBoolean(false);
				final java.util.function.BiConsumer<Boolean, String> logOnce = (success, errMsg) -> {
					if (logged.compareAndSet(false, true)) {
						aiApiService.logModelInvocation(effectiveApiKey, sessionUsername, "sherpa-streaming",
								"stt_realtime", 1, success, errMsg, System.currentTimeMillis() - sessionStartMs);
					}
				};

				java.net.http.HttpClient httpClient = getSharedWsHttpClient();
				CompletableFuture<java.net.http.WebSocket> backendWsFuture = httpClient.newWebSocketBuilder()
						.buildAsync(java.net.URI.create(targetWsUrl), new java.net.http.WebSocket.Listener() {
							private final StringBuilder buffer = new StringBuilder();

							@Override
							public CompletionStage<?> onText(java.net.http.WebSocket webSocket, CharSequence data,
									boolean last) {
								buffer.append(data);
								if (last) {
									String fullText = buffer.toString();
									buffer.setLength(0);
									try {
										JsonNode node = Json.parse(fullText);
										downQueue.offer(node);
									} catch (Exception e) {
										// ignore malformed JSON from backend
									}
								}
								return java.net.http.WebSocket.Listener.super.onText(webSocket, data, last);
							}

							@Override
							public void onError(java.net.http.WebSocket webSocket, Throwable error) {
								downQueue.complete();
								closePermitOnce.run();
								logOnce.accept(false, error != null ? error.getMessage() : "backend websocket error");
							}

							@Override
							public CompletionStage<?> onClose(java.net.http.WebSocket webSocket, int statusCode,
									String reason) {
								downQueue.complete();
								closePermitOnce.run();
								logOnce.accept(true, null);
								return java.net.http.WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
							}
						});

				// Clean up permit and downstream queue if the initial backend handshake fails
				backendWsFuture.whenComplete((bWs, err) -> {
					if (err != null) {
						downQueue.complete();
						closePermitOnce.run();
						logOnce.accept(false, err.getMessage());
					}
				});

				// Serialize sendText calls per WebSocket stream (parallel across independent streams)
				final AtomicReference<CompletableFuture<Void>> sendChain = new AtomicReference<>(
						CompletableFuture.completedFuture(null));
				Sink<JsonNode, CompletionStage<org.apache.pekko.Done>> inSink = Sink.foreach(json -> {
					String payload = json.toString();
					sendChain.updateAndGet(prev -> prev.thenCompose(ignored -> backendWsFuture
							.thenCompose(bWs -> bWs.sendText(payload, true).thenApply(ws -> (Void) null)))
							.exceptionally(ex -> null));
				});

				Sink<JsonNode, ?> clientSink = inSink.mapMaterializedValue(doneStage -> {
					doneStage.whenComplete((d, err) -> {
						sendChain.get().whenComplete((ignored, sendErr) -> backendWsFuture.thenAccept(bWs -> {
							try {
								bWs.sendClose(java.net.http.WebSocket.NORMAL_CLOSURE, "client disconnected");
							} catch (Exception ignoredClose) {
							}
						}));
						closePermitOnce.run();
						logOnce.accept(err == null, err != null ? err.getMessage() : null);
					});
					return doneStage;
				});

				Flow<JsonNode, JsonNode, ?> flow = Flow.fromSinkAndSource(clientSink, downSource);
				return play.libs.F.Either.<Result, Flow<JsonNode, JsonNode, ?>>Right(flow);
			}).exceptionally(err -> {
				return play.libs.F.Either.Left(status(TOO_MANY_REQUESTS, "Real-time STT concurrency limit reached."));
			});
		});
	}

	public CompletionStage<Result> imageGeneration(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		JsonNode json = request.body().asJson();
		if (json == null || !json.isObject()) {
			return CompletableFuture.completedFuture(badRequest(err("Expecting JSON body", "bad_request")));
		}
		ApiCall call = callOpt.get();
		ObjectNode requestParams = (ObjectNode) json;
		clampDiffusionJsonParameters(requestParams);
		String requestedModel = requestParams.path(REQUEST_MODEL).asText("");
		String resolvedModel = aiApiService.resolveModel(requestedModel, LocalModelMetadata.PLACEHOLDER_IMAGE);
		requestParams.put(REQUEST_MODEL, resolvedModel);
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_IMAGE_GENERATION, AiLane.IMAGE.timeoutMs(),
				call.username(), call.apiKey(), -1L, requestParams);

		String prompt = requestParams.path(REQUEST_PROMPT).asText("");
		return dispatchImageRequest(req, request, prompt, List.of());
	}

	public CompletionStage<Result> imageToImage(Request request) {
		return imageEdit(request);
	}

	public CompletionStage<Result> imageVariation(Request request) {
		return handleImageOperation(request, REQUEST_TASK_IMAGE_VARIATION, LocalModelMetadata.PLACEHOLDER_IMAGE);
	}

	public CompletionStage<Result> imageEdit(Request request) {
		return handleImageOperation(request, REQUEST_TASK_IMAGE_EDIT, LocalModelMetadata.PLACEHOLDER_IMAGE_EDIT);
	}

	private static final int MAX_BASE64_IMAGE_PAYLOAD_LENGTH = 10 * 1024 * 1024; // 10MB
	private static final int MAX_STEPS = 50;
	private static final int MIN_DIMENSION = 64;
	private static final int MAX_DIMENSION = 2048;

	private static boolean isValidImageHeader(byte[] data) {
		if (data == null || data.length < 12) {
			return false;
		}
		// PNG: 89 50 4E 47 0D 0A 1A 0A
		if ((data[0] & 0xFF) == 0x89 && data[1] == 0x50 && data[2] == 0x4E && data[3] == 0x47
				&& data[4] == 0x0D && data[5] == 0x0A && data[6] == 0x1A && data[7] == 0x0A) {
			return true;
		}
		// JPEG: FF D8 FF
		if ((data[0] & 0xFF) == 0xFF && (data[1] & 0xFF) == 0xD8 && (data[2] & 0xFF) == 0xFF) {
			return true;
		}
		// WEBP: RIFF....WEBP
		if (data[0] == 'R' && data[1] == 'I' && data[2] == 'F' && data[3] == 'F'
				&& data[8] == 'W' && data[9] == 'E' && data[10] == 'B' && data[11] == 'P') {
			return true;
		}
		return false;
	}

	private static boolean isValidImageFile(File file) {
		if (file == null || !file.exists() || file.length() < 12) {
			return false;
		}
		try (InputStream is = new FileInputStream(file)) {
			byte[] header = new byte[12];
			int read = is.read(header);
			return read >= 12 && isValidImageHeader(header);
		} catch (Exception e) {
			return false;
		}
	}

	private static void cleanupTempFiles(List<TemporaryFile> tempFiles) {
		if (tempFiles == null) {
			return;
		}
		for (TemporaryFile tf : tempFiles) {
			try {
				if (tf != null && tf.path() != null) {
					java.nio.file.Files.deleteIfExists(tf.path());
				}
			} catch (Exception ignored) {
			}
		}
	}

	private static void clampDiffusionParameters(Map<String, String[]> formMap) {
		if (formMap.containsKey("steps")) {
			try {
				int steps = Integer.parseInt(formMap.get("steps")[0]);
				steps = Math.max(1, Math.min(MAX_STEPS, steps));
				formMap.put("steps", new String[] { String.valueOf(steps) });
			} catch (Exception ignored) {
			}
		}
		if (formMap.containsKey("width")) {
			try {
				int width = Integer.parseInt(formMap.get("width")[0]);
				width = Math.max(MIN_DIMENSION, Math.min(MAX_DIMENSION, width));
				formMap.put("width", new String[] { String.valueOf(width) });
			} catch (Exception ignored) {
			}
		}
		if (formMap.containsKey("height")) {
			try {
				int height = Integer.parseInt(formMap.get("height")[0]);
				height = Math.max(MIN_DIMENSION, Math.min(MAX_DIMENSION, height));
				formMap.put("height", new String[] { String.valueOf(height) });
			} catch (Exception ignored) {
			}
		}
		if (formMap.containsKey("strength")) {
			try {
				double strength = Double.parseDouble(formMap.get("strength")[0]);
				strength = Math.max(0.0, Math.min(1.0, strength));
				formMap.put("strength", new String[] { String.valueOf(strength) });
			} catch (Exception ignored) {
			}
		}
	}

	private static void clampDiffusionJsonParameters(ObjectNode requestParams) {
		if (requestParams.has("steps")) {
			int steps = requestParams.path("steps").asInt(20);
			requestParams.put("steps", Math.max(1, Math.min(MAX_STEPS, steps)));
		}
		if (requestParams.has("width")) {
			int width = requestParams.path("width").asInt(512);
			requestParams.put("width", Math.max(MIN_DIMENSION, Math.min(MAX_DIMENSION, width)));
		}
		if (requestParams.has("height")) {
			int height = requestParams.path("height").asInt(512);
			requestParams.put("height", Math.max(MIN_DIMENSION, Math.min(MAX_DIMENSION, height)));
		}
		if (requestParams.has("strength")) {
			double strength = requestParams.path("strength").asDouble(0.8);
			requestParams.put("strength", Math.max(0.0, Math.min(1.0, strength)));
		}
	}

	private static class ImageDecodeResult {
		final TemporaryFile file;
		final String error;
		final int statusCode;

		ImageDecodeResult(TemporaryFile file) {
			this.file = file;
			this.error = null;
			this.statusCode = 200;
		}

		ImageDecodeResult(String error, int statusCode) {
			this.file = null;
			this.error = error;
			this.statusCode = statusCode;
		}
	}

	private CompletionStage<Result> handleImageOperation(Request request, String task, String defaultPlaceholder) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			logImageSecurityAudit(request, new AuditActor(-1L, "UNKNOWN", "", -1L, "unauthorized"), "-", "", false,
					"rejected_unauthorized", "");
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		ApiCall call = callOpt.get();
		AuditActor actor = resolveAuditActor(request, call);

		MultipartFormData<TemporaryFile> mpfd = request.body().asMultipartFormData();
		String promptText = "";
		String requestedModel = "";

		if (mpfd != null && !mpfd.getFiles().isEmpty()) {
			// 1. Multipart request
			Map<String, String[]> rawFormMap = mpfd.asFormUrlEncoded();
			String[] promptArr = rawFormMap.get("prompt");
			if (promptArr != null && promptArr.length > 0) {
				promptText = promptArr[0];
			}
			String[] modelArr = rawFormMap.get("model");
			if (modelArr != null && modelArr.length > 0) {
				requestedModel = modelArr[0];
			}

			FilePart<TemporaryFile> imgFile = mpfd.getFile("image");
			if (imgFile == null && !mpfd.getFiles().isEmpty()) {
				imgFile = mpfd.getFiles().get(0);
			}
			if (imgFile == null) {
				logImageSecurityAudit(request, actor, "-", requestedModel, mpfd.getFile("mask") != null,
						"rejected_missing_image", promptText);
				return CompletableFuture
						.completedFuture(badRequest(err("Missing 'image' file in multipart body.", "bad_request")));
			}

			File imageRawFile = imgFile.getRef().path().toFile();
			if (!isValidImageFile(imageRawFile)) {
				logImageSecurityAudit(request, actor, "-", requestedModel, mpfd.getFile("mask") != null,
						"rejected_invalid_image", promptText);
				return CompletableFuture.completedFuture(
						badRequest(err("Invalid image format. Supported formats: PNG, JPEG, WEBP.", "invalid_image_format")));
			}

			FilePart<TemporaryFile> maskFile = mpfd.getFile("mask");
			if (maskFile != null && !isValidImageFile(maskFile.getRef().path().toFile())) {
				logImageSecurityAudit(request, actor, "-", requestedModel, true,
						"rejected_invalid_mask", promptText);
				return CompletableFuture.completedFuture(
						badRequest(err("Invalid mask format. Supported formats: PNG, JPEG, WEBP.", "invalid_image_format")));
			}

			Map<String, String[]> formDataMap = new HashMap<>(rawFormMap);
			clampDiffusionParameters(formDataMap);

			boolean hasMask = maskFile != null;
			String effectivePlaceholder = hasMask ? defaultPlaceholder : LocalModelMetadata.PLACEHOLDER_IMAGE;
			String resolvedModel = aiApiService.resolveModel(requestedModel, effectivePlaceholder);
			formDataMap.put("model", new String[] { resolvedModel });

			MultipartFormData<TemporaryFile> clampedMpfd = new SimpleMultipartFormData<>(formDataMap, mpfd.getFiles());
			return dispatchAuditedImageRequest(request, actor, call, task, resolvedModel, hasMask, promptText,
					Json.newObject(), clampedMpfd, List.of());
		}

		// 2. JSON request
		JsonNode json = request.body().asJson();
		if (json == null || !json.isObject()) {
			logImageSecurityAudit(request, actor, "-", "", false, "rejected_invalid_body", "");
			return CompletableFuture
					.completedFuture(badRequest(err("Expecting JSON object or multipart/form-data body", "bad_request")));
		}

		ObjectNode requestParams = (ObjectNode) json;
		promptText = requestParams.path("prompt").asText("");
		requestedModel = requestParams.path("model").asText("");
		String maskStr = requestParams.path("mask").asText("");
		boolean hasMask = !maskStr.isEmpty();

		String imageStr = requestParams.path("image").asText("");
		if (imageStr.isEmpty()) {
			logImageSecurityAudit(request, actor, "-", requestedModel, hasMask, "rejected_missing_image", promptText);
			return CompletableFuture
					.completedFuture(badRequest(err("Missing 'image' field in JSON request.", "bad_request")));
		}

		List<TemporaryFile> tempFilesToClean = new ArrayList<>();
		try {
			ImageDecodeResult imgResult = decodeBase64OrUrlToTempFile(imageStr, "imgEdit_src", call);
			if (imgResult.file == null) {
				logImageSecurityAudit(request, actor, "-", requestedModel, hasMask, "rejected_invalid_image",
						promptText);
				return CompletableFuture.completedFuture(
						status(imgResult.statusCode, err(imgResult.error, "bad_request")));
			}
			tempFilesToClean.add(imgResult.file);
			TemporaryFile tempImage = imgResult.file;

			List<FilePart<TemporaryFile>> fileParts = new LinkedList<>();
			fileParts.add(new FilePart<>("image", "image.png", "image/png", tempImage,
					tempImage.path().toFile().length()));

			if (hasMask) {
				ImageDecodeResult maskResult = decodeBase64OrUrlToTempFile(maskStr, "imgEdit_mask", call);
				if (maskResult.file == null) {
					cleanupTempFiles(tempFilesToClean);
					logImageSecurityAudit(request, actor, "-", requestedModel, true, "rejected_invalid_mask",
							promptText);
					return CompletableFuture.completedFuture(
							status(maskResult.statusCode, err(maskResult.error, "bad_request")));
				}
				tempFilesToClean.add(maskResult.file);
				TemporaryFile tempMask = maskResult.file;
				fileParts.add(new FilePart<>("mask", "mask.png", "image/png", tempMask,
						tempMask.path().toFile().length()));
			}

			clampDiffusionJsonParameters(requestParams);

			Map<String, String[]> formDataMap = new HashMap<>();
			requestParams.fieldNames().forEachRemaining(field -> {
				if (!"image".equals(field) && !"mask".equals(field)) {
					formDataMap.put(field, new String[] { requestParams.path(field).asText() });
				}
			});

			String effectivePlaceholder = hasMask ? defaultPlaceholder : LocalModelMetadata.PLACEHOLDER_IMAGE;
			String resolvedModel = aiApiService.resolveModel(requestedModel, effectivePlaceholder);
			formDataMap.put("model", new String[] { resolvedModel });

			MultipartFormData<TemporaryFile> syntheticMpfd = new SimpleMultipartFormData<>(formDataMap, fileParts);
			return dispatchAuditedImageRequest(request, actor, call, task, resolvedModel, hasMask, promptText,
					requestParams, syntheticMpfd, tempFilesToClean);
		} catch (Exception e) {
			cleanupTempFiles(tempFilesToClean);
			logImageSecurityAudit(request, actor, "-", requestedModel, hasMask, "rejected_exception", promptText);
			return CompletableFuture.completedFuture(badRequest(err(e.getMessage(), "bad_request")));
		}
	}

	private CompletionStage<Result> dispatchAuditedImageRequest(Request request, AuditActor actor, ApiCall call,
			String task, String resolvedModel, boolean hasMask, String promptText, ObjectNode requestParams,
			MultipartFormData<TemporaryFile> mpfd, List<TemporaryFile> tempFilesToClean) {
		RemoteApiRequest req = new RemoteApiRequest(task, AiLane.IMAGE.timeoutMs(), actor.username(),
				call.apiKey(), actor.projectId(), requestParams);
		req.setUserId(actor.userId());
		req.setAuditPrompt(promptText);
		req.setModel(resolvedModel);
		req.setMultipartFormData(mpfd);
		logImageSecurityAudit(request, actor, req.getId(), resolvedModel, hasMask, "dispatched", promptText);
		return dispatchImageRequest(req, request, promptText, tempFilesToClean);
	}

	private ImageDecodeResult decodeBase64OrUrlToTempFile(String str, String prefix, ApiCall call) {
		try {
			if (str == null || str.trim().isEmpty()) {
				return new ImageDecodeResult("Image payload is empty.", BAD_REQUEST);
			}
			String trimmed = str.trim();
			// check if it's cached token
			if (trimmed.contains("/v1/images/")) {
				if (cache == null) {
					return new ImageDecodeResult("Referenced image token not found or expired.", NOT_FOUND);
				}
				String token = trimmed.substring(trimmed.lastIndexOf('/') + 1);
				String ownerKey = (String) cache.get("ai_image_owner_" + token).orElse("");
				if (!ownerKey.isEmpty() && !ownerKey.equals(call.apiKey()) && !ownerKey.equals(call.username())
						&& !call.apiKey().equals(aiApiService.getInternalSystemKey())) {
					return new ImageDecodeResult("Access denied to referenced image.", FORBIDDEN);
				}
				String cachedPath = (String) cache.get("ai_image_" + token).orElse("");
				File cachedFile = new File(cachedPath);
				if (cachedFile.exists() && cachedFile.isFile() && cachedFile.canRead()) {
					if (!isValidImageFile(cachedFile)) {
						return new ImageDecodeResult("Referenced image is not a valid PNG, JPEG, or WEBP image.", BAD_REQUEST);
					}
					TemporaryFile tif = play.libs.Files.singletonTemporaryFileCreator().create(prefix, ".png");
					java.nio.file.Files.copy(cachedFile.toPath(), tif.path(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
					return new ImageDecodeResult(tif);
				} else {
					return new ImageDecodeResult("Referenced image token not found or expired.", NOT_FOUND);
				}
			}

			// base64 size check (10MB limit)
			if (trimmed.length() > MAX_BASE64_IMAGE_PAYLOAD_LENGTH) {
				return new ImageDecodeResult("Image payload exceeds maximum limit of 10MB.", REQUEST_ENTITY_TOO_LARGE);
			}

			// base64 data url or raw base64
			String b64 = trimmed;
			if (b64.contains(",")) {
				b64 = b64.substring(b64.indexOf(",") + 1);
			}
			byte[] decoded = java.util.Base64.getDecoder().decode(b64.trim());
			if (!isValidImageHeader(decoded)) {
				return new ImageDecodeResult("Invalid image format. Supported formats: PNG, JPEG, WEBP.", BAD_REQUEST);
			}
			TemporaryFile tif = play.libs.Files.singletonTemporaryFileCreator().create(prefix, ".png");
			java.nio.file.Files.write(tif.path(), decoded);
			return new ImageDecodeResult(tif);
		} catch (Exception e) {
			return new ImageDecodeResult("Failed to decode image data: " + e.getMessage(), BAD_REQUEST);
		}
	}

	private CompletionStage<Result> dispatchImageRequest(RemoteApiRequest req, Request request, String prompt,
			List<TemporaryFile> tempFilesToClean) {
		return aiApiService.submitApiRequest(req).orTimeout(AiLane.IMAGE.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, e) -> {
					try {
						if (e != null || req.getOutcome() != Outcome.OK) {
							return respond(req, e, "application/json");
						}
						try {
							JsonNode result = Json.parse(req.getResult());
							JsonNode imageId = result.get("image_id");
							if (imageId == null) {
								return status(BAD_GATEWAY, err("Image backend returned no image id.", "upstream_error"))
										.withHeader("X-Request-Id", req.getId());
							}
							boolean isProd = environment != null && environment.isProd();
							String imageUrl = routes.UnmanagedAIApiController.image(imageId.asText()).absoluteURL(request,
									isProd);
							ObjectNode out = Json.newObject();
							out.put("created", System.currentTimeMillis() / 1000L);
							out.put("image_url", imageUrl);
							out.putArray("data").addObject().put("url", imageUrl);
							out.put("prompt", prompt != null ? prompt : "");
							return ok(out.toString()).as("application/json")
									.withHeader("X-Request-Id", req.getId());
						} catch (Exception parseEx) {
							return status(BAD_GATEWAY, err("Invalid JSON response from image backend.", "upstream_error"))
									.withHeader("X-Request-Id", req.getId());
						}
					} finally {
						cleanupTempFiles(tempFilesToClean);
					}
				});
	}

	private static class SimpleMultipartFormData<A> extends MultipartFormData<A> {
		private final Map<String, String[]> data;
		private final List<FilePart<A>> files;

		SimpleMultipartFormData(Map<String, String[]> data, List<FilePart<A>> files) {
			this.data = data != null ? data : Map.of();
			this.files = files != null ? files : List.of();
		}

		@Override
		public Map<String, String[]> asFormUrlEncoded() {
			return data;
		}

		@Override
		public List<FilePart<A>> getFiles() {
			return files;
		}

		@Override
		public boolean isEmpty() {
			return files.isEmpty() && data.isEmpty();
		}
	}

	public Result image(Request request, String token) {
		if (cache == null) {
			return notFound(err("Image not found or expired.", "not_found")).as("application/json");
		}
		String filePath = (String) cache.get("ai_image_" + token).orElse("");
		File tempFile = new File(filePath);

		// check file
		if (filePath.isEmpty() || !tempFile.exists() || !tempFile.isFile() || !tempFile.canRead()) {
			return notFound(err("Image not found or expired.", "not_found")).as("application/json");
		}

		return ok(tempFile).as("image/png");
	}

	public CompletionStage<Result> speechGeneration(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		JsonNode json = request.body().asJson();
		if (json == null || !json.isObject()) {
			return CompletableFuture.completedFuture(badRequest(err("Expecting JSON body", "bad_request")));
		}
		ApiCall call = callOpt.get();
		ObjectNode requestParams = (ObjectNode) json;
		String requestedModel = requestParams.path(REQUEST_MODEL).asText("");

		// In-process pure Java robotic voice synthesis
		if ("robot".equalsIgnoreCase(requestedModel)) {
			final String voice = requestParams.path("voice").asText("retro").toLowerCase();
			final String inputText = requestParams.path("input").asText(requestParams.path("text").asText(""));
			final double speed = requestParams.path("speed").asDouble(1.0);

			if (inputText == null || inputText.trim().isEmpty()) {
				return CompletableFuture.completedFuture(
						badRequest(err("Input text cannot be empty.", "invalid_request")));
			}
			if (inputText.length() > FreeTtsSynthesizer.MAX_INPUT_LENGTH) {
				return CompletableFuture.completedFuture(
						badRequest(err("Input text exceeds maximum length of " + FreeTtsSynthesizer.MAX_INPUT_LENGTH
								+ " characters.", "invalid_request")));
			}
			if (Double.isNaN(speed) || Double.isInfinite(speed) || speed < SamSynthesizer.MIN_SPEED
					|| speed > SamSynthesizer.MAX_SPEED) {
				return CompletableFuture.completedFuture(
						badRequest(err("Speed must be between " + SamSynthesizer.MIN_SPEED + " and "
								+ SamSynthesizer.MAX_SPEED + ".", "invalid_request")));
			}

			Optional<UnmanagedAIApiService.ApiKeyVerificationFailure> authFailure = aiApiService
					.verifyAndChargeApiKey(call.apiKey(), 1, isFailClosedProd());
			if (authFailure.isPresent()) {
				UnmanagedAIApiService.ApiKeyVerificationFailure failure = authFailure.get();
				return CompletableFuture.completedFuture(
						status(failure.statusCode(), err(failure.message(), failure.errorType())));
			}

			final boolean isInternalKey = call.apiKey().equals(aiApiService.getInternalDocumentationAPIKey())
					|| call.apiKey().equals(aiApiService.getInternalSystemKey());
			final String sessionUsername = (userAuth != null) ? userAuth.getUsername(request).orElse("") : "";
			final String effectiveUser = !sessionUsername.isEmpty() ? sessionUsername : call.username();
			final String userKey = isInternalKey ? sessionUsername : call.apiKey();
			final long start = System.currentTimeMillis();

			return acquireLanePermit(AiLane.TTS, userKey).thenApplyAsync(permit -> {
				TemporaryFile tif = null;
				File wavFile = null;
				try {
					tif = play.libs.Files.singletonTemporaryFileCreator().create("robotSpeech", ".wav");
					wavFile = tif.path().toFile();

					// 1. Synthesize base speech via FreeTTS (or SAM if vintage voice requested)
					if ("vintage".equals(voice) || "sam".equals(voice)) {
						SamSynthesizer.synthesize(inputText, wavFile, SamSynthesizer.DEFAULT_PITCH_HZ, speed);
					} else {
						FreeTtsSynthesizer.synthesize(inputText, wavFile, speed);
					}

					// 2. Apply voice DSP effects if requested
					if ("dalek".equals(voice)) {
						RobotAudioDsp.applyRingModulation(wavFile, 45.0);
					} else if ("cyborg".equals(voice)) {
						RobotAudioDsp.applyCombFilter(wavFile, 3.5, 0.55);
					}

					byte[] audioBytes = java.nio.file.Files.readAllBytes(wavFile.toPath());
					String requestId = "req_" + java.util.UUID.randomUUID().toString();
					aiApiService.logModelInvocation(call.apiKey(), effectiveUser, "robot", "tts", 1, true, null,
							System.currentTimeMillis() - start);

					return ok(audioBytes).as("audio/wav").withHeader("X-Request-Id", requestId);
				} catch (IllegalArgumentException e) {
					return badRequest(err("Invalid request: " + e.getMessage(), "invalid_request"));
				} catch (Exception e) {
					return status(BAD_GATEWAY,
							err("Robot speech generation failed: " + e.getMessage(), "synthesis_error"));
				} finally {
					if (wavFile != null) {
						try {
							java.nio.file.Files.deleteIfExists(wavFile.toPath());
						} catch (Exception ignored) {
						}
					}
					try {
						permit.close();
					} catch (Exception ignored) {
					}
				}
			}).exceptionally(ex -> {
				Throwable c = (ex instanceof CompletionException && ex.getCause() != null) ? ex.getCause() : ex;
				if (c instanceof AiLaneLimiter.LaneFull) {
					return status(TOO_MANY_REQUESTS, err("The TTS queue is full.", "lane_full"))
							.withHeader("Retry-After", "5");
				}
				return status(BAD_GATEWAY, err("Robot speech generation failed: " + c.getMessage(), "synthesis_error"));
			});
		}

		String resolvedModel = aiApiService.resolveModel(requestedModel, LocalModelMetadata.PLACEHOLDER_TTS);
		requestParams.put(REQUEST_MODEL, resolvedModel);
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_SPEECH_GENERATION, AiLane.TTS.timeoutMs(),
				call.username(), call.apiKey(), -1L, requestParams);

		return aiApiService.submitApiRequest(req).orTimeout(AiLane.TTS.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, e) -> {
					if (e != null || req.getOutcome() != Outcome.OK) {
						return respond(req, e, "application/json");
					}
					File generatedSpeech = new File(req.getResult());
					if (!generatedSpeech.exists() || !generatedSpeech.isFile() || !generatedSpeech.canRead()
							|| generatedSpeech.length() < 1000) {
						return status(BAD_GATEWAY, err("Speech generation produced invalid file.", "upstream_error"))
								.withHeader("X-Request-Id", req.getId());
					}
					return ok(generatedSpeech).as("audio/mpeg").withHeader("X-Request-Id", req.getId());
				});
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public CompletionStage<Result> pdfToText(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		ApiCall call = callOpt.get();
		if (!aiApiService.isValidApiKey(call.apiKey())) {
			return CompletableFuture
					.completedFuture(unauthorized(err("Invalid API key or unauthorized.", "unauthorized")));
		}

		MultipartFormData<TemporaryFile> mpfd = request.body().asMultipartFormData();
		if (mpfd == null || mpfd.getFile("file") == null) {
			return CompletableFuture.completedFuture(
					badRequest(err("PDF file missing (use multipart field name 'file')", "bad_request")));
		}

		File pdfFile = mpfd.getFile("file").getRef().path().toFile();
		String internalToken = "api2_pdf_" + java.util.UUID.randomUUID().toString();

		return mediaProcessingService
				.scheduleMediaToTextProcess(pdfFile, "", "application/pdf", call.apiKey(), internalToken)
				.toCompletableFuture().orTimeout(300, TimeUnit.SECONDS).handle((result, err) -> {
					if (err != null) {
						return internalServerError(err("PDF processing timed out or failed.", "processing_error"));
					}
					String cleaned = result.replace(" [END]", "");
					return ok(Json.newObject().put("text", cleaned)).as("application/json");
				});
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public CompletionStage<Result> models(Request request) {
		Optional<ApiCall> callOpt = authorize(request);
		if (callOpt.isEmpty()) {
			return CompletableFuture
					.completedFuture(badRequest(err("Authorization header missing or invalid", "unauthorized")));
		}
		ApiCall call = callOpt.get();
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_MODELS, AiLane.MODELS.timeoutMs(), "", call.apiKey(),
				-1L);

		return aiApiService.submitApiRequest(req).orTimeout(AiLane.MODELS.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, err) -> respond(req, err, "application/json"));
	}

	@Authenticated(UserAuth.class)
	public Result modelsPage(Request request) {
		List<LocalModelMetadata.ModelMetadata> llmModels = aiApiService.getModels().stream()
				.filter(LocalModelMetadata::isLlmDisplayModel)
				.collect(java.util.stream.Collectors.toList());
		Map<String, List<String>> placeholdersByModel = aiApiService.getLocalModelMetadata()
				.getPlaceholdersByModelId();
		return ok(views.html.tools.ai.index.render(llmModels, placeholdersByModel));
	}

	@Authenticated(UserAuth.class)
	public Result laneStats() {
		return ok(aiApiService.getLaneLimiter().snapshot()).as("application/json");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	String checkDocumentationAPIKey(RequestHeader request, String authorization) {
		String referrer = request.header(REFERER).orElse("");
		if (referrer.isEmpty()) {
			// Browser WebSocket upgrade requests do not send an HTTP Referer header (only Origin);
			// fall back to the 'referer' query parameter when verified against the Origin header.
			String queryRef = request.getQueryString("referer");
			String origin = request.header("Origin").orElse("");
			if (queryRef != null && !queryRef.isEmpty() && !origin.isEmpty()) {
				try {
					URL originUrl = new URL(origin);
					URL qRefUrl = new URL(queryRef);
					if (originUrl.getHost().equalsIgnoreCase(qRefUrl.getHost())) {
						referrer = queryRef;
					}
				} catch (MalformedURLException ignored) {
				}
			}
			if (referrer.isEmpty()) {
				return authorization;
			}
		}

		// Require authenticated user session to use internal documentation key
		if (userAuth != null) {
			Optional<String> username = (request instanceof Request)
					? userAuth.getUsername((Request) request)
					: userAuth.getUsername(request);
			if (username.isEmpty()) {
				return authorization;
			}
		}

		try {
			URL refUrl = new URL(referrer);
			// Resolve effective host (supporting WAF / reverse proxy X-Forwarded-Host)
			String forwardedHost = request.header("X-Forwarded-Host").orElse("");
			String rawHost = !forwardedHost.isEmpty() ? forwardedHost.split(",")[0].trim() : request.host();
			String requestHost = rawHost.contains(":") ? rawHost.substring(0, rawHost.indexOf(':')) : rawHost;

			// Ensure the referer host matches our host, and the path is under /documentation
			if (refUrl.getHost().equalsIgnoreCase(requestHost)
					&& (refUrl.getPath().equals("/documentation") || refUrl.getPath().startsWith("/documentation/"))) {
				return aiApiService.getInternalDocumentationAPIKey();
			}
		} catch (MalformedURLException e) {
			// do nothing
		}

		return authorization;
	}

}
