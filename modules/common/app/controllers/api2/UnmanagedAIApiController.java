package controllers.api2;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.inject.Inject;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import controllers.auth.UserAuth;
import play.Environment;
import play.cache.SyncCacheApi;
import play.libs.F;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.mvc.Controller;
import play.mvc.Http.MultipartFormData;
import play.mvc.Http.Request;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import play.mvc.WebSocket;
import services.api.ApiServiceConstants;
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

	public record ApiCall(String username, String apiKey) {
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
			if (userAuth == null || userAuth.getUsername(request).isEmpty() || !UserAuth.isValidRequestContext(request)) {
				return Optional.empty();
			}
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
			if ((token == null || token.isEmpty()) && userAuth != null) {
				if (UserAuth.isValidRequestContext(requestHeader) && userAuth.getUsername(requestHeader).isPresent()) {
					token = aiApiService.getInternalDocumentationAPIKey();
				}
			}
			if (token == null || !aiApiService.isValidApiKey(token)) {
				return CompletableFuture
						.completedFuture(play.libs.F.Either.Left(unauthorized("Invalid or missing API key")));
			}

			String targetWsUrl = aiApiService.getSttRealtimeUrl();
			if (targetWsUrl == null || targetWsUrl.isEmpty()) {
				return CompletableFuture.completedFuture(
						play.libs.F.Either.Left(status(BAD_GATEWAY, "Real-time STT service not configured")));
			}

			final String effectiveApiKey = token;
			return aiApiService.getLaneLimiter().acquire(AiLane.STT_REALTIME).thenApply(permit -> {
				Source<JsonNode, SourceQueueWithComplete<JsonNode>> source = Source.<JsonNode>queue(64,
						OverflowStrategy.dropHead());
				Pair<SourceQueueWithComplete<JsonNode>, Source<JsonNode, NotUsed>> pair = source
						.preMaterialize(materializer);
				SourceQueueWithComplete<JsonNode> downQueue = pair.first();
				Source<JsonNode, NotUsed> downSource = pair.second();

				java.net.http.HttpClient httpClient = java.net.http.HttpClient.newHttpClient();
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
								try {
									permit.close();
								} catch (Exception ignored) {
								}
							}

							@Override
							public CompletionStage<?> onClose(java.net.http.WebSocket webSocket, int statusCode,
									String reason) {
								downQueue.complete();
								try {
									permit.close();
								} catch (Exception ignored) {
								}
								return java.net.http.WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
							}
						});

				Sink<JsonNode, CompletionStage<org.apache.pekko.Done>> inSink = Sink.foreach(json -> {
					backendWsFuture.thenAccept(bWs -> {
						bWs.sendText(json.toString(), true);
					});
				});

				Sink<JsonNode, ?> clientSink = inSink.mapMaterializedValue(doneStage -> {
					doneStage.whenComplete((d, err) -> {
						backendWsFuture.thenAccept(bWs -> {
							try {
								bWs.sendClose(java.net.http.WebSocket.NORMAL_CLOSURE, "client disconnected");
							} catch (Exception ignored) {
							}
						});
						try {
							permit.close();
						} catch (Exception ignored) {
						}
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
		String requestedModel = requestParams.path(REQUEST_MODEL).asText("");
		String resolvedModel = aiApiService.resolveModel(requestedModel, LocalModelMetadata.PLACEHOLDER_IMAGE);
		requestParams.put(REQUEST_MODEL, resolvedModel);
		RemoteApiRequest req = new RemoteApiRequest(REQUEST_TASK_IMAGE_GENERATION, AiLane.IMAGE.timeoutMs(),
				call.username(), call.apiKey(), -1L, requestParams);

		return aiApiService.submitApiRequest(req).orTimeout(AiLane.IMAGE.timeoutMs(), TimeUnit.MILLISECONDS)
				.handle((v, e) -> {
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
						return ok(Json.newObject()
								.put("image_url",
										routes.UnmanagedAIApiController.image(imageId.asText()).absoluteURL(request,
												environment.isProd()))
								.set("prompt", requestParams.get("prompt")).toString()).as("application/json")
								.withHeader("X-Request-Id", req.getId());
					} catch (Exception parseEx) {
						return status(BAD_GATEWAY, err("Invalid JSON response from image backend.", "upstream_error"))
								.withHeader("X-Request-Id", req.getId());
					}
				});
	}

	public Result image(Request request, String token) {
		String filePath = (String) cache.get("ai_image_" + token).orElse("");
		File tempFile = new File(filePath);

		// check file
		if (!tempFile.exists() || !tempFile.isFile() || !tempFile.canRead()) {
			return internalServerError();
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
			try {
				long start = System.currentTimeMillis();
				String voice = requestParams.path("voice").asText("retro").toLowerCase();
				String inputText = requestParams.path("input").asText(requestParams.path("text").asText(""));
				double speed = requestParams.path("speed").asDouble(1.0);

				if (inputText == null || inputText.trim().isEmpty()) {
					return CompletableFuture.completedFuture(
							badRequest(err("Input text cannot be empty.", "invalid_request")));
				}

				if (inputText.length() > FreeTtsSynthesizer.MAX_INPUT_LENGTH) {
					return CompletableFuture.completedFuture(
							badRequest(err("Input text exceeds maximum length of " + FreeTtsSynthesizer.MAX_INPUT_LENGTH + " characters.", "invalid_request")));
				}

				TemporaryFile tif = play.libs.Files.singletonTemporaryFileCreator().create("robotSpeech", ".wav");
				File wavFile = tif.path().toFile();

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

				String requestId = "req_" + java.util.UUID.randomUUID().toString();
				aiApiService.logModelInvocation(call.apiKey(), call.username(), "robot", "tts", 1, true, null,
						System.currentTimeMillis() - start);

				return CompletableFuture.completedFuture(
						ok(wavFile).as("audio/wav").withHeader("X-Request-Id", requestId));
			} catch (IllegalArgumentException e) {
				return CompletableFuture.completedFuture(badRequest(
						err("Invalid request: " + e.getMessage(), "invalid_request")));
			} catch (Exception e) {
				return CompletableFuture.completedFuture(status(BAD_GATEWAY,
						err("Robot speech generation failed: " + e.getMessage(), "synthesis_error")));
			}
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
		return ok(views.html.tools.ai.index.render(aiApiService.getModels()));
	}

	@Authenticated(UserAuth.class)
	public Result laneStats() {
		return ok(aiApiService.getLaneLimiter().snapshot()).as("application/json");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	String checkDocumentationAPIKey(Request request, String authorization) {
		String referrer = request.header(REFERER).orElse("");
		if (referrer.isEmpty()) {
			return authorization;
		}

		// Require authenticated user session to use internal documentation key
		if (userAuth != null && userAuth.getUsername(request).isEmpty()) {
			return authorization;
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
