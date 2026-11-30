package services.api.ai;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.stream.Materializer;
import org.apache.pekko.stream.javadsl.Sink;
import org.apache.pekko.stream.javadsl.Source;
import org.apache.pekko.util.ByteString;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import play.libs.Json;
import play.libs.ws.BodyReadable;
import play.libs.ws.WSClient;
import play.libs.ws.WSRequest;
import play.libs.ws.WSResponse;
import services.api.ApiServiceConstants;
import services.api.remoting.RemoteApiRequest;
import services.api.remoting.RemoteApiRequest.Outcome;

public class UnmanagedAIApiServiceColdLoadTest {

	record RecordedCall(String url, Map<String, List<String>> headers, JsonNode body, boolean stream) {
	}

	record StubResponse(int status, String body) {
	}

	static class RecordingWSHandler implements InvocationHandler {
		final List<RecordedCall> calls = Collections.synchronizedList(new ArrayList<>());
		final Function<RecordedCall, CompletableFuture<StubResponse>> responder;

		private final ThreadLocal<String> currentUrl = new ThreadLocal<>();
		private final ThreadLocal<Map<String, List<String>>> currentHeaders = new ThreadLocal<>();
		private final ThreadLocal<JsonNode> currentBody = new ThreadLocal<>();

		RecordingWSHandler(Function<RecordedCall, CompletableFuture<StubResponse>> responder) {
			this.responder = responder;
		}

		@Override
		public Object invoke(Object proxy, Method method, Object[] args) {
			String name = method.getName();
			if ("url".equals(name)) {
				currentUrl.set((String) args[0]);
				currentHeaders.set(new HashMap<>());
				currentBody.remove();
				return proxyForRequest();
			} else if ("setRequestTimeout".equals(name) || "setMethod".equals(name)) {
				return proxy;
			} else if ("addHeader".equals(name)) {
				Map<String, List<String>> hdrs = currentHeaders.get();
				if (hdrs != null) {
					hdrs.computeIfAbsent((String) args[0], k -> new ArrayList<>()).add((String) args[1]);
				}
				return proxy;
			} else if ("setBody".equals(name)) {
				if (args != null && args.length > 0 && args[0] instanceof JsonNode node) {
					currentBody.set(node.deepCopy());
				}
				return proxy;
			} else if ("post".equals(name)) {
				JsonNode body = currentBody.get();
				if (args != null && args.length > 0 && args[0] instanceof JsonNode node) {
					body = node.deepCopy();
				}
				RecordedCall call = new RecordedCall(
						currentUrl.get(),
						snapshotHeaders(currentHeaders.get()),
						body,
						false);
				calls.add(call);
				return responder.apply(call).thenApply(this::proxyForResponse);
			} else if ("stream".equals(name)) {
				RecordedCall call = new RecordedCall(
						currentUrl.get(),
						snapshotHeaders(currentHeaders.get()),
						currentBody.get(),
						true);
				calls.add(call);
				return responder.apply(call).thenApply(this::proxyForResponse);
			}
			return null;
		}

		private static Map<String, List<String>> snapshotHeaders(Map<String, List<String>> hdrs) {
			Map<String, List<String>> copy = new HashMap<>();
			if (hdrs != null) {
				hdrs.forEach((k, v) -> copy.put(k, List.copyOf(v)));
			}
			return copy;
		}

		WSClient createClient() {
			return (WSClient) Proxy.newProxyInstance(
					WSClient.class.getClassLoader(),
					new Class<?>[] { WSClient.class },
					this);
		}

		private WSRequest proxyForRequest() {
			return (WSRequest) Proxy.newProxyInstance(
					WSRequest.class.getClassLoader(),
					new Class<?>[] { WSRequest.class },
					this);
		}

		private WSResponse proxyForResponse(StubResponse stub) {
			return (WSResponse) Proxy.newProxyInstance(
					WSResponse.class.getClassLoader(),
					new Class<?>[] { WSResponse.class },
					(proxy, method, args) -> {
						if ("getStatus".equals(method.getName())) {
							return stub.status();
						} else if ("getBody".equals(method.getName())) {
							if (args != null && args.length == 1 && args[0] instanceof BodyReadable<?>) {
								return Source.single(ByteString.fromString(stub.body()));
							}
							return stub.body();
						}
						return null;
					});
		}
	}

	static class TestableUnmanagedAIApiService extends UnmanagedAIApiService {
		TestableUnmanagedAIApiService(Config config, WSClient wsClient, Materializer materializer) {
			super(config, null, null, null, null, new AiLaneLimiter(config), wsClient, materializer,
					new LocalModelMetadata(config), null);
		}

		@Override
		public void logModelInvocation(RemoteApiRequest request, String model, String modelType, int requestedTokens,
				boolean success, String errorMessage, long durationMs) {
			// No-op in isolated unit tests (no Ebean DB)
		}
	}

	private static Config baseConfig() {
		return ConfigFactory.parseMap(Map.of(
				"df.processing.ai.baseurl", "http://localhost:9191/v1",
				"df.processing.ai.key", "backend-secret",
				"df.processing.ai.lanes.llm.concurrency", 16,
				"df.processing.ai.lanes.llm.queue", 64,
				"df.processing.ai.lanes.llm.timeout", "120s"));
	}

	private static ObjectNode structuredPayload(String model, boolean stream) {
		ObjectNode payload = Json.newObject();
		payload.put("model", model);
		payload.putArray("messages").addObject().put("role", "user").put("content", "Extract themes");
		payload.put("max_tokens", 4000);
		if (stream) {
			payload.put("stream", true);
		}
		ObjectNode rf = payload.putObject("response_format");
		rf.put("type", "json_schema");
		rf.putObject("json_schema").put("name", "themes").put("strict", true).putObject("schema").put("type", "object");
		return payload;
	}

	@Test
	public void testBufferedStructuredOutputColdModelTriggersPlainWarmupAndRetry() throws Exception {
		// Stateful responder simulating LM Studio: unloaded until plain warm-up runs
		final boolean[] modelLoaded = { false };
		RecordingWSHandler wsHandler = new RecordingWSHandler(call -> {
			boolean hasResponseFormat = call.body() != null && call.body().has("response_format");
			if (!modelLoaded[0]) {
				if (!hasResponseFormat) {
					modelLoaded[0] = true;
					return CompletableFuture.completedFuture(
							new StubResponse(200, "{\"choices\":[{\"message\":{\"content\":\"hi\"}}]}"));
				}
				return CompletableFuture.completedFuture(
						new StubResponse(400, "{\"error\":{\"message\":\"Model 'openai/gpt-oss-20b' is not loaded\"}}"));
			}
			return CompletableFuture.completedFuture(
					new StubResponse(200, "{\"choices\":[{\"message\":{\"content\":\"{\\\"themes\\\":[]}\"}}]}"));
		});

		TestableUnmanagedAIApiService service = new TestableUnmanagedAIApiService(baseConfig(), wsHandler.createClient(), null);
		RemoteApiRequest req = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"user@tue.nl", service.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("openai/gpt-oss-20b", false));

		service.submitApiRequest(req).get(5, TimeUnit.SECONDS);

		assertEquals(Outcome.OK, req.getOutcome());
		assertTrue(req.getResult().contains("themes"));
		assertEquals(3, wsHandler.calls.size());

		// 1st call: original structured request
		RecordedCall first = wsHandler.calls.get(0);
		assertEquals("http://localhost:9191/v1/chat/completions", first.url());
		assertTrue(first.body().has("response_format"));

		// 2nd call: plain warm-up without response_format, keeping model and X-API-Model header
		RecordedCall warmup = wsHandler.calls.get(1);
		assertEquals("http://localhost:9191/v1/chat/completions", warmup.url());
		assertFalse(warmup.body().has("response_format"));
		assertEquals("openai/gpt-oss-20b", warmup.body().path("model").asText());
		assertEquals(1, warmup.body().path("max_tokens").asInt());
		assertEquals(List.of("openai/gpt-oss-20b"), warmup.headers().get(ApiServiceConstants.X_API_MODEL));

		// 3rd call: retried structured request
		RecordedCall retry = wsHandler.calls.get(2);
		assertTrue(retry.body().has("response_format"));
		assertEquals("openai/gpt-oss-20b", retry.body().path("model").asText());
	}

	@Test
	public void testStreamingStructuredOutputColdModelTriggersPlainWarmupAndRetry() throws Exception {
		ActorSystem sys = ActorSystem.create("cold-load-stream-test");
		try {
			Materializer mat = Materializer.createMaterializer(sys);
			final boolean[] modelLoaded = { false };
			RecordingWSHandler wsHandler = new RecordingWSHandler(call -> {
				boolean hasResponseFormat = call.body() != null && call.body().has("response_format");
				if (!modelLoaded[0]) {
					if (!hasResponseFormat) {
						modelLoaded[0] = true;
						return CompletableFuture.completedFuture(
								new StubResponse(200, "{\"choices\":[{\"message\":{\"content\":\"hi\"}}]}"));
					}
					return CompletableFuture.completedFuture(
							new StubResponse(404, "{\"error\":{\"message\":\"Model not found or not loaded\"}}"));
				}
				String sse = "data: {\"choices\":[{\"delta\":{\"content\":\"{\\\"ok\\\":true}\"}}]}\n\ndata: [DONE]\n\n";
				return CompletableFuture.completedFuture(new StubResponse(200, sse));
			});

			TestableUnmanagedAIApiService service = new TestableUnmanagedAIApiService(
					baseConfig(), wsHandler.createClient(), mat);
			RemoteApiRequest req = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
					"user@tue.nl", service.getInternalDocumentationAPIKey(), -1L,
					structuredPayload("openai/gpt-oss-20b", true));

			Source<ByteString, ?> stream = service.openStream(req).toCompletableFuture().get(5, TimeUnit.SECONDS);
			String output = stream.runWith(Sink.seq(), mat).toCompletableFuture().get(5, TimeUnit.SECONDS)
					.stream().map(ByteString::utf8String).collect(Collectors.joining());

			assertEquals(Outcome.OK, req.getOutcome());
			assertTrue(output.contains("\\\"ok\\\":true"));
			assertEquals(3, wsHandler.calls.size());
			assertTrue(wsHandler.calls.get(0).stream());
			assertFalse(wsHandler.calls.get(1).stream());
			assertFalse(wsHandler.calls.get(1).body().has("response_format"));
			assertTrue(wsHandler.calls.get(2).stream());
			assertTrue(wsHandler.calls.get(2).body().has("response_format"));
		} finally {
			sys.terminate();
		}
	}

	@Test
	public void testDoesNotWarmUpWhenPlainRequestOrNonUnloadedErrorOrAuthErrorAndRetriesAtMostOnce() throws Exception {
		// 1. Plain request without response_format -> no warm-up even if error mentions "not loaded"
		RecordingWSHandler plainHandler = new RecordingWSHandler(call -> CompletableFuture.completedFuture(
				new StubResponse(400, "{\"error\":{\"message\":\"Model is not loaded\"}}")));
		TestableUnmanagedAIApiService plainService = new TestableUnmanagedAIApiService(
				baseConfig(), plainHandler.createClient(), null);
		ObjectNode plainPayload = Json.newObject();
		plainPayload.put("model", "openai/gpt-oss-20b");
		plainPayload.putArray("messages").addObject().put("role", "user").put("content", "hello");
		RemoteApiRequest plainReq = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"user@tue.nl", plainService.getInternalDocumentationAPIKey(), -1L, plainPayload);
		plainService.submitApiRequest(plainReq).get(5, TimeUnit.SECONDS);
		assertEquals(Outcome.UPSTREAM_ERROR, plainReq.getOutcome());
		assertEquals(1, plainHandler.calls.size());

		// 2. Structured request with unrelated 400 error -> no warm-up
		RecordingWSHandler schemaErrHandler = new RecordingWSHandler(call -> CompletableFuture.completedFuture(
				new StubResponse(400, "{\"error\":{\"message\":\"Invalid json_schema syntax\"}}")));
		TestableUnmanagedAIApiService schemaErrService = new TestableUnmanagedAIApiService(
				baseConfig(), schemaErrHandler.createClient(), null);
		RemoteApiRequest schemaErrReq = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"user@tue.nl", schemaErrService.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("openai/gpt-oss-20b", false));
		schemaErrService.submitApiRequest(schemaErrReq).get(5, TimeUnit.SECONDS);
		assertEquals(Outcome.UPSTREAM_ERROR, schemaErrReq.getOutcome());
		assertEquals(1, schemaErrHandler.calls.size());

		// 3. Structured request with 401 -> never retried
		RecordingWSHandler authErrHandler = new RecordingWSHandler(call -> CompletableFuture.completedFuture(
				new StubResponse(401, "{\"error\":{\"message\":\"Model not loaded\"}}")));
		TestableUnmanagedAIApiService authErrService = new TestableUnmanagedAIApiService(
				baseConfig(), authErrHandler.createClient(), null);
		RemoteApiRequest authErrReq = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"user@tue.nl", authErrService.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("openai/gpt-oss-20b", false));
		authErrService.submitApiRequest(authErrReq).get(5, TimeUnit.SECONDS);
		assertEquals(Outcome.UPSTREAM_ERROR, authErrReq.getOutcome());
		assertEquals(1, authErrHandler.calls.size());

		// 4. Persistently missing model -> original + 1 warm-up + 1 retry (3 calls max, never loops)
		RecordingWSHandler missingModelHandler = new RecordingWSHandler(call -> CompletableFuture.completedFuture(
				new StubResponse(404, "{\"error\":{\"message\":\"Model does not exist\"}}")));
		TestableUnmanagedAIApiService missingModelService = new TestableUnmanagedAIApiService(
				baseConfig(), missingModelHandler.createClient(), null);
		RemoteApiRequest missingModelReq = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"user@tue.nl", missingModelService.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("nonexistent/model", false));
		missingModelService.submitApiRequest(missingModelReq).get(5, TimeUnit.SECONDS);
		assertEquals(Outcome.UPSTREAM_ERROR, missingModelReq.getOutcome());
		assertEquals(3, missingModelHandler.calls.size());
	}

	@Test
	public void testConcurrentColdLoadWarmUpsAreCoalescedPerModel() throws Exception {
		CompletableFuture<StubResponse> warmupGate = new CompletableFuture<>();
		final boolean[] modelLoaded = { false };

		RecordingWSHandler wsHandler = new RecordingWSHandler(call -> {
			boolean hasResponseFormat = call.body() != null && call.body().has("response_format");
			if (!hasResponseFormat) {
				return warmupGate;
			}
			if (!modelLoaded[0]) {
				return CompletableFuture.completedFuture(
						new StubResponse(400, "{\"error\":{\"message\":\"Model is not loaded\"}}"));
			}
			return CompletableFuture.completedFuture(
					new StubResponse(200, "{\"choices\":[{\"message\":{\"content\":\"{}\"}}]}"));
		});

		TestableUnmanagedAIApiService service = new TestableUnmanagedAIApiService(
				baseConfig(), wsHandler.createClient(), null);

		RemoteApiRequest req1 = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"u1@tue.nl", service.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("openai/gpt-oss-20b", false));
		RemoteApiRequest req2 = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_CHAT_COMPLETION, 10_000,
				"u2@tue.nl", service.getInternalDocumentationAPIKey(), -1L,
				structuredPayload("openai/gpt-oss-20b", false));

		CompletableFuture<Void> f1 = service.submitApiRequest(req1);
		CompletableFuture<Void> f2 = service.submitApiRequest(req2);

		// Wait briefly until both initial failures have triggered the single shared warm-up call
		long deadline = System.currentTimeMillis() + 3000;
		while (wsHandler.calls.stream().filter(c -> !c.body().has("response_format")).count() < 1
				&& System.currentTimeMillis() < deadline) {
			Thread.sleep(10);
		}

		// Mark model loaded and release the single warm-up gate
		modelLoaded[0] = true;
		warmupGate.complete(new StubResponse(200, "{\"choices\":[{\"message\":{\"content\":\"hi\"}}]}"));

		CompletableFuture.allOf(f1, f2).get(5, TimeUnit.SECONDS);

		assertEquals(Outcome.OK, req1.getOutcome());
		assertEquals(Outcome.OK, req2.getOutcome());
		long warmupCount = wsHandler.calls.stream().filter(c -> !c.body().has("response_format")).count();
		assertEquals("Concurrent callers should share a single warm-up request", 1, warmupCount);
		assertEquals(5, wsHandler.calls.size()); // 2 initial + 1 coalesced warm-up + 2 retries
	}
}
