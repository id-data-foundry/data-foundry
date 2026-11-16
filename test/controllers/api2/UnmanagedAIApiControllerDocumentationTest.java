package controllers.api2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Optional;

import org.junit.Before;
import org.junit.Test;

import com.typesafe.config.ConfigFactory;

import controllers.api2.UnmanagedAIApiController.ApiCall;
import play.mvc.Http;
import play.mvc.Http.Request;
import services.api.ApiServiceConstants;
import services.api.ai.LocalModelMetadata;
import services.api.ai.UnmanagedAIApiService;

public class UnmanagedAIApiControllerDocumentationTest {

	private UnmanagedAIApiController controller;
	private String internalDocsKey;
	private TestUserAuth testUserAuth;

	static class TestUserAuth extends controllers.auth.UserAuth {
		boolean authenticated = true;
		@Override
		public Optional<String> getUsername(Request request) {
			return authenticated ? Optional.of("testuser") : Optional.empty();
		}
	}

	static class TestableAiService extends UnmanagedAIApiService {
		services.api.remoting.RemoteApiRequest lastRequest;

		public TestableAiService(com.typesafe.config.Config config) {
			super(config != null ? config : ConfigFactory.empty(), null, null, null, null, null, null, null,
					new LocalModelMetadata(config != null ? config : ConfigFactory.empty()), null);
		}

		public TestableAiService() {
			this(ConfigFactory.empty());
		}

		@Override
		public java.util.concurrent.CompletableFuture<Void> submitApiRequest(services.api.remoting.RemoteApiRequest request) {
			this.lastRequest = request;
			request.setOutcome(services.api.remoting.RemoteApiRequest.Outcome.OK);
			request.setResult(Optional.of(play.libs.Json.newObject().put("result", "ok").put("image_id", "test_img_123").toString()));
			return java.util.concurrent.CompletableFuture.completedFuture(null);
		}
	}

	@Before
	public void setUp() {
		controller = new UnmanagedAIApiController();
		controller.environment = play.Environment.simple();
		TestableAiService aiService = new TestableAiService();
		controller.aiApiService = aiService;
		testUserAuth = new TestUserAuth();
		controller.userAuth = testUserAuth;
		internalDocsKey = aiService.getInternalDocumentationAPIKey();
	}

	@Test
	public void testDevelopmentLocalhostReferer() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "dummy_key");
		assertEquals("Should grant internal documentation key for localhost dev referer", internalDocsKey, resolvedKey);
	}

	@Test
	public void testProductionWafHttpsReferer() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("X-Forwarded-Proto", "https")
				.header("X-Forwarded-Port", "443")
				.header("Referer", "https://datafoundry.tue.nl/documentation/Guides/LocalAI/examples/example1.html")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "dummy_key");
		assertEquals("Should grant internal documentation key for production WAF referer", internalDocsKey, resolvedKey);
	}

	@Test
	public void testProductionWafWithXForwardedHost() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry-container:9000")
				.header("X-Forwarded-Host", "datafoundry.tue.nl")
				.header("X-Forwarded-Proto", "https")
				.header("Referer", "https://datafoundry.tue.nl/documentation/examples/example2.html")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "dummy_key");
		assertEquals("Should resolve public host via X-Forwarded-Host and grant documentation key", internalDocsKey, resolvedKey);
	}

	@Test
	public void testProductionWafWithMultipleXForwardedHosts() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry-container:9000")
				.header("X-Forwarded-Host", "datafoundry.tue.nl, proxy1.internal")
				.header("Referer", "https://datafoundry.tue.nl/documentation")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "dummy_key");
		assertEquals("Should use first entry in comma-separated X-Forwarded-Host", internalDocsKey, resolvedKey);
	}

	@Test
	public void testAuthorizeWithPlaceholderKeyFromDocumentation() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Authorization", "Bearer YOUR_API_KEY")
				.header("Referer", "https://datafoundry.tue.nl/documentation/index.html")
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertTrue("Authorize should succeed for documentation referer", call.isPresent());
		assertEquals(internalDocsKey, call.get().apiKey());
	}

	@Test
	public void testAuthorizeWithoutAuthorizationHeaderFromDocumentation() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Referer", "https://datafoundry.tue.nl/documentation/index.html")
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertTrue("Authorize should succeed even without Authorization header if from documentation", call.isPresent());
		assertEquals(internalDocsKey, call.get().apiKey());
	}

	@Test
	public void testAuthorizeWithEmptyBearerTokenFromDocumentation() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Authorization", "Bearer ")
				.header("Referer", "https://datafoundry.tue.nl/documentation/index.html")
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertTrue("Authorize should succeed with empty bearer token if from documentation", call.isPresent());
		assertEquals(internalDocsKey, call.get().apiKey());
	}

	@Test
	public void testRejectsForgedRefererFragmentH5() {
		// Finding H5 attack vector: fragment containing the target hostname
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Referer", "https://evil.example/documentation#datafoundry.tue.nl")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "attacker_key");
		assertEquals("Must reject forged referer with hostname in fragment", "attacker_key", resolvedKey);
	}

	@Test
	public void testRejectsCrossDomainReferer() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Referer", "https://attacker.com/documentation/malicious.html")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "attacker_key");
		assertEquals("Must reject cross-domain referer", "attacker_key", resolvedKey);
	}

	@Test
	public void testRejectsNonDocumentationPath() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Referer", "https://datafoundry.tue.nl/profile")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "my_key");
		assertEquals("Must reject non-documentation path", "my_key", resolvedKey);
	}

	@Test
	public void testRejectsMissingReferer() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "my_key");
		assertEquals("Must keep original key when Referer header is missing", "my_key", resolvedKey);
	}

	@Test
	public void testAuthorizeRejectsMissingAuthWhenNotFromDocumentation() {
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertFalse("Authorize must reject requests with no token and no documentation referer", call.isPresent());
	}

	@Test
	public void testRejectsDocumentationKeyWhenUnauthenticated() {
		testUserAuth.authenticated = false;
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Referer", "https://datafoundry.tue.nl/documentation/index.html")
				.build();

		String resolvedKey = controller.checkDocumentationAPIKey(request, "dummy_key");
		assertEquals("Must not grant documentation key when unauthenticated", "dummy_key", resolvedKey);
	}

	@Test
	public void testAuthorizeAcceptsInternalSystemKeyWithoutSession() {
		testUserAuth.authenticated = false;
		String systemKey = controller.aiApiService.getInternalSystemKey();
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Authorization", "Bearer " + systemKey)
				.header(ApiServiceConstants.X_API_USER, "agent@example.com")
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertTrue("Internal system key must be authorized without session", call.isPresent());
		assertEquals("agent@example.com", call.get().username());
		assertEquals(systemKey, call.get().apiKey());
	}

	@Test
	public void testAuthorizeRejectsDocumentationKeyWithoutSession() {
		testUserAuth.authenticated = false;
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Authorization", "Bearer " + internalDocsKey)
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertFalse("Documentation key must be rejected without active session", call.isPresent());
	}

	@Test
	public void testAuthorizeAcceptsDocumentationKeyWithSession() {
		testUserAuth.authenticated = true;
		Request request = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "datafoundry.tue.nl")
				.header("Authorization", "Bearer " + internalDocsKey)
				.build();

		Optional<ApiCall> call = controller.authorize(request);
		assertTrue("Documentation key must be accepted with active session", call.isPresent());
		assertEquals(internalDocsKey, call.get().apiKey());
	}

	@Test
	public void testChatCompletionModelPlaceholderResolution() throws Exception {
		com.typesafe.config.Config config = ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.default", "hermes-default-3-8b",
				"df.processing.ai.models.chat", "hermes-chat-3-8b",
				"df.processing.ai.models.vision", "llava-vision-v1",
				"df.processing.ai.models.coding", "qwen-coding-27b"
		));
		TestableAiService testAi = new TestableAiService(config);
		controller.aiApiService = testAi;

		// 1. "default" placeholder
		Request req1 = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "default"))
				.build();
		play.mvc.Result res1 = controller.chatCompletion(req1).toCompletableFuture().get();
		assertEquals(200, res1.status());
		assertEquals("hermes-default-3-8b", testAi.lastRequest.getModel());
		assertEquals("hermes-default-3-8b", testAi.lastRequest.getParams().get("model").asText());

		// 2. "vision" placeholder
		Request req2 = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "vision"))
				.build();
		play.mvc.Result res2 = controller.chatCompletion(req2).toCompletableFuture().get();
		assertEquals(200, res2.status());
		assertEquals("llava-vision-v1", testAi.lastRequest.getModel());
		assertEquals("llava-vision-v1", testAi.lastRequest.getParams().get("model").asText());

		// 3. "coding" placeholder
		Request req3 = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "coding"))
				.build();
		play.mvc.Result res3 = controller.chatCompletion(req3).toCompletableFuture().get();
		assertEquals(200, res3.status());
		assertEquals("qwen-coding-27b", testAi.lastRequest.getModel());

		// 4. Missing/omitted model parameter defaults to default placeholder
		Request req4 = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject())
				.build();
		play.mvc.Result res4 = controller.chatCompletion(req4).toCompletableFuture().get();
		assertEquals(200, res4.status());
		assertEquals("hermes-default-3-8b", testAi.lastRequest.getModel());

		// 5. Literal concrete model ID passes through
		Request req5 = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/chat/completions")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "openai/gpt-4o"))
				.build();
		play.mvc.Result res5 = controller.chatCompletion(req5).toCompletableFuture().get();
		assertEquals(200, res5.status());
		assertEquals("openai/gpt-4o", testAi.lastRequest.getModel());
	}

	@Test
	public void testImageEditRequiresAuth() throws Exception {
		Request req = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/images/edits")
				.bodyJson(play.libs.Json.newObject().put("prompt", "a test"))
				.build();
		play.mvc.Result res = controller.imageEdit(req).toCompletableFuture().get();
		assertEquals(400, res.status());
	}

	@Test
	public void testImageEditMissingImageReturnsBadRequest() throws Exception {
		Request req = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/images/edits")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("prompt", "a test"))
				.build();
		play.mvc.Result res = controller.imageEdit(req).toCompletableFuture().get();
		assertEquals(400, res.status());
	}

	@Test
	public void testImageEditOversizedBase64Returns413() throws Exception {
		// Create a string > 10MB
		StringBuilder sb = new StringBuilder("data:image/png;base64,");
		while (sb.length() < 10 * 1024 * 1024 + 100) {
			sb.append("A".repeat(1024));
		}
		Request req = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/images/edits")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("image", sb.toString()).put("prompt", "a test"))
				.build();
		play.mvc.Result res = controller.imageEdit(req).toCompletableFuture().get();
		assertEquals(413, res.status());
	}

	@Test
	public void testImageEditInvalidMagicBytesReturnsBadRequest() throws Exception {
		String invalidBase64 = "data:image/png;base64," + java.util.Base64.getEncoder().encodeToString("not an image binary header".getBytes());
		Request req = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/images/edits")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("image", invalidBase64).put("prompt", "a test"))
				.build();
		play.mvc.Result res = controller.imageEdit(req).toCompletableFuture().get();
		assertEquals(400, res.status());
	}

	@Test
	public void testImageEditValidPngAccepted() throws Exception {
		String validPngBase64 = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
		Request req = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/images/edits")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("image", validPngBase64).put("prompt", "a test"))
				.build();
		play.mvc.Result res = controller.imageEdit(req).toCompletableFuture().get();
		assertEquals(200, res.status());
	}

	@Test
	public void testImageMissingTokenReturns404() throws Exception {
		Request req = new Http.RequestBuilder()
				.method("GET")
				.uri("/v1/images/missing-token-xyz")
				.build();
		play.mvc.Result res = controller.image(req, "missing-token-xyz");
		assertEquals(404, res.status());
	}

	@Test
	public void testRobotSpeechRejectsUnauthenticatedAndInvalidKeys() throws Exception {
		testUserAuth.authenticated = false;

		// 1. Missing Authorization header
		Request noAuth = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/audio/speech")
				.bodyJson(play.libs.Json.newObject().put("model", "robot").put("input", "hello"))
				.build();
		assertEquals(400, controller.speechGeneration(noAuth).toCompletableFuture().get().status());

		// 2. Arbitrary Bearer token when service enforces key verification
		UnmanagedAIApiService rejectingService = new TestableAiService() {
			@Override
			public Optional<ApiKeyVerificationFailure> verifyAndChargeApiKey(String apiKey, int requestedTokens,
					boolean failClosedIfNoDatastore) {
				return Optional.of(new ApiKeyVerificationFailure(401, "Invalid API key.", "unauthorized"));
			}
		};
		controller.aiApiService = rejectingService;
		Request badBearer = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/audio/speech")
				.header("Authorization", "Bearer bogus-token")
				.bodyJson(play.libs.Json.newObject().put("model", "robot").put("input", "hello"))
				.build();
		assertEquals(401, controller.speechGeneration(badBearer).toCompletableFuture().get().status());
	}

	@Test
	public void testRobotSpeechRejectsOutOfRangeSpeedAndAllowsValidDocsSession() throws Exception {
		// Out-of-bounds speed rejected
		Request slowReq = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/audio/speech")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "robot").put("voice", "sam")
						.put("input", "hello").put("speed", 0.101))
				.build();
		assertEquals(400, controller.speechGeneration(slowReq).toCompletableFuture().get().status());

		// Valid docs session synthesizes SAM speech
		Request okReq = new Http.RequestBuilder()
				.method("POST")
				.uri("/v1/audio/speech")
				.header("Host", "localhost:9000")
				.header("Referer", "http://localhost:9000/documentation/index.html")
				.bodyJson(play.libs.Json.newObject().put("model", "robot").put("voice", "sam")
						.put("input", "hello").put("speed", 1.0))
				.build();
		play.mvc.Result res = controller.speechGeneration(okReq).toCompletableFuture().get();
		assertEquals(200, res.status());
		assertEquals("audio/wav", res.contentType().orElse(""));
	}

	@Test
	public void testSamSynthesizerClampsExtremeSpeedSafely() {
		short[] pcm = services.api.ai.tts.SamSynthesizer.synthesizePcm("hello world", 120.0, 0.001);
		assertTrue("Synthesized PCM should be non-empty", pcm.length > 0);
		assertTrue("Synthesized PCM must be bounded by MAX_SYNTHESIS_SECONDS",
				pcm.length <= services.api.ai.tts.SamSynthesizer.SAMPLE_RATE
						* services.api.ai.tts.SamSynthesizer.MAX_SYNTHESIS_SECONDS);
	}

	@Test
	public void testIsValidApiKeyFailsClosedInProdWithoutDatastore() {
		TestableAiService svc = new TestableAiService();
		assertFalse("Arbitrary token must fail closed when failClosedIfNoDatastore=true",
				svc.isValidApiKey("bogus-token", true));
		assertTrue("Internal documentation key remains valid",
				svc.isValidApiKey(svc.getInternalDocumentationAPIKey(), true));
		assertEquals(503, svc.verifyAndChargeApiKey("bogus-token", 1, true).get().statusCode());
	}

	@Test
	public void testSharedWsHttpClientIsReusedAcrossCalls() {
		java.net.http.HttpClient c1 = controller.getSharedWsHttpClient();
		java.net.http.HttpClient c2 = controller.getSharedWsHttpClient();
		assertTrue("WebSocket HttpClient must be reused as a shared singleton", c1 == c2);
	}

	@Test
	public void testAudioTranscriptionStreamDocsUserKeyIsolation() throws Exception {
		com.typesafe.config.Config cfg = ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.lanes.stt_realtime.concurrency", 8,
				"df.processing.ai.lanes.stt_realtime.max_per_user", 1
		));
		services.api.ai.AiLaneLimiter limiter = new services.api.ai.AiLaneLimiter(cfg);
		TestableAiService svcWithLimiter = new TestableAiService(cfg) {
			@Override
			public services.api.ai.AiLaneLimiter getLaneLimiter() {
				return limiter;
			}
		};

		// Inject testUserAuth returning distinct users per request
		final java.util.concurrent.atomic.AtomicReference<String> currentUser = new java.util.concurrent.atomic.AtomicReference<>("alice@tue.nl");
		controller.aiApiService = svcWithLimiter;
		controller.userAuth = new controllers.auth.UserAuth() {
			@Override
			public Optional<String> getUsername(play.mvc.Http.RequestHeader request) {
				return Optional.of(currentUser.get());
			}
		};

		// Two distinct docs users must both acquire STT_REALTIME even when max_per_user=1,
		// because docs requests key on session username rather than the shared internalDocumentationAPIKey.
		org.apache.pekko.actor.ActorSystem sys = org.apache.pekko.actor.ActorSystem.create("ws-test");
		try {
			controller.materializer = org.apache.pekko.stream.Materializer.createMaterializer(sys);

			Http.RequestHeader reqAlice = new Http.RequestBuilder()
					.method("GET")
					.uri("/v1/audio/transcriptions/stream")
					.header("Host", "localhost:9000")
					.build();
			play.mvc.WebSocket ws = controller.audioTranscriptionStream();
			var resAlice = ws.apply(reqAlice).toCompletableFuture().get();
			assertTrue("Alice docs session should be accepted", resAlice.right.isPresent());

			currentUser.set("bob@tue.nl");
			Http.RequestHeader reqBob = new Http.RequestBuilder()
					.method("GET")
					.uri("/v1/audio/transcriptions/stream")
					.header("Host", "localhost:9000")
					.build();
			var resBob = ws.apply(reqBob).toCompletableFuture().get();
			assertTrue("Bob docs session must not be blocked by Alice", resBob.right.isPresent());
		} finally {
			sys.terminate();
		}
	}

	@Test
	public void testAudioTranscriptionStreamPlaceholderTokenWithDocsReferer() throws Exception {
		final java.util.concurrent.atomic.AtomicBoolean authenticated = new java.util.concurrent.atomic.AtomicBoolean(true);
		TestableAiService strictService = new TestableAiService() {
			@Override
			public Optional<ApiKeyVerificationFailure> verifyAndChargeApiKey(String apiKey, int requestedTokens,
					boolean failClosedIfNoDatastore) {
				if (getInternalDocumentationAPIKey().equals(apiKey)) {
					return Optional.empty();
				}
				return Optional.of(new ApiKeyVerificationFailure(401, "Invalid API key.", "unauthorized"));
			}
		};
		controller.aiApiService = strictService;
		controller.userAuth = new controllers.auth.UserAuth() {
			@Override
			public Optional<String> getUsername(play.mvc.Http.RequestHeader request) {
				return authenticated.get() ? Optional.of("alice@tue.nl") : Optional.empty();
			}
		};

		org.apache.pekko.actor.ActorSystem sys = org.apache.pekko.actor.ActorSystem.create("ws-docs-auth-test");
		try {
			controller.materializer = org.apache.pekko.stream.Materializer.createMaterializer(sys);
			play.mvc.WebSocket ws = controller.audioTranscriptionStream();

			// 1. Authenticated user on /documentation/... with placeholder YOUR_API_KEY -> allowed
			Http.RequestHeader validDocsReq = new Http.RequestBuilder()
					.method("GET")
					.uri("/v1/audio/transcriptions/stream?token=YOUR_API_KEY")
					.header("Host", "localhost:9000")
					.header("Referer", "http://localhost:9000/documentation/Guides/LocalAI/examples/example5.html")
					.build();
			var resOk = ws.apply(validDocsReq).toCompletableFuture().get();
			assertTrue("Authenticated /documentation request with YOUR_API_KEY should be accepted", resOk.right.isPresent());

			// 2. Authenticated user from non-documentation referer with YOUR_API_KEY -> rejected (401)
			Http.RequestHeader nonDocsReq = new Http.RequestBuilder()
					.method("GET")
					.uri("/v1/audio/transcriptions/stream?token=YOUR_API_KEY")
					.header("Host", "localhost:9000")
					.header("Referer", "http://localhost:9000/projects")
					.build();
			var resNonDocs = ws.apply(nonDocsReq).toCompletableFuture().get();
			assertTrue("Non-documentation referer with placeholder key must be rejected", resNonDocs.left.isPresent());
			assertEquals(401, resNonDocs.left.get().status());

			// 3. Unauthenticated user on /documentation/... with YOUR_API_KEY -> rejected (401)
			authenticated.set(false);
			var resUnauth = ws.apply(validDocsReq).toCompletableFuture().get();
			assertTrue("Unauthenticated /documentation request with placeholder key must be rejected", resUnauth.left.isPresent());
			assertEquals(401, resUnauth.left.get().status());
		} finally {
			sys.terminate();
		}
	}
}
