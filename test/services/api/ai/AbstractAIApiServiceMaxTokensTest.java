package services.api.ai;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import play.libs.Json;
import services.api.ApiServiceConstants;
import services.api.remoting.RemoteApiRequest;

public class AbstractAIApiServiceMaxTokensTest {

	static class ConcreteAIApiService extends AbstractAIApiService {
		public ConcreteAIApiService(Config configuration) {
			super(configuration, null, null, null,
					new LocalModelMetadata(configuration != null ? configuration : ConfigFactory.empty()));
		}

		public void testPreProcess(RemoteApiRequest request) {
			super.preProcessRequest(request);
		}
	}

	@Test
	public void testDefaultMaxTokensFallbackTo4096WhenUnconfigured() {
		Config config = ConfigFactory.empty();
		ConcreteAIApiService service = new ConcreteAIApiService(config);
		assertEquals(4096, service.getDefaultMaxTokens());

		ObjectNode params = Json.newObject().put("model", "test-model");
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertTrue(params.has(ApiServiceConstants.REQUEST_MAX_TOKENS));
		assertEquals(4096, params.get(ApiServiceConstants.REQUEST_MAX_TOKENS).asInt());
	}

	@Test
	public void testCustomConfiguredDefaultMaxTokens() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.default_max_tokens", 8192);
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);
		assertEquals(8192, service.getDefaultMaxTokens());

		ObjectNode params = Json.newObject().put("model", "test-model");
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertTrue(params.has(ApiServiceConstants.REQUEST_MAX_TOKENS));
		assertEquals(8192, params.get(ApiServiceConstants.REQUEST_MAX_TOKENS).asInt());
	}

	@Test
	public void testExplicitMaxTokensPreserved() {
		Config config = ConfigFactory.empty();
		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("model", "test-model").put("max_tokens", 1000);
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertEquals(1000, params.get(ApiServiceConstants.REQUEST_MAX_TOKENS).asInt());
	}

	@Test
	public void testMaxCompletionTokensPreventsMaxTokensInjection() {
		Config config = ConfigFactory.empty();
		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("model", "test-model").put("max_completion_tokens", 2048);
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertFalse(params.has(ApiServiceConstants.REQUEST_MAX_TOKENS));
		assertEquals(2048, params.get("max_completion_tokens").asInt());
	}

	@Test
	public void testDefaultMaxTokensZeroDisablesInjection() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.default_max_tokens", 0);
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);
		assertEquals(0, service.getDefaultMaxTokens());

		ObjectNode params = Json.newObject().put("model", "test-model");
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertFalse(params.has(ApiServiceConstants.REQUEST_MAX_TOKENS));
	}

	@Test
	public void testInternalParametersStrippedFromUpstreamPayload() {
		Config config = ConfigFactory.empty();
		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("model", "test-model")
				.put(ApiServiceConstants.REQUEST_API_TOKEN, "secret-token")
				.put(ApiServiceConstants.REQUEST_TASK, "chat_completion")
				.put(ApiServiceConstants.REQUEST_SERVER, "https://data-foundry.net");
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		assertFalse("api_token must be stripped before forwarding to upstream OpenAI-compatible LLM",
				params.has(ApiServiceConstants.REQUEST_API_TOKEN));
		assertFalse("task must be stripped before forwarding to upstream OpenAI-compatible LLM",
				params.has(ApiServiceConstants.REQUEST_TASK));
		assertFalse("server must be stripped before forwarding to upstream OpenAI-compatible LLM",
				params.has(ApiServiceConstants.REQUEST_SERVER));
	}

	@Test
	public void testMessageNameStrippedFromUpstreamPayload() {
		Config config = ConfigFactory.empty();
		ConcreteAIApiService service = new ConcreteAIApiService(config);

		com.fasterxml.jackson.databind.node.ArrayNode messages = Json.newArray();
		messages.add(Json.newObject().put("role", "system").put("name", "system").put("content", "You are an assistant."));
		messages.add(Json.newObject().put("role", "user").put("name", "Bob_R").put("content", "Hello"));
		messages.add(Json.newObject().put("role", "assistant").put("name", "Agent").put("content", "Hi!"));
		messages.add(Json.newObject().put("role", "tool").put("name", "tool_result").put("tool_call_id", "call_123").put("content", "ok"));

		ObjectNode params = Json.newObject().put("model", "test-model").set(ApiServiceConstants.REQUEST_MESSAGES, messages);
		RemoteApiRequest request = new RemoteApiRequest("chat", 1000, "user", "key", 1L, params);

		service.testPreProcess(request);

		for (com.fasterxml.jackson.databind.JsonNode msg : params.get(ApiServiceConstants.REQUEST_MESSAGES)) {
			assertFalse("name must be stripped from chat message to prevent NInfer 400 errors", msg.has("name"));
			assertTrue("role must be preserved", msg.has("role"));
			assertTrue("content must be preserved", msg.has("content"));
		}
	}

	@Test
	public void testImageGenerationModelDefaultResolutionWhenModelOmitted() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.models.image", "Flux-schnell");
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("prompt", "a red cube");
		RemoteApiRequest request = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_IMAGE_GENERATION, 1000, "user",
				"key", 1L, params);

		// Initial RemoteApiRequest model must NOT be hermes text LLM
		assertEquals(services.api.ai.LocalModelMetadata.PLACEHOLDER_IMAGE, request.getModel());

		service.testPreProcess(request);

		// After preProcess, model must be mapped to configured Flux model
		assertEquals("Flux-schnell", request.getModel());
		assertTrue("model must be injected into request params", params.has(ApiServiceConstants.REQUEST_MODEL));
		assertEquals("Flux-schnell", params.get(ApiServiceConstants.REQUEST_MODEL).asText());
	}

	@Test
	public void testImageGenerationModelDefaultResolutionWhenDefaultSpecified() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.models.image", "Flux-schnell");
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("prompt", "a red cube").put("model", "default");
		RemoteApiRequest request = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_IMAGE_GENERATION, 1000, "user",
				"key", 1L, params);

		service.testPreProcess(request);

		// 'default' on image task must resolve to Flux-schnell, not hermes text LLM
		assertEquals("Flux-schnell", request.getModel());
		assertEquals("Flux-schnell", params.get(ApiServiceConstants.REQUEST_MODEL).asText());
	}

	@Test
	public void testImageGenerationCustomModelPreserved() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.models.image", "Flux-schnell");
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("prompt", "a red cube").put("model", "custom-sdxl");
		RemoteApiRequest request = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_IMAGE_GENERATION, 1000, "user",
				"key", 1L, params);

		service.testPreProcess(request);

		assertEquals("custom-sdxl", request.getModel());
		assertEquals("custom-sdxl", params.get(ApiServiceConstants.REQUEST_MODEL).asText());
	}

	@Test
	public void testSpeechGenerationModelDefaultResolution() {
		Map<String, Object> map = new HashMap<>();
		map.put("df.processing.ai.models.tts", "kokoro");
		Config config = ConfigFactory.parseMap(map);

		ConcreteAIApiService service = new ConcreteAIApiService(config);

		ObjectNode params = Json.newObject().put("prompt", "hello world");
		RemoteApiRequest request = new RemoteApiRequest(ApiServiceConstants.REQUEST_TASK_SPEECH_GENERATION, 1000, "user",
				"key", 1L, params);

		assertEquals(services.api.ai.LocalModelMetadata.PLACEHOLDER_TTS, request.getModel());

		service.testPreProcess(request);

		assertEquals("kokoro", request.getModel());
		assertEquals("kokoro", params.get(ApiServiceConstants.REQUEST_MODEL).asText());
	}
}
