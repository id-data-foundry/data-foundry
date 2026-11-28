package services.api.ai;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.Test;
import services.api.ai.LocalModelMetadata.ModelMetadata;

public class LocalModelMetadataTest {

	private static Path resolveTestFile(String relativePath) {
		Path[] candidates = new Path[] {
			Path.of(relativePath),
			Path.of("DataFoundry", relativePath),
			Path.of("../..", relativePath),
			Path.of("..", relativePath)
		};
		for (Path p : candidates) {
			if (Files.exists(p)) {
				return p;
			}
		}
		return Path.of(relativePath);
	}

	@Test
	public void testParseOpenAIAPIModels() throws IOException {
		String jsonContent = Files.readString(resolveTestFile("test/services/api/ai/openai-api-format.json"));
		LocalModelMetadata localModelMetadata = new LocalModelMetadata();
		localModelMetadata.updateModels(jsonContent);

		List<ModelMetadata> models = localModelMetadata.getModels();
		assertNotNull(models);
		assertEquals(1, models.size());

		ModelMetadata model = models.get(0);
		assertEquals("openai/gpt-oss-20b", model.id());
		assertEquals("openai/gpt-oss-20b", model.name());
		// Verify capability type is parsed if present or not guessed
		// In openai-api-models.json, type is not present
		assertEquals(null, model.type());
	}

	@Test
	public void testParseLiteLLMFormat() throws IOException {
		String jsonContent = Files.readString(resolveTestFile("test/services/api/ai/litellm-format.json"));
		LocalModelMetadata localModelMetadata = new LocalModelMetadata();
		localModelMetadata.updateModels(jsonContent);

		List<ModelMetadata> models = localModelMetadata.getModels();
		assertNotNull(models);
		assertEquals(1, models.size());

		ModelMetadata model = models.get(0);
		assertEquals("gpt-4", model.id());
		assertEquals("gpt-4", model.name());
		// Verify alias contains the model_info.id "e889baacd17f591cce4c63639275ba5e8dc60765d6c553e6ee5a504b19e50ddc"
		assertNotNull(model.alias());
		assertTrue(model.alias().contains("e889baacd17f591cce4c63639275ba5e8dc60765d6c553e6ee5a504b19e50ddc"));
		
		// In litellm-format.json, type is not present under model_info or root
		assertEquals(null, model.type());
	}

	@Test
	public void testResolvePlaceholdersFromConfig() {
		com.typesafe.config.Config config = com.typesafe.config.ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.default", "my-default-model",
				"df.processing.ai.models.chat", "my-chat-model",
				"df.processing.ai.models.vision", "my-vision-model",
				"df.processing.ai.models.coding", "my-coding-model",
				"df.processing.ai.models.translate", "my-translate-model",
				"df.processing.ai.models.image", "my-image-model"
		));

		LocalModelMetadata metadata = new LocalModelMetadata(config);

		assertEquals("my-default-model", metadata.mapModelId("default"));
		assertEquals("my-default-model", metadata.mapModelId("DEFAULT"));
		assertEquals("my-default-model", metadata.mapModelId(null));
		assertEquals("my-default-model", metadata.mapModelId(""));
		assertEquals("my-chat-model", metadata.mapModelId("chat"));
		assertEquals("my-chat-model", metadata.mapModelId("CHAT"));
		assertEquals("my-vision-model", metadata.mapModelId("vision"));
		assertEquals("my-vision-model", metadata.mapModelId("VISION"));
		assertEquals("my-vision-model", metadata.mapModelId("image-to-text"));
		assertEquals("my-coding-model", metadata.mapModelId("coding"));
		assertEquals("my-coding-model", metadata.mapModelId("code"));
		assertEquals("my-translate-model", metadata.mapModelId("translate"));
		assertEquals("my-translate-model", metadata.mapModelId("translation"));
		assertEquals("my-image-model", metadata.mapModelId("image"));
		assertEquals("my-image-model", metadata.mapModelId("text-to-image"));
		assertEquals("my-image-model", metadata.mapModelId("image-edit"));
		assertEquals("my-image-model", metadata.mapModelId("image-to-image"));
		assertEquals("my-image-model", metadata.mapModelId("image-variation"));

		// Non-placeholder literal model IDs pass through untouched
		assertEquals("custom-unknown-model", metadata.mapModelId("custom-unknown-model"));
		assertEquals("openai/gpt-4o", metadata.mapModelId("openai/gpt-4o"));

		assertTrue(metadata.isPlaceholder("default"));
		assertTrue(metadata.isPlaceholder("vision"));
		assertTrue(metadata.isPlaceholder("coding"));
		assertTrue(metadata.isPlaceholder("image-edit"));
		assertTrue(metadata.isPlaceholder("image-to-image"));
		assertTrue(metadata.isPlaceholder("image-variation"));
		org.junit.Assert.assertFalse(metadata.isPlaceholder("openai/gpt-4o"));
	}

	@Test
	public void testFallbackWhenSpecificPlaceholderOmitted() {
		com.typesafe.config.Config config = com.typesafe.config.ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.default", "fallback-default"
		));

		LocalModelMetadata metadata = new LocalModelMetadata(config);

		// Text/LLM placeholders fall back to default
		assertEquals("fallback-default", metadata.mapModelId("chat"));
		assertEquals("fallback-default", metadata.mapModelId("coding"));
		assertEquals("fallback-default", metadata.mapModelId("text"));
		assertEquals("fallback-default", metadata.mapModelId("translate"));

		// Modality-specific placeholders strictly DO NOT fall back to text models!
		assertEquals("vision", metadata.mapModelId("vision"));
		assertEquals("image", metadata.mapModelId("image"));
		assertEquals("stt", metadata.mapModelId("stt"));
		assertEquals("tts", metadata.mapModelId("tts"));
	}

	@Test
	public void testPlaceholdersCombinedWithDiscoveredModelAliases() {
		com.typesafe.config.Config config = com.typesafe.config.ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.default", "alias-default",
				"df.processing.ai.models.vision", "alias-vision"
		));

		LocalModelMetadata metadata = new LocalModelMetadata(config);

		String mockModelsJson = "[{\"id\": \"canonical-default\", \"alias\": [\"alias-default\"]},"
				+ "{\"id\": \"canonical-vision\", \"alias\": [\"alias-vision\"]}]";
		metadata.updateModels(mockModelsJson);

		// Placeholder resolves to alias, which then resolves to canonical model ID
		assertEquals("canonical-default", metadata.mapModelId("default"));
		assertEquals("canonical-vision", metadata.mapModelId("vision"));
	}

	@Test
	public void testVendorPrefixedModelIdFallbackToUnprefixedAlias() {
		LocalModelMetadata metadata = new LocalModelMetadata();
		String mockModelsJson = "[{\"id\": \"qwen3.8-27b\", \"alias\": [\"qwen/qwen3.8-27b\", \"qwen3.6-27b\", \"qwen3.5-27b\"]}]";
		metadata.updateModels(mockModelsJson);

		// Direct lookup by ID
		assertEquals("qwen3.8-27b", metadata.mapModelId("qwen3.8-27b"));
		// Lookup by exact alias
		assertEquals("qwen3.8-27b", metadata.mapModelId("qwen3.6-27b"));
		// Lookup by vendor-prefixed ID when only unprefixed alias is registered
		assertEquals("qwen3.8-27b", metadata.mapModelId("qwen/qwen3.6-27b"));
		// Fallback for unknown vendor-prefixed ID
		assertEquals("other-vendor/unknown-model", metadata.mapModelId("other-vendor/unknown-model"));
	}

	@Test
	public void testExplicitImageEditModel() {
		com.typesafe.config.Config config = com.typesafe.config.ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.image", "flux-schnell",
				"df.processing.ai.models.image_edit", "sd-inpainting-v2"
		));

		LocalModelMetadata metadata = new LocalModelMetadata(config);
		assertEquals("flux-schnell", metadata.mapModelId("image"));
		assertEquals("flux-schnell", metadata.mapModelId("text-to-image"));
		assertEquals("sd-inpainting-v2", metadata.mapModelId("image-edit"));
		assertEquals("sd-inpainting-v2", metadata.mapModelId("image-to-image"));
		assertEquals("sd-inpainting-v2", metadata.mapModelId("image-variation"));
	}

	@Test
	public void testMergeSidecarModelsIntoPlatformModels() {
		LocalModelMetadata metadata = new LocalModelMetadata();
		String primaryLlmJson = "{\"object\": \"list\", \"data\": ["
				+ "{\"id\": \"hermes-2-pro-llama-3-8b\", \"name\": \"Hermes 2 Pro\", \"type\": \"chat\"}"
				+ "]}";
		String mfluxImagesJson = "{\"object\": \"list\", \"data\": ["
				+ "{\"id\": \"Flux-schnell\", \"name\": \"FLUX.1 Schnell\", \"type\": \"image\", \"alias\": [\"schnell\", \"flux-schnell\"]},"
				+ "{\"id\": \"Krea-2\", \"name\": \"Krea 2 Turbo\", \"type\": \"image\", \"alias\": [\"krea-2\", \"krea2\"]},"
				+ "{\"id\": \"Ideogram-4\", \"name\": \"Ideogram 4\", \"type\": \"image\", \"alias\": [\"ideogram-4\", \"ideogram\"]},"
				+ "{\"id\": \"Flux-fill\", \"name\": \"FLUX.1 Fill\", \"type\": \"image\", \"alias\": [\"fill\", \"fill-dev\"]}"
				+ "]}";
		String sttJson = "[\"parakeet_v3\", \"whisper-large\"]";

		String mergedJson = metadata.mergeModelJsonResponses(primaryLlmJson,
				java.util.List.of(mfluxImagesJson, sttJson));
		assertTrue(metadata.updateModels(mergedJson));

		assertEquals("hermes-2-pro-llama-3-8b", metadata.mapModelId("hermes-2-pro-llama-3-8b"));
		assertEquals("Flux-schnell", metadata.mapModelId("schnell"));
		assertEquals("Krea-2", metadata.mapModelId("krea-2"));
		assertEquals("Ideogram-4", metadata.mapModelId("ideogram-4"));
		assertEquals("Flux-fill", metadata.mapModelId("fill-dev"));
		assertEquals("parakeet_v3", metadata.mapModelId("parakeet_v3"));
		assertEquals(7, metadata.getModels().size());
	}

	@Test
	public void testVisionPlaceholderAutoDiscoversVisionTypeOrTagFromLoadedModels() {
		LocalModelMetadata metadata = new LocalModelMetadata();
		String modelsJson = "["
				+ "{\"id\": \"hermes-2-pro-llama-3-8b\", \"name\": \"Hermes 2\", \"type\": \"📄\", \"tags\": [\"small\"]},"
				+ "{\"id\": \"gemma-4-e4b-it-mlx\", \"name\": \"Gemma 4 E4B\", \"type\": \"📄 + vision\", \"tags\": [\"small\", \"vision\"]}"
				+ "]";
		assertTrue(metadata.updateModels(modelsJson));
		assertEquals("gemma-4-e4b-it-mlx", metadata.mapModelId("vision"));
		assertEquals("gemma-4-e4b-it-mlx", metadata.mapModelId("image-to-text"));
	}

	@Test
	public void testLlmDisplayModelFilteringAndPlaceholdersByModelId() {
		com.typesafe.config.Config config = com.typesafe.config.ConfigFactory.parseMap(java.util.Map.of(
				"df.processing.ai.models.default", "hermes-2-pro-llama-3-8b",
				"df.processing.ai.models.coding", "qwen/qwen3.6-35b-a3b",
				"df.processing.ai.models.translate", "apertus-8b",
				"df.processing.ai.models.vision", "gemma-4-e4b-it-mlx"
		));
		LocalModelMetadata metadata = new LocalModelMetadata(config);
		String modelsJson = "["
				+ "{\"id\": \"hermes-2-pro-llama-3-8b\", \"name\": \"Hermes 2\", \"type\": \"text\", \"tags\": [\"small\", \"tool\"]},"
				+ "{\"id\": \"qwen3.6-35b-a3b\", \"name\": \"Qwen3.6 35b A3b\", \"type\": \"text + vision\", \"tags\": [\"large\", \"vision\", \"coding\"], \"alias\": [\"qwen/qwen3.6-35b-a3b\"]},"
				+ "{\"id\": \"apertus-8b-instruct-2509\", \"name\": \"Apertus 8b\", \"type\": \"text\", \"tags\": [\"medium\", \"multilingual\"], \"alias\": [\"apertus-8b\"]},"
				+ "{\"id\": \"gemma-4-e4b-it-mlx\", \"name\": \"Gemma 4 E4B\", \"type\": \"text + vision\", \"tags\": [\"small\", \"vision\"]},"
				+ "{\"id\": \"Flux-schnell\", \"name\": \"FLUX.1 Schnell\", \"type\": \"image\", \"tags\": [\"text-to-image\"]},"
				+ "{\"id\": \"parakeet_v3\", \"name\": \"parakeet_v3\"}"
				+ "]";
		assertTrue(metadata.updateModels(modelsJson));

		List<ModelMetadata> llmModels = metadata.getModels().stream()
				.filter(LocalModelMetadata::isLlmDisplayModel)
				.toList();
		assertEquals(4, llmModels.size());
		org.junit.Assert.assertFalse(llmModels.stream().anyMatch(m -> "Flux-schnell".equals(m.id())));
		org.junit.Assert.assertFalse(llmModels.stream().anyMatch(m -> "parakeet_v3".equals(m.id())));

		java.util.Map<String, List<String>> placeholders = metadata.getPlaceholdersByModelId();
		assertEquals(List.of("default", "chat", "text"), placeholders.get("hermes-2-pro-llama-3-8b"));
		assertEquals(List.of("coding"), placeholders.get("qwen3.6-35b-a3b"));
		assertEquals(List.of("translate"), placeholders.get("apertus-8b-instruct-2509"));
		assertEquals(List.of("vision"), placeholders.get("gemma-4-e4b-it-mlx"));
	}

	@Test
	public void testHasLlmModelsDistinguishesLlmFromSidecarModels() {
		LocalModelMetadata metadata = new LocalModelMetadata();
		org.junit.Assert.assertFalse(metadata.hasLlmModels());

		String sidecarOnlyJson = "["
				+ "{\"id\": \"Flux-schnell\", \"name\": \"FLUX.1 Schnell\", \"type\": \"image\", \"tags\": [\"text-to-image\"]},"
				+ "{\"id\": \"parakeet_v3\", \"name\": \"parakeet_v3\"}"
				+ "]";
		assertTrue(metadata.updateModels(sidecarOnlyJson));
		org.junit.Assert.assertFalse(metadata.hasLlmModels());
		metadata.setTextToTextAvailable(true);
		org.junit.Assert.assertFalse(metadata.isTextToTextReady());

		String mixedJson = "["
				+ "{\"id\": \"parakeet_v3\", \"name\": \"parakeet_v3\"},"
				+ "{\"id\": \"hermes-2-pro-llama-3-8b\", \"name\": \"Hermes 2\", \"type\": \"text\"}"
				+ "]";
		assertTrue(metadata.updateModels(mixedJson));
		assertTrue(metadata.hasLlmModels());
		metadata.setTextToTextAvailable(false);
		org.junit.Assert.assertFalse(metadata.isTextToTextReady());
		metadata.setTextToTextAvailable(true);
		assertTrue(metadata.isTextToTextReady());

		metadata.clearModels();
		org.junit.Assert.assertFalse(metadata.hasLlmModels());
		org.junit.Assert.assertFalse(metadata.isTextToTextReady());
	}
}
