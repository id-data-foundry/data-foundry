package services.api.ai;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParser.Feature;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Set;

import javax.inject.Inject;
import jakarta.inject.Singleton;
import play.Logger;
import play.libs.F.Tuple;
import services.api.ApiServiceConstants;
import utils.conf.ConfigurationUtils;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

@Singleton
public class LocalModelMetadata {

	private static final Logger.ALogger logger = Logger.of(LocalModelMetadata.class);

	@SuppressWarnings("deprecation")
	private static final ObjectMapper OBJECT_MAPPER = createConfiguredObjectMapper();

	@SuppressWarnings("deprecation")
	private static ObjectMapper createConfiguredObjectMapper() {
		ObjectMapper mapper = new ObjectMapper();
		mapper.configure(Feature.ALLOW_TRAILING_COMMA, true);
		mapper.configure(Feature.ALLOW_SINGLE_QUOTES, true);
		mapper.configure(Feature.ALLOW_UNQUOTED_FIELD_NAMES, true);
		mapper.configure(Feature.ALLOW_COMMENTS, true);
		return mapper;
	}

	// Whitelisted placeholder names for safe, injection-free resolution
	public static final String PLACEHOLDER_DEFAULT = "default";
	public static final String PLACEHOLDER_CHAT = "chat";
	public static final String PLACEHOLDER_TEXT = "text";
	public static final String PLACEHOLDER_CODING = "coding";
	public static final String PLACEHOLDER_CODE = "code";
	public static final String PLACEHOLDER_VISION = "vision";
	public static final String PLACEHOLDER_IMAGE_TO_TEXT = "image-to-text";
	public static final String PLACEHOLDER_TRANSLATE = "translate";
	public static final String PLACEHOLDER_TRANSLATION = "translation";
	public static final String PLACEHOLDER_IMAGE = "image";
	public static final String PLACEHOLDER_TEXT_TO_IMAGE = "text-to-image";
	public static final String PLACEHOLDER_IMAGE_EDIT = "image-edit";
	public static final String PLACEHOLDER_IMAGE_TO_IMAGE = "image-to-image";
	public static final String PLACEHOLDER_IMAGE_VARIATION = "image-variation";
	public static final String PLACEHOLDER_TTS = "tts";
	public static final String PLACEHOLDER_SPEECH = "speech";
	public static final String PLACEHOLDER_TEXT_TO_SPEECH = "text-to-speech";
	public static final String PLACEHOLDER_STT = "stt";
	public static final String PLACEHOLDER_SOUND = "sound";
	public static final String PLACEHOLDER_SPEECH_TO_TEXT = "speech-to-text";
	public static final String PLACEHOLDER_ROBOT = "robot";

	private static final Set<String> WHITELISTED_PLACEHOLDERS = Set.of(
			PLACEHOLDER_DEFAULT,
			PLACEHOLDER_CHAT,
			PLACEHOLDER_TEXT,
			PLACEHOLDER_CODING,
			PLACEHOLDER_CODE,
			PLACEHOLDER_VISION,
			PLACEHOLDER_IMAGE_TO_TEXT,
			PLACEHOLDER_TRANSLATE,
			PLACEHOLDER_TRANSLATION,
			PLACEHOLDER_IMAGE,
			PLACEHOLDER_TEXT_TO_IMAGE,
			PLACEHOLDER_IMAGE_EDIT,
			PLACEHOLDER_IMAGE_TO_IMAGE,
			PLACEHOLDER_IMAGE_VARIATION,
			PLACEHOLDER_TTS,
			PLACEHOLDER_SPEECH,
			PLACEHOLDER_TEXT_TO_SPEECH,
			PLACEHOLDER_STT,
			PLACEHOLDER_SOUND,
			PLACEHOLDER_SPEECH_TO_TEXT,
			PLACEHOLDER_ROBOT
	);

	public static final List<String> LLM_DISPLAY_PLACEHOLDERS = List.of(
			PLACEHOLDER_DEFAULT,
			PLACEHOLDER_CHAT,
			PLACEHOLDER_TEXT,
			PLACEHOLDER_CODING,
			PLACEHOLDER_VISION,
			PLACEHOLDER_TRANSLATE
	);

	private final Config configuration;
	private final Map<String, String> configuredPlaceholders = new ConcurrentHashMap<>();
	private Map<String, ModelMetadata> modelmapper = new ConcurrentHashMap<>();

	@Inject
	public LocalModelMetadata(Config configuration) {
		this.configuration = configuration != null ? configuration : ConfigFactory.empty();
		this.loadConfiguredPlaceholders();
	}

	public LocalModelMetadata() {
		this(ConfigFactory.empty());
	}

	private void loadConfiguredPlaceholders() {
		configuredPlaceholders.clear();
		if (configuration == null) {
			return;
		}

		java.util.function.Function<String, String> readCfg = path -> {
			if (configuration.hasPath(path)) {
				try {
					String v = configuration.getString(path);
					return (v != null && !v.trim().isEmpty()) ? v.trim() : null;
				} catch (Exception e) {
					return null;
				}
			}
			return null;
		};

		String defaultModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_DEFAULT);
		if (defaultModel == null) {
			defaultModel = ApiServiceConstants.LOCALAI_MODEL_DEFAULT;
		}
		configuredPlaceholders.put(PLACEHOLDER_DEFAULT, defaultModel);

		String textModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_TEXT);
		if (textModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_TEXT, textModel);
		} else {
			configuredPlaceholders.put(PLACEHOLDER_TEXT, defaultModel);
		}

		String chatModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_CHAT);
		if (chatModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_CHAT, chatModel);
		} else {
			configuredPlaceholders.put(PLACEHOLDER_CHAT, configuredPlaceholders.get(PLACEHOLDER_TEXT));
		}

		String codingModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_CODING);
		if (codingModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_CODING, codingModel);
			configuredPlaceholders.put(PLACEHOLDER_CODE, codingModel);
		} else {
			configuredPlaceholders.put(PLACEHOLDER_CODING, defaultModel);
			configuredPlaceholders.put(PLACEHOLDER_CODE, defaultModel);
		}

		String translateModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_TRANSLATE);
		if (translateModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_TRANSLATE, translateModel);
			configuredPlaceholders.put(PLACEHOLDER_TRANSLATION, translateModel);
		} else {
			configuredPlaceholders.put(PLACEHOLDER_TRANSLATE, defaultModel);
			configuredPlaceholders.put(PLACEHOLDER_TRANSLATION, defaultModel);
		}

		// Modality-specific placeholders: NO fallback to text/default models!
		String visionModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_VISION);
		if (visionModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_VISION, visionModel);
			configuredPlaceholders.put(PLACEHOLDER_IMAGE_TO_TEXT, visionModel);
		}

		String imageModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_IMAGE);
		if (imageModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_IMAGE, imageModel);
			configuredPlaceholders.put(PLACEHOLDER_TEXT_TO_IMAGE, imageModel);
		}

		String imageEditModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_IMAGE_EDIT);
		if (imageEditModel == null) {
			imageEditModel = imageModel;
		}
		if (imageEditModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_IMAGE_EDIT, imageEditModel);
			configuredPlaceholders.put(PLACEHOLDER_IMAGE_TO_IMAGE, imageEditModel);
			configuredPlaceholders.put(PLACEHOLDER_IMAGE_VARIATION, imageEditModel);
		}

		String sttModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_STT);
		if (sttModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_STT, sttModel);
			configuredPlaceholders.put(PLACEHOLDER_SOUND, sttModel);
			configuredPlaceholders.put(PLACEHOLDER_SPEECH_TO_TEXT, sttModel);
		}

		String ttsModel = readCfg.apply(ConfigurationUtils.DF_AI_MODEL_TTS);
		if (ttsModel != null) {
			configuredPlaceholders.put(PLACEHOLDER_TTS, ttsModel);
			configuredPlaceholders.put(PLACEHOLDER_SPEECH, ttsModel);
			configuredPlaceholders.put(PLACEHOLDER_TEXT_TO_SPEECH, ttsModel);
		}
	}

	// Capability flags
	private boolean textToTextAvailable = false;
	private boolean textToImageAvailable = false;
	private boolean imageToImageAvailable = false;
	private boolean imageEditAvailable = false;
	private boolean speechToTextAvailable = false;
	private boolean speechToTextRealtimeAvailable = false;
	private boolean textToSpeechAvailable = false;

	/**
	 * clear all models
	 */
	public void clearModels() {
		modelmapper = new ConcurrentHashMap<>();
		textToTextAvailable = false;
		textToImageAvailable = false;
		imageToImageAvailable = false;
		imageEditAvailable = false;
		speechToTextAvailable = false;
		speechToTextRealtimeAvailable = false;
		textToSpeechAvailable = false;
		logger.info("Cleared all models.");
	}

	public boolean isTextToTextAvailable() {
		return textToTextAvailable;
	}

	public void setTextToTextAvailable(boolean available) {
		this.textToTextAvailable = available;
	}

	public boolean isTextToImageAvailable() {
		return textToImageAvailable;
	}

	public void setTextToImageAvailable(boolean available) {
		this.textToImageAvailable = available;
	}

	public boolean isImageToImageAvailable() {
		return imageToImageAvailable;
	}

	public void setImageToImageAvailable(boolean available) {
		this.imageToImageAvailable = available;
	}

	public boolean isImageEditAvailable() {
		return imageEditAvailable;
	}

	public void setImageEditAvailable(boolean available) {
		this.imageEditAvailable = available;
	}

	public boolean isSpeechToTextAvailable() {
		return speechToTextAvailable;
	}

	public void setSpeechToTextAvailable(boolean available) {
		this.speechToTextAvailable = available;
	}

	public boolean isSpeechToTextRealtimeAvailable() {
		return speechToTextRealtimeAvailable;
	}

	public void setSpeechToTextRealtimeAvailable(boolean available) {
		this.speechToTextRealtimeAvailable = available;
	}

	public boolean isTextToSpeechAvailable() {
		return textToSpeechAvailable;
	}

	public void setTextToSpeechAvailable(boolean available) {
		this.textToSpeechAvailable = available;
	}

	/**
	 * check if the given name is a recognized placeholder
	 *
	 * @param name
	 * @return true if whitelisted placeholder or null/empty
	 */
	public boolean isPlaceholder(String name) {
		if (name == null || name.trim().isEmpty()) {
			return true;
		}
		return WHITELISTED_PLACEHOLDERS.contains(name.trim().toLowerCase());
	}

	/**
	 * resolve placeholder against configured models using a strict whitelist
	 *
	 * @param placeholder
	 * @return resolved model name or original string if not a recognized placeholder
	 */
	public String resolvePlaceholder(String placeholder) {
		if (placeholder == null || placeholder.trim().isEmpty()) {
			return configuredPlaceholders.getOrDefault(PLACEHOLDER_DEFAULT, ApiServiceConstants.LOCALAI_MODEL_DEFAULT);
		}
		String clean = placeholder.trim().toLowerCase();
		if (!WHITELISTED_PLACEHOLDERS.contains(clean)) {
			// Not a recognized placeholder, return original string untouched
			return placeholder;
		}
		String resolved = configuredPlaceholders.get(clean);
		if (resolved != null && !resolved.isEmpty()) {
			return resolved;
		}
		// If vision/image-to-text placeholder is not explicitly configured in application.conf,
		// attempt to resolve from loaded models marked with "vision" in type or tags (or legacy "🖼️")
		if (PLACEHOLDER_VISION.equals(clean) || PLACEHOLDER_IMAGE_TO_TEXT.equals(clean)) {
			String discoveredVision = findDiscoveredVisionModelId();
			if (discoveredVision != null) {
				return discoveredVision;
			}
		}
		// If whitelisted but no specific model configured (e.g. unconfigured vision/image/stt/tts),
		// do not fall back to an incompatible text model!
		return placeholder;
	}

	private String findDiscoveredVisionModelId() {
		if (modelmapper == null || modelmapper.isEmpty()) {
			return null;
		}
		return modelmapper.values().stream()
				.distinct()
				.filter(m -> {
					if (m == null || m.id() == null) {
						return false;
					}
					if (m.type() != null) {
						String lowerType = m.type().toLowerCase();
						if (lowerType.contains("vision") || m.type().contains("🖼️")) {
							return true;
						}
					}
					if (m.tags() != null) {
						for (String tag : m.tags()) {
							if (tag != null && tag.equalsIgnoreCase("vision")) {
								return true;
							}
						}
					}
					return false;
				})
				.sorted((a, b) -> a.id().compareTo(b.id()))
				.map(ModelMetadata::id)
				.findFirst()
				.orElse(null);
	}

	/**
	 * get unmodifiable map of configured placeholders
	 *
	 * @return
	 */
	public Map<String, String> getConfiguredPlaceholders() {
		return Map.copyOf(configuredPlaceholders);
	}

	/**
	 * map the given model id (from request) to actual model id; this will resolve placeholders
	 * and also resolve models via alias
	 *
	 * @param modelId
	 * @return
	 */
	public String mapModelId(String modelId) {
		if (modelId == null || modelId.trim().isEmpty()) {
			modelId = PLACEHOLDER_DEFAULT;
		}
		String resolved = resolvePlaceholder(modelId);
		ModelMetadata mmd = modelmapper.get(resolved);
		if (mmd == null && resolved.contains("/")) {
			mmd = modelmapper.get(resolved.substring(resolved.indexOf('/') + 1));
		}
		return mmd != null ? mmd.id() : resolved;
	}

	/**
	 * retrieve the shortened model name
	 *
	 * @param modelId
	 * @return
	 */
	public String getModelName(String modelId) {
		ModelMetadata mmd = modelmapper.get(modelId);
		return mmd != null ? mmd.name() : modelId;
	}

	/**
	 * retrieve a sorted list of models as list of modelmetadata instances
	 *
	 * @return
	 */
	public List<ModelMetadata> getModels() {
		return modelmapper.values().stream().distinct().sorted((a, b) -> a.id().compareTo(b.id()))
				.collect(Collectors.toUnmodifiableList());
	}

	/**
	 * get all available models in a map of short key and display model name, sorted ABC by display model name
	 *
	 * @return
	 */
	public List<Tuple<String, String>> getModelNames() {
		return modelmapper.values().stream().distinct().map(e -> new Tuple<>(e.id(), e.name() + " " + e.type()))
				.sorted((a, b) -> a._2.compareToIgnoreCase(b._2)).collect(Collectors.toList());
	}

	/**
	 * Determine whether a model entry represents a text or vision LLM suitable for the /tools/models overview
	 * (excluding dedicated image-generation and STT/TTS sidecar models).
	 */
	public static boolean isLlmDisplayModel(ModelMetadata model) {
		if (model == null || model.id() == null || model.id().trim().isEmpty()) {
			return false;
		}
		String lowerId = model.id().trim().toLowerCase();
		String lowerType = model.type() != null ? model.type().trim().toLowerCase() : "";
		if (!lowerType.isEmpty()) {
			if (lowerType.equals("image") || lowerType.equals("stt") || lowerType.equals("tts")
					|| lowerType.equals("audio")) {
				return false;
			}
			if ((lowerType.contains("audio") || lowerType.contains("speech")) && !lowerType.contains("text")) {
				return false;
			}
		}
		if (model.tags() != null) {
			boolean hasAudioOrImageGenTag = false;
			boolean hasLlmTag = false;
			for (String tag : model.tags()) {
				if (tag == null) {
					continue;
				}
				String lt = tag.trim().toLowerCase();
				if (lt.equals("stt") || lt.equals("tts") || lt.equals("text-to-image")
						|| lt.equals("image-to-image") || lt.equals("inpainting")) {
					hasAudioOrImageGenTag = true;
				} else if (lt.equals("text") || lt.equals("chat") || lt.equals("coding")
						|| lt.equals("reasoning") || lt.equals("vision")) {
					hasLlmTag = true;
				}
			}
			if (hasAudioOrImageGenTag && !hasLlmTag && !lowerType.contains("text")) {
				return false;
			}
		}
		if (lowerType.isEmpty() && (lowerId.startsWith("parakeet") || lowerId.startsWith("whisper")
				|| lowerId.equals("cohere-transcribe") || lowerId.equals("kokoro") || lowerId.equals("robot"))) {
			return false;
		}
		return true;
	}

	/**
	 * Determine whether at least one loaded model is a text or vision LLM (excluding dedicated image/STT/TTS models).
	 */
	public boolean hasLlmModels() {
		return modelmapper.values().stream()
				.distinct()
				.anyMatch(LocalModelMetadata::isLlmDisplayModel);
	}

	/**
	 * Determine whether text-to-text generation is both reachable and backed by at least one loaded LLM model.
	 */
	public boolean isTextToTextReady() {
		return textToTextAvailable && hasLlmModels();
	}

	/**
	 * Compute which generic LLM placeholders (default, chat, text, coding, vision, translate) currently resolve
	 * to each canonical model ID.
	 */
	public Map<String, List<String>> getPlaceholdersByModelId() {
		Map<String, List<String>> result = new java.util.LinkedHashMap<>();
		for (String placeholder : LLM_DISPLAY_PLACEHOLDERS) {
			String resolvedId = mapModelId(placeholder);
			if (resolvedId != null && !resolvedId.isEmpty() && !placeholder.equalsIgnoreCase(resolvedId)) {
				result.computeIfAbsent(resolvedId, k -> new java.util.ArrayList<>()).add(placeholder);
			}
		}
		return result;
	}

	/**
	 * update model mapper from JSON
	 *
	 * @param modelJson
	 */
	public boolean updateModels(String modelJson) {
		// parse and check if it's an array
		if (modelJson == null || modelJson.trim().isEmpty()) {
			logger.warn("⚠️ Model update failed, JSON empty. Clearing models.");
			clearModels();
			return false;
		}

		List<ModelMetadata> models = json2ModelList(modelJson);
		if (models.isEmpty()) {
			logger.warn("⚠️ No models found in JSON. Clearing models.");
			clearModels();
			return false;
		}

		// then extract model meta data into a new map
		Map<String, ModelMetadata> newModelMapper = new ConcurrentHashMap<>();
		models.stream().forEach(m -> {
			// first model
			{
				String key = m.id();
				newModelMapper.put(key, m);
			}
			// then alias
			{
				if (m.alias() != null) {
					m.alias().stream().forEach(key -> {
						newModelMapper.put(key, m);
					});
				}
			}
		});

		// Atomically replace the map
		this.modelmapper = newModelMapper;
//		logger.info("Successfully synced 🧪" + models.size() + " models.");
		return true;
	}

	/**
	 * merge additional models from a sidecar service (e.g. dedicated images or STT service)
	 * into the existing model mapper without clearing existing models.
	 *
	 * @param modelJson
	 * @return true if at least one model was merged
	 */
	public boolean mergeModels(String modelJson) {
		if (modelJson == null || modelJson.trim().isEmpty()) {
			return false;
		}
		List<ModelMetadata> models = json2ModelList(modelJson);
		if (models.isEmpty()) {
			return false;
		}
		models.forEach(m -> {
			this.modelmapper.put(m.id(), m);
			if (m.alias() != null) {
				m.alias().forEach(aliasKey -> this.modelmapper.put(aliasKey, m));
			}
		});
		return true;
	}

	/**
	 * merge additional /v1/models JSON payloads into a primary /v1/models JSON payload
	 * so platform calls to GET /v1/models include sidecar models alongside base models.
	 *
	 * @param primaryJson
	 * @param additionalJsons
	 * @return merged JSON string
	 */
	public String mergeModelJsonResponses(String primaryJson, List<String> additionalJsons) {
		if (primaryJson == null || primaryJson.trim().isEmpty() || additionalJsons == null || additionalJsons.isEmpty()) {
			return primaryJson;
		}
		List<ModelMetadata> extraModels = new java.util.ArrayList<>();
		for (String sidecarJson : additionalJsons) {
			if (sidecarJson != null && !sidecarJson.trim().isEmpty()) {
				extraModels.addAll(json2ModelList(sidecarJson));
			}
		}
		if (extraModels.isEmpty()) {
			return primaryJson;
		}

		final ObjectMapper objectMapper = OBJECT_MAPPER;
		try {
			com.fasterxml.jackson.databind.JsonNode rootNode = objectMapper.readTree(primaryJson);
			java.util.Set<String> existingIds = new java.util.HashSet<>();

			if (rootNode.isObject() && rootNode.has("data") && rootNode.get("data").isArray()) {
				com.fasterxml.jackson.databind.node.ArrayNode dataArray = (com.fasterxml.jackson.databind.node.ArrayNode) rootNode
						.get("data");
				for (com.fasterxml.jackson.databind.JsonNode item : dataArray) {
					if (item.has("id")) {
						existingIds.add(item.get("id").asText());
					} else if (item.has("model_name")) {
						existingIds.add(item.get("model_name").asText());
					}
				}
				for (ModelMetadata m : extraModels) {
					if (m.id() != null && !existingIds.contains(m.id())) {
						com.fasterxml.jackson.databind.node.ObjectNode node = objectMapper.valueToTree(m);
						node.put("object", "model");
						dataArray.add(node);
						existingIds.add(m.id());
					}
				}
				return objectMapper.writeValueAsString(rootNode);
			} else if (rootNode.isArray()) {
				com.fasterxml.jackson.databind.node.ArrayNode rootArray = (com.fasterxml.jackson.databind.node.ArrayNode) rootNode;
				for (com.fasterxml.jackson.databind.JsonNode item : rootArray) {
					if (item.has("id")) {
						existingIds.add(item.get("id").asText());
					}
				}
				for (ModelMetadata m : extraModels) {
					if (m.id() != null && !existingIds.contains(m.id())) {
						rootArray.add(objectMapper.valueToTree(m));
						existingIds.add(m.id());
					}
				}
				return objectMapper.writeValueAsString(rootArray);
			}
		} catch (Exception e) {
			logger.warn("Could not merge sidecar model JSON into primary response: " + e.getMessage());
		}
		return primaryJson;
	}

	/**
	 * convert JSON String to list of ModelMetaData objects
	 * 
	 * @param modelJson
	 * @return
	 */
	private List<ModelMetadata> json2ModelList(String modelJson) {
		final ObjectMapper objectMapper = OBJECT_MAPPER;

		try {
			com.fasterxml.jackson.databind.JsonNode rootNode = objectMapper.readTree(modelJson);
			if (rootNode.isArray()) {
				if (rootNode.size() > 0 && rootNode.get(0).isTextual()) {
					// Simple string array format (e.g., ["parakeet_v3", "whisper-large"])
					java.util.ArrayList<ModelMetadata> simpleList = new java.util.ArrayList<>();
					for (com.fasterxml.jackson.databind.JsonNode item : rootNode) {
						String id = item.asText();
						if (id != null && !id.isEmpty()) {
							simpleList.add(new ModelMetadata(id, id, null, null, null, null, null, null));
						}
					}
					return simpleList;
				}
				// Existing format: JSON Array of ModelMetadata objects
				return objectMapper.readValue(modelJson, new TypeReference<List<ModelMetadata>>() {
				});
			} else if (rootNode.isObject()) {
				// LiteLLM / OpenAI format: JSON Object with a "data" array
				com.fasterxml.jackson.databind.JsonNode dataNode = rootNode.get("data");
				if (dataNode != null && dataNode.isArray()) {
					java.util.ArrayList<ModelMetadata> list = new java.util.ArrayList<>();
					for (com.fasterxml.jackson.databind.JsonNode item : dataNode) {
						String id = null;
						String name = null;
						String type = null;
						String description = null;
						String link = null;
						String comment = null;
						List<String> tags = null;
						List<String> alias = null;

						if (item.has("id")) {
							id = item.get("id").asText();
							name = item.has("name") ? item.get("name").asText() : id;
							type = item.has("type") ? item.get("type").asText() : null;
							description = item.has("description") ? item.get("description").asText() : null;
							link = item.has("link") ? item.get("link").asText() : null;
							comment = item.has("comment") ? item.get("comment").asText() : null;
							if (item.has("tags") && item.get("tags").isArray()) {
								tags = objectMapper.convertValue(item.get("tags"), new TypeReference<List<String>>() {
								});
							}
							if (item.has("alias") && item.get("alias").isArray()) {
								alias = objectMapper.convertValue(item.get("alias"), new TypeReference<List<String>>() {
								});
							}
						} else if (item.has("model_name")) {
							// LiteLLM model/info format
							id = item.get("model_name").asText();
							name = id;

							java.util.ArrayList<String> aliasList = new java.util.ArrayList<>();
							if (item.has("model_info")) {
								com.fasterxml.jackson.databind.JsonNode info = item.get("model_info");
								if (info.has("id")) {
									String infoId = info.get("id").asText();
									if (!infoId.equals(id)) {
										aliasList.add(infoId);
									}
								}
								if (info.has("name")) {
									name = info.get("name").asText();
								} else if (info.has("model_name")) {
									name = info.get("model_name").asText();
								}
								if (info.has("type")) {
									type = info.get("type").asText();
								}
								if (info.has("description")) {
									description = info.get("description").asText();
								}
								if (info.has("link")) {
									link = info.get("link").asText();
								}
								if (info.has("comment")) {
									comment = info.get("comment").asText();
								}
								if (info.has("tags") && info.get("tags").isArray()) {
									tags = objectMapper.convertValue(info.get("tags"),
											new TypeReference<List<String>>() {
											});
								}
								if (info.has("alias") && info.get("alias").isArray()) {
									List<String> jsonAliases = objectMapper.convertValue(info.get("alias"),
											new TypeReference<List<String>>() {
											});
									aliasList.addAll(jsonAliases);
								}
							}
							if (!aliasList.isEmpty()) {
								alias = aliasList;
							}
						}

						if (id != null) {
							list.add(new ModelMetadata(id, name, type, description, link, comment, tags, alias));
						}
					}
					return list;
				}
			}
		} catch (Exception e) {
			logger.error("❌ Model update failed, JSON invalid: " + e.getMessage());
		}
		return List.of();
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	@JsonIgnoreProperties(ignoreUnknown = true)
	@JsonInclude(JsonInclude.Include.NON_NULL)
	public record ModelMetadata( //
			String id, //
			String name, //
			String type, //
			String description, //
			String link, //
			String comment, //
			List<String> tags, //
			List<String> alias //
	) {

		/**
		 * compute a hash value for the entire record, so we can compare
		 * 
		 * @return
		 */
		public final int hashValue() {
			String tagsStr = (tags == null) ? "" : tags.stream().collect(Collectors.joining("-"));
			String aliasStr = (alias == null) ? "" : alias.stream().collect(Collectors.joining("-"));
			String stringRepresentation = id + name + type + description + link + comment + tagsStr + aliasStr;
			return stringRepresentation.hashCode();
		}

	}

}
