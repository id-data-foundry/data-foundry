package services.api.ai;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;

import datasets.DatasetConnector;
import play.Logger;
import services.api.GenericApiService;
import services.api.remoting.RemoteApiRequest;
import utils.admin.AdminUtils;
import utils.auth.TokenResolverUtil;
import utils.conf.ConfigurationUtils;

public class AbstractAIApiService extends GenericApiService {

	protected final String localAIAPIKey;
	protected final String aiBaseUrl;
	protected final int defaultMaxTokens;

	protected final LocalModelMetadata localModelMetadata;

	private static final Logger.ALogger logger = Logger.of(UnmanagedAIApiService.class);

	protected AbstractAIApiService(Config configuration, AdminUtils adminUtils, DatasetConnector datasetConnector,
			TokenResolverUtil tokenResolver, LocalModelMetadata lmmd) {
		super(configuration, adminUtils, datasetConnector, tokenResolver);

		// retrieve DF AI host from configuration
		String tempAIBaseUrl;
		if (configuration.hasPath(ConfigurationUtils.DF_AI_BASEURL)) {
			tempAIBaseUrl = configuration.getString(ConfigurationUtils.DF_AI_BASEURL);
		} else {
			tempAIBaseUrl = "";
		}

		// retrieve the DF AI API key from configuration
		if (configuration.hasPath(ConfigurationUtils.DF_AI_API_KEY)) {
			localAIAPIKey = configuration.getString(ConfigurationUtils.DF_AI_API_KEY);
		} else {
			localAIAPIKey = "";
		}

		// retrieve default max tokens from configuration (default: 4096)
		if (configuration.hasPath(ConfigurationUtils.DF_AI_DEFAULT_MAX_TOKENS)) {
			defaultMaxTokens = configuration.getInt(ConfigurationUtils.DF_AI_DEFAULT_MAX_TOKENS);
		} else {
			defaultMaxTokens = 4096;
		}

		if (tempAIBaseUrl.isEmpty()) {
			// empty, then stop
			aiBaseUrl = tempAIBaseUrl;
		} else {
			if (!tempAIBaseUrl.startsWith("http")) {
				// add protocol, if not given; default is HTTPS
				tempAIBaseUrl = "https://" + tempAIBaseUrl;
			}

			// remove trailing slash, if given
			if (tempAIBaseUrl.endsWith("/")) {
				tempAIBaseUrl = tempAIBaseUrl.substring(0, tempAIBaseUrl.length() - 1);
			}

			aiBaseUrl = tempAIBaseUrl;
		}

		localModelMetadata = lmmd;
	}

	/**
	 * parse the request JSON and check for important properties; this method has side-effects
	 * 
	 * @param request
	 */
	protected void preProcessRequest(RemoteApiRequest request) {
		ObjectNode json = request.getParams();

		// check and map requested model
		String requestedModel = json.has(REQUEST_MODEL) ? json.get(REQUEST_MODEL).asText("") : "";
		if (request.getType().equals(REQUEST_TASK_IMAGE_GENERATION)
				&& (requestedModel.isEmpty() || requestedModel.equalsIgnoreCase(LocalModelMetadata.PLACEHOLDER_DEFAULT))) {
			String mappedModelId = this.localModelMetadata.mapModelId(LocalModelMetadata.PLACEHOLDER_IMAGE);
			json.put(REQUEST_MODEL, mappedModelId);
			request.setModel(mappedModelId);
			logger.info("Default image model mapped: -> " + mappedModelId);
		} else if (request.getType().equals(REQUEST_TASK_SPEECH_GENERATION)
				&& (requestedModel.isEmpty() || requestedModel.equalsIgnoreCase(LocalModelMetadata.PLACEHOLDER_DEFAULT))) {
			String mappedModelId = this.localModelMetadata.mapModelId(LocalModelMetadata.PLACEHOLDER_TTS);
			json.put(REQUEST_MODEL, mappedModelId);
			request.setModel(mappedModelId);
			logger.info("Default speech model mapped: -> " + mappedModelId);
		} else if (json.has(REQUEST_MODEL)) {
			// map the model and replace it in the request json
			String mappedModelId = this.localModelMetadata.mapModelId(requestedModel);
			json.put(REQUEST_MODEL, mappedModelId);
			request.setModel(mappedModelId);

			// log if a mapping took place
			if (!requestedModel.equals(mappedModelId)) {
				logger.info("Model mapped: " + requestedModel + " -> " + mappedModelId);
			}
		} else if (request.isChatCompletionRequest()) {
			String mappedModelId = this.localModelMetadata.mapModelId(LocalModelMetadata.PLACEHOLDER_DEFAULT);
			json.put(REQUEST_MODEL, mappedModelId);
			request.setModel(mappedModelId);
			logger.info("Default model mapped: -> " + mappedModelId);
		}

		// set default max_tokens if neither max_tokens nor max_completion_tokens is specified
		if (!json.has(REQUEST_MAX_TOKENS) && !json.has("max_completion_tokens")) {
			if (defaultMaxTokens > 0) {
				json.put(REQUEST_MAX_TOKENS, defaultMaxTokens);
			}
		}

		// remove internal parameters not supported by upstream OpenAI-compatible backends
		json.remove(REQUEST_API_TOKEN);
		json.remove(REQUEST_TASK);
		json.remove(REQUEST_SERVER);

		// Strip participant 'name' from messages (except legacy 'function' role) as strict
		// OpenAI-compatible chat templates (e.g. NInfer) reject message names with HTTP 400
		if (json.has(REQUEST_MESSAGES) && json.get(REQUEST_MESSAGES).isArray()) {
			json.get(REQUEST_MESSAGES).forEach(msgNode -> {
				if (msgNode.isObject()) {
					com.fasterxml.jackson.databind.node.ObjectNode msgObj = (com.fasterxml.jackson.databind.node.ObjectNode) msgNode;
					String role = msgObj.path("role").asText("");
					if (!"function".equals(role)) {
						msgObj.remove("name");
					}
				}
			});
		}
	}

	public String getAiBaseUrl() {
		return aiBaseUrl;
	}

	public String getLocalAIAPIKey() {
		return localAIAPIKey;
	}

	public int getDefaultMaxTokens() {
		return defaultMaxTokens;
	}
}
