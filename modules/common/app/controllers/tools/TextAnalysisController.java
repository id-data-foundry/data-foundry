package controllers.tools;

import java.util.List;
import java.util.stream.Collectors;

import com.typesafe.config.Config;

import controllers.AbstractAsyncController;
import controllers.auth.UserAuth;
import jakarta.inject.Inject;
import play.filters.csrf.AddCSRFToken;
import play.mvc.Http.Request;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import services.api.ai.LocalModelMetadata;
import services.api.ai.LocalModelMetadata.ModelMetadata;
import services.api.ai.UnmanagedAIApiService;
import utils.conf.ConfigurationUtils;

@Authenticated(UserAuth.class)
public class TextAnalysisController extends AbstractAsyncController {

	private final UnmanagedAIApiService aiService;
	private final String AI_SERVICE_BASE_URL;
	private final String TEXT_MODEL;

	@Inject
	public TextAnalysisController(Config config, UnmanagedAIApiService aiService) {
		this.aiService = aiService;

		// base URL for AI services
		if (ConfigurationUtils.checkConfiguration(config, ConfigurationUtils.DF_BASEURL)) {
			AI_SERVICE_BASE_URL = config.getString(ConfigurationUtils.DF_BASEURL);
		} else {
			AI_SERVICE_BASE_URL = "";
		}

		// text analysis model
		if (config.hasPath(ConfigurationUtils.DF_AI_MODEL_TEXT)
				&& !config.getString(ConfigurationUtils.DF_AI_MODEL_TEXT).isEmpty()) {
			TEXT_MODEL = config.getString(ConfigurationUtils.DF_AI_MODEL_TEXT);
		} else if (config.hasPath(ConfigurationUtils.DF_AI_MODEL_DEFAULT)
				&& !config.getString(ConfigurationUtils.DF_AI_MODEL_DEFAULT).isEmpty()) {
			TEXT_MODEL = config.getString(ConfigurationUtils.DF_AI_MODEL_DEFAULT);
		} else {
			TEXT_MODEL = "text";
		}
	}

	@AddCSRFToken
	public Result index(Request request) {
		String documentationAPIKey = aiService.getInternalDocumentationAPIKey();
		String resolvedTextModel = aiService.resolveModel(TEXT_MODEL, LocalModelMetadata.PLACEHOLDER_TEXT);
		List<ModelMetadata> llmModels = aiService.getModels().stream()
				.filter(LocalModelMetadata::isLlmDisplayModel)
				.collect(Collectors.toList());
		return ok(views.html.tools.textanalysis.index.render(AI_SERVICE_BASE_URL, documentationAPIKey,
				csrfToken(request), resolvedTextModel, llmModels));
	}
}
