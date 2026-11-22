package controllers.api.js;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.google.inject.Inject;

import controllers.DatasetsController;
import controllers.swagger.AbstractApiController;
import datasets.DatasetConnector;
import play.Logger;
import play.data.FormFactory;
import play.libs.Json;
import play.mvc.Http.Request;
import play.mvc.Result;
import utils.auth.TokenResolverUtil;

/**
 * Legacy researcher JS API (/api/v1/researcher.js).
 *
 * @deprecated Retired (410 Gone): session-based JS APIs cannot authenticate safely from sandboxed or proxied
 *             Files-dataset web pages. Use the v2 API (/api/v2/...) with X-API-Token in server-side scripts or
 *             Dataset api_token / public download endpoints instead.
 */
@Deprecated
public class ResearcherApiController extends AbstractApiController {

	private static final Logger.ALogger logger = Logger.of(ResearcherApiController.class);

	@Inject
	public ResearcherApiController(DatasetsController datasetsController, FormFactory formFactory,
			TokenResolverUtil tokenResolverUtil, DatasetConnector datasetConnector) {
		super(formFactory, datasetConnector, tokenResolverUtil);
	}

	private static String safeLogPath(Request request) {
		if (request == null || request.path() == null) {
			return "";
		}
		return request.path().replaceAll("[\\r\\n\\t]", "_");
	}

	public Result jsAPI(Request request) {
		logger.warn("Retired Researcher JS API requested: path={}", safeLogPath(request));
		String msg = "console.error('[DataFoundry] /api/v1/researcher.js is retired (410 Gone). "
				+ "Hosted Files datasets cannot use session-based researcher APIs; use /api/v2/datasets/download/... (server-side with X-API-Token) or public dataset download tokens instead.');";
		return status(GONE, msg)
				.as(TEXT_JAVASCRIPT)
				.withHeader("Cache-Control", "no-store, private")
				.withHeader("X-Content-Type-Options", "nosniff");
	}

	public CompletionStage<Result> getDataCSV(Request request, long id, String filterId, long limit, long start,
			long end) {
		logger.warn("Retired Researcher JS API CSV export attempted: datasetId={}", id);
		return CompletableFuture.completedFuture(
				status(GONE, "Researcher JS API is retired (410 Gone). Use /api/v2/datasets/download/" + id
						+ ".csv with X-API-Token instead.")
						.as("text/plain; charset=utf-8")
						.withHeader("Cache-Control", "no-store, private")
						.withHeader("X-Content-Type-Options", "nosniff"));
	}

	public CompletionStage<Result> getDataJson(Request request, long id, String filterId, long limit, long start,
			long end) {
		logger.warn("Retired Researcher JS API JSON export attempted: datasetId={}", id);
		return CompletableFuture.completedFuture(
				status(GONE, Json.newObject().put("error",
						"Researcher JS API is retired (410 Gone). Use /api/v2/datasets/download/" + id
								+ ".json with X-API-Token instead."))
						.as("application/json")
						.withHeader("Cache-Control", "no-store, private")
						.withHeader("X-Content-Type-Options", "nosniff"));
	}
}
