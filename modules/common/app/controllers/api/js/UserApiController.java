package controllers.api.js;

import com.google.inject.Inject;

import controllers.DatasetsController;
import controllers.swagger.AbstractApiController;
import datasets.DatasetConnector;
import play.cache.SyncCacheApi;
import play.data.FormFactory;
import play.libs.Json;
import play.mvc.Http.Request;
import play.mvc.Result;
import utils.auth.TokenResolverUtil;

/**
 * Legacy per-user JS API (/api/v1/:id/user.js).
 *
 * @deprecated Retired (410 Gone): session-based JS APIs cannot authenticate safely from sandboxed or proxied
 *             Files-dataset web pages. Use Dataset api_token APIs (/api/v1/datasets/...) or the stateless Participant
 *             JS API (/api/v1/participation.js) instead.
 */
@Deprecated
public class UserApiController extends AbstractApiController {

	private static final play.Logger.ALogger logger = play.Logger.of(UserApiController.class);
	private static final String RETIRED_UPLOAD_MSG = "User JS API is retired (410 Gone). Use POST /api/v1/datasets/files/:id with an api_token header instead.";
	private static final String RETIRED_PROFILE_MSG = "User JS API is retired (410 Gone). Use Dataset api_token APIs (/api/v1/datasets/...) or the Participant API instead.";

	@Inject
	public UserApiController(DatasetsController datasetsController, FormFactory formFactory,
			TokenResolverUtil tokenResolverUtil, DatasetConnector datasetConnector, SyncCacheApi cache) {
		super(formFactory, datasetConnector, tokenResolverUtil);
	}

	private static String safeLogPath(Request request) {
		if (request == null || request.path() == null) {
			return "";
		}
		return request.path().replaceAll("[\\r\\n\\t]", "_");
	}

	public Result jsAPI(Request request, long projectId) {
		logger.warn("Retired User JS API requested: projectId={}, path={}", projectId, safeLogPath(request));
		String msg = "console.error('[DataFoundry] /api/v1/" + projectId
				+ "/user.js is retired (410 Gone). Hosted Files datasets cannot use session-based user APIs; "
				+ "use Dataset api_token endpoints (/api/v1/datasets/files/:id) or the Participant API (/api/v1/participation.js) instead.');";
		return status(GONE, msg)
				.as(TEXT_JAVASCRIPT)
				.withHeader("Cache-Control", "no-store, private")
				.withHeader("X-Content-Type-Options", "nosniff");
	}

	public Result setItem(Request request, long id, String token) {
		logger.warn("Retired User JS API profile write attempted: projectId={}", id);
		return status(GONE, Json.newObject().put("error", RETIRED_PROFILE_MSG))
				.as("application/json")
				.withHeader("Cache-Control", "no-store, private")
				.withHeader("X-Content-Type-Options", "nosniff");
	}

	public Result uploadFile(Request request, long id, String token) {
		logger.warn("Retired User JS API upload attempted: projectId={}", id);
		return status(GONE, Json.newObject().put("error", RETIRED_UPLOAD_MSG))
				.as("application/json")
				.withHeader("Cache-Control", "no-store, private")
				.withHeader("X-Content-Type-Options", "nosniff");
	}
}
