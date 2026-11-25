package controllers.api.js;

import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.inject.Inject;

import controllers.DatasetsController;
import controllers.ParticipationController;
import controllers.auth.ParticipantAuth;
import controllers.swagger.AbstractApiController;
import controllers.swagger.ParticipantApiController;
import datasets.DatasetConnector;
import models.Dataset;
import models.DatasetType;
import models.LabNotesEntry;
import models.LabNotesEntry.LabNotesEntryType;
import models.Project;
import models.ds.DiaryDS;
import models.ds.EntityDS;
import models.ds.MediaDS;
import models.ds.TimeseriesDS;
import models.sr.Cluster;
import models.sr.Device;
import models.sr.Participant;
import models.sr.Wearable;
import play.Logger;
import play.data.FormFactory;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.mvc.Http;
import play.mvc.Http.MultipartFormData.FilePart;
import play.mvc.Http.Request;
import play.mvc.Result;
import utils.DataUtils;
import utils.DatasetUtils;
import utils.auth.TokenResolverUtil;
import utils.validators.FileTypeUtils;

public class ParticipationApiController extends AbstractApiController {

	public static final String PARTICIPANT_TOKEN_HEADER = "X-Participant-Token";
	private static final java.util.regex.Pattern SAFE_HOST_PATTERN = java.util.regex.Pattern
			.compile("^[a-zA-Z0-9.-]+(:[0-9]{1,5})?$");

	final DatasetsController datasetsController;
	final TokenResolverUtil tokenResolverUtil;
	final DatasetConnector datasetConnector;

	private static final Logger.ALogger logger = Logger.of(ParticipantApiController.class);

	private record AuthorizedParticipant(Participant participant, String token, boolean fromCookie) {
	}

	@Inject
	public ParticipationApiController(DatasetsController datasetsController, FormFactory formFactory,
			TokenResolverUtil tokenResolverUtil, DatasetConnector datasetConnector) {
		super(formFactory, datasetConnector, tokenResolverUtil);

		this.datasetsController = datasetsController;
		this.tokenResolverUtil = tokenResolverUtil;
		this.datasetConnector = datasetConnector;
	}

	private Optional<AuthorizedParticipant> resolveAuthorizedParticipant(Request request, String explicitToken) {
		boolean fromCookie = false;
		String token = explicitToken != null ? explicitToken.trim() : "";
		if (token.isEmpty() && request != null) {
			token = request.header(PARTICIPANT_TOKEN_HEADER).orElse("").trim();
		}
		if (token.isEmpty() && request != null) {
			String authHeader = request.header("Authorization").orElse("").trim();
			if (authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
				token = authHeader.substring(7).trim();
			}
		}
		if (token.isEmpty() && request != null) {
			if (!controllers.auth.UserAuth.isValidRequestContext(request)) {
				return Optional.empty();
			}
			token = session(request, ParticipantAuth.PARTICIPANT_ID);
			fromCookie = true;
		}
		if (token == null || token.isEmpty()) {
			return Optional.empty();
		}

		long participantId = tokenResolverUtil.getParticipantIdFromParticipationToken(token);
		if (participantId <= 0) {
			return Optional.empty();
		}

		Participant participant = Participant.find.byId(participantId);
		if (participant == null || participant.getProject() == null || participant.declined()) {
			return Optional.empty();
		}

		long projectId = tokenResolverUtil.getProjectIdFromParticipationToken(token);
		if (projectId != participant.getProject().getId()) {
			return Optional.empty();
		}

		if (!tokenResolverUtil.isValidParticipationToken(token, participant)) {
			return Optional.empty();
		}

		return Optional.of(new AuthorizedParticipant(participant, token, fromCookie));
	}

	private static boolean isLocalhostUrl(String url) {
		try {
			java.net.URI uri = java.net.URI.create(url);
			String h = uri.getHost();
			return h == null || "localhost".equalsIgnoreCase(h) || "127.0.0.1".equals(h);
		} catch (Exception e) {
			return false;
		}
	}

	private static boolean isWebProxyHost(String hostHeader) {
		String proxyBase = utils.conf.ConfigurationUtils.getWebProxyBaseUrl();
		if (proxyBase == null || proxyBase.isEmpty()) {
			return false;
		}
		try {
			java.net.URI uri = java.net.URI.create(proxyBase);
			String proxyHost = uri.getHost();
			if (proxyHost == null || proxyHost.isEmpty()) {
				return false;
			}
			String hostOnly = hostHeader.replaceFirst(":\\d+$", "");
			return proxyHost.equalsIgnoreCase(hostOnly);
		} catch (Exception e) {
			return false;
		}
	}

	private String resolveServerBaseUrl(Request request) {
		String configuredBase = "";
		com.typesafe.config.Config cfg = utils.conf.ConfigurationUtils.getGlobalConfig();
		if (cfg != null && cfg.hasPath(utils.conf.ConfigurationUtils.DF_BASEURL)) {
			String base = cfg.getString(utils.conf.ConfigurationUtils.DF_BASEURL);
			if (base != null && !base.trim().isEmpty()) {
				configuredBase = base.trim().replaceAll("/+$", "");
			}
		}

		if (!configuredBase.isEmpty() && !isLocalhostUrl(configuredBase)) {
			return configuredBase;
		}

		if (request != null) {
			String host = request.host();
			if (host != null) {
				String trimmedHost = host.trim();
				if (!trimmedHost.isEmpty()
						&& SAFE_HOST_PATTERN.matcher(trimmedHost).matches()
						&& !isWebProxyHost(trimmedHost)) {
					boolean isHttps = request.secure()
							|| "https".equalsIgnoreCase(request.header("X-Forwarded-Proto").orElse(""));
					return (isHttps ? "https://" : "http://") + trimmedHost;
				}
			}
		}
		return configuredBase;
	}

	private List<Device> ensureParticipantWebDevice(Request request, Participant participant) {
		List<Device> devices = participant.getClusterDevices();
		if (!devices.isEmpty()) {
			return devices;
		}

		final String deviceName;
		final String location;
		Dataset wds = participant.getProject().getParticipantStudyDataset();
		if (wds.getId() < 0) {
			deviceName = participant.getName() + " PSP";
			location = "";
		} else {
			deviceName = participant.getName() + " PSP " + wds.getName();
			location = controllers.routes.DatasetsController.web(wds.getId(), "").absoluteURL(request, true);
		}

		Device device = new Device();
		device.create();
		device.setName(deviceName);
		device.setCategory("web");
		device.setSubtype("");
		device.setIpAddress("");
		device.setLocation(location);
		device.setConfiguration("");
		device.setProject(participant.getProject());
		device.setPublicParameter1(participant.getPublicParameter1());
		device.setPublicParameter2(participant.getPublicParameter2());
		device.setPublicParameter3(participant.getPublicParameter3());
		device.save();
		devices.add(device);

		Cluster cluster = new Cluster(participant.getName() + "-" + deviceName);
		cluster.create();
		participant.getProject().getClusters().add(cluster);
		participant.getProject().update();

		cluster.add(participant);
		cluster.add(device);
		return devices;
	}

	private String renderParticipantJs(Participant participant, String token, boolean fromCookie, long projectId,
			Request request) {
		String serverBaseUrl = resolveServerBaseUrl(request);
		String embeddedToken = (!fromCookie && token != null) ? token : "";
		return views.html.elements.api.participantJSAPI
				.render(participant, embeddedToken, serverBaseUrl, fromCookie, projectId, request)
				.toString()
				.replace("</script>", "");
	}

	public CompletionStage<Result> jsAPI(Request request, String token) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, token);
			if (authOpt.isEmpty()) {
				return ok(renderParticipantJs(null, "", false, -1L, request))
						.as(TEXT_JAVASCRIPT)
						.withHeader("Cache-Control", "no-store, private");
			}

			AuthorizedParticipant auth = authOpt.get();
			ensureParticipantWebDevice(request, auth.participant());
			return ok(renderParticipantJs(auth.participant(), auth.token(), auth.fromCookie(), -1L, request))
					.as(TEXT_JAVASCRIPT)
					.withHeader("Cache-Control", "no-store, private");
		}, dbExecutor());
	}

	public CompletionStage<Result> anonymousJSAPI(Request request, long projectId, String token) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> existing = resolveAuthorizedParticipant(request, token);
			if (existing.isPresent()
					&& existing.get().participant().getProject().getId().equals(projectId)) {
				AuthorizedParticipant auth = existing.get();
				ensureParticipantWebDevice(request, auth.participant());
				return ok(renderParticipantJs(auth.participant(), auth.token(), auth.fromCookie(), projectId, request))
						.as(TEXT_JAVASCRIPT)
						.withHeader("Cache-Control", "no-store, private");
			}

			Project project = Project.find.byId(projectId);
			if (project != null && project.isSignupOpen()) {
				Participant part = Participant.createInstance("-", "-",
						"Anonymous_sign-up_" + System.currentTimeMillis(), project);

				project.getParticipants().add(part);
				project.update();
				part.refresh();

				String participantToken = tokenResolverUtil.getParticipationToken(part);
				ensureParticipantWebDevice(request, part);

				Result res = ok(renderParticipantJs(part, participantToken, false, projectId, request))
						.as(TEXT_JAVASCRIPT)
						.withHeader("Cache-Control", "no-store, private");
				if (request != null && request.session().data().isEmpty()
						&& controllers.auth.UserAuth.isValidRequestContext(request)) {
					res = res.addingToSession(request, ParticipantAuth.PARTICIPANT_ID, participantToken);
				}
				return res;
			}

			return ok(renderParticipantJs(null, "", false, projectId, request))
					.as(TEXT_JAVASCRIPT)
					.withHeader("Cache-Control", "no-store, private");
		}, dbExecutor());
	}

	public CompletionStage<Result> sessionInfo(Request request) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound(Json.newObject().put("error", "Invalid token"))
						.as("application/json")
						.withHeader("Cache-Control", "no-store, private");
			}

			Participant participant = authOpt.get().participant();
			ensureParticipantWebDevice(request, participant);
			Project project = participant.getProject();

			ObjectNode res = Json.newObject();
			res.put("id", participant.getId());
			res.put("projectId", project.getId());
			res.put("canAddDiaryEntry", project.getDiaryDataset().getId() > -1);
			res.put("canLogData", project.getIoTDataset().getId() > -1);
			res.put("canUploadImage", project.getMediaDataset().getId() > -1);
			return ok(res).as("application/json").withHeader("Cache-Control", "no-store, private");
		}, dbExecutor());
	}

	private Dataset resolveEntityDataset(Participant participant, String idStr) {
		long id = DataUtils.parseLong(idStr, -1L);
		if (id == -1L) {
			return participant.getProject().getEntityDataset();
		}
		return participant.getProject().getDatasets().stream()
				.filter(d -> d.getId() == id && d.getDsType() == DatasetType.ENTITY)
				.findFirst()
				.orElse(Dataset.EMPTY_DATASET);
	}

	private Cluster resolveParticipantCluster(Participant participant) {
		Optional<Cluster> clusterOpt = participant.getCluster();
		if (clusterOpt.isPresent()) {
			return clusterOpt.get();
		}
		Cluster cluster = new Cluster(participant.getSlug());
		cluster.setId(-1L);
		cluster.getParticipants().add(participant);
		for (Device d : participant.getClusterDevices()) {
			cluster.getDevices().add(d);
		}
		for (Wearable w : participant.getClusterWearables()) {
			cluster.getWearables().add(w);
		}
		return cluster;
	}

	public CompletionStage<Result> diaryEntry(Request request) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();

			Dataset ds = participant.getProject().getDiaryDataset();
			if (ds == Dataset.EMPTY_DATASET) {
				return notFound("Dataset not found");
			}

			JsonNode jn = request.body().asJson();
			if (jn == null || !jn.isObject()) {
				return notFound("Diary entry data not found or not valid");
			}

			String title = jn.has("title") ? nss(jn.get("title").asText()) : "";
			String text = jn.has("text") ? nss(jn.get("text").asText()) : "";
			if (title.isEmpty() && text.isEmpty()) {
				return notFound("Diary entry data not found or not valid");
			}

			DiaryDS dds = (DiaryDS) datasetConnector.getDatasetDS(ds);
			dds.addRecord(participant, new Date(), title, text);

			return ok(Json.newObject()).as("application/json");
		}, dbExecutor());
	}

	public CompletionStage<Result> logEntry(Request request) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();

			JsonNode jn = request.body().asJson();
			if (jn == null) {
				return notFound("Data invalid");
			}

			List<Device> devices = ensureParticipantWebDevice(request, participant);

			Dataset ds = participant.getProject().getIoTDataset();
			if (ds == Dataset.EMPTY_DATASET) {
				return notFound("Dataset not found");
			}

			String activity = jn.has("activity") ? nss(jn.get("activity").asText()) : "";
			String data = jn.has("data") ? nss(jn.get("data").asText()) : "";
			if (activity.isEmpty() && data.isEmpty()) {
				return notFound("Data not found or not valid");
			}

			TimeseriesDS lds = (TimeseriesDS) datasetConnector.getDatasetDS(ds);
			lds.addRecord(devices.isEmpty() ? null : devices.get(0), new Date(), activity, data);

			return ok(Json.newObject()).as("application/json");
		}, dbExecutor());
	}

	public CompletionStage<Result> uploadImage(Request request) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();
			Project project = participant.getProject();

			final Dataset ds = project.getMediaDataset();
			if (ds == null || !ds.canAppend() || !ds.isOpenParticipation() || ds.getDsType() != DatasetType.MEDIA) {
				return notFound("Dataset not found or misconfigured");
			}

			try {
				Http.MultipartFormData<TemporaryFile> body = request.body().asMultipartFormData();
				if (body == null) {
					return badRequest("Request missing body");
				}

				List<Http.MultipartFormData.FilePart<TemporaryFile>> fileParts = body.getFiles();
				if (!fileParts.isEmpty()) {
					final MediaDS cpds = (MediaDS) datasetConnector.getDatasetDS(ds);

					for (int i = 0; i < fileParts.size(); i++) {
						FilePart<TemporaryFile> filePart = fileParts.get(i);

						String tempFileName = filePart.getFilename();
						if (!FileTypeUtils.looksLikeImageFile(tempFileName)) {
							continue;
						}

						if (!FileTypeUtils.validateAndLog(filePart, FileTypeUtils.FileCategory.IMAGE)) {
							continue;
						}

						Date now = new Date();
						String fileName = participant.getId() + "_" + now.getTime() + "_upload.png";

						TemporaryFile file = filePart.getRef();
						Optional<String> storeFile = cpds.storeFile(file.path().toFile(), fileName);
						if (storeFile.isPresent()) {
							cpds.addRecord(participant, storeFile.get(), "Participant upload", now, "imported fully");
							cpds.importFileContents(
									participant, controllers.api.routes.MediaDSController
											.image(ds.getId(), storeFile.get()).absoluteURL(request, true),
									"png", "Participant upload", now);
						}
					}

					LabNotesEntry.log(ParticipationController.class, LabNotesEntryType.DATA,
							"Files uploaded to dataset: " + ds.getName(), ds.getProject());
				}
			} catch (NullPointerException e) {
				logger.error("Error in uploading dataset file.", e);
				systemNotifications.send("Exception", e.getLocalizedMessage());

				return badRequest("File upload failed");
			}

			return ok();
		}, dbExecutor());
	}

	public CompletionStage<Result> getItem(Request request, String idStr) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();

			Dataset ds = resolveEntityDataset(participant, idStr);
			if (ds == Dataset.EMPTY_DATASET) {
				return notFound("Dataset not found");
			}

			EntityDS entityDS = (EntityDS) datasetConnector.getDatasetDS(ds);
			return ok(entityDS.getItem(participant.getRefId(), Optional.empty()).orElse(Json.newObject()))
					.as("application/json");
		}, dbExecutor());
	}

	public CompletionStage<Result> setItem(Request request, String idStr) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();

			JsonNode jn = request.body().asJson();

			Dataset ds = resolveEntityDataset(participant, idStr);
			if (ds == Dataset.EMPTY_DATASET) {
				return notFound("Dataset not found");
			}

			EntityDS entityDS = (EntityDS) datasetConnector.getDatasetDS(ds);
			return ok(entityDS.updateItem(participant.getRefId(), Optional.empty(), jn).orElse(Json.newObject()))
					.as("application/json");
		}, dbExecutor());
	}

	public CompletionStage<Result> getDataCSV(Request request, long id, long limit, long start, long end) {
		Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
		if (authOpt.isEmpty()) {
			return CompletableFuture.completedFuture(notFound("Invalid token"));
		}
		Participant participant = authOpt.get().participant();

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || ds.getProject() == null
				|| !ds.getProject().getId().equals(participant.getProject().getId())) {
			return CompletableFuture.completedFuture(notFound("No or invalid dataset ID given."));
		}

		if (ds.getDsType() == DatasetType.FORM || ds.getDsType() == DatasetType.COMPLETE
				|| ds.getDsType() == DatasetType.LINKED || ds.getDsType() == DatasetType.ANNOTATION) {
			return CompletableFuture.completedFuture(forbidden("Dataset cannot be exported by participants."));
		}

		Cluster cluster = resolveParticipantCluster(participant);
		DatasetUtils.fillClusterSlots(cluster);

		return datasetsController.downloadInternal(request, id, ds, cluster, limit, start, end);
	}

	public CompletionStage<Result> getDataJson(Request request, long id, long limit, long start, long end) {
		return CompletableFuture.supplyAsync(() -> {
			Optional<AuthorizedParticipant> authOpt = resolveAuthorizedParticipant(request, null);
			if (authOpt.isEmpty()) {
				return notFound("Invalid token");
			}
			Participant participant = authOpt.get().participant();

			Dataset ds = Dataset.find.byId(id);
			if (ds == null || ds.getProject() == null
					|| !ds.getProject().getId().equals(participant.getProject().getId())) {
				return notFound("No or invalid dataset ID given.");
			}

			if (ds.getDsType() == DatasetType.FORM || ds.getDsType() == DatasetType.COMPLETE
					|| ds.getDsType() == DatasetType.LINKED || ds.getDsType() == DatasetType.ANNOTATION) {
				return forbidden("Dataset cannot be exported by participants.");
			}

			Cluster cluster = resolveParticipantCluster(participant);
			DatasetUtils.fillClusterSlots(cluster);

			return ok(datasetConnector.getDatasetDS(ds).retrieveProjected(cluster, limit, start, end));
		}, dbExecutor());
	}
}
