package controllers;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.inject.Inject;

import controllers.api.AbstractDSController;
import controllers.api.AnnotationDSController;
import controllers.api.CompleteDSController;
import controllers.api.DiaryDSController;
import controllers.api.EntityDSController;
import controllers.api.ExpSamplingDSController;
import controllers.api.FitbitDSController;
import controllers.api.FormDSController;
import controllers.api.GoogleFitDSController;
import controllers.api.LinkedDSController;
import controllers.api.MediaDSController;
import controllers.api.MovementDSController;
import controllers.api.SurveyDSController;
import controllers.api.TimeseriesDSController;
import controllers.auth.ParticipantAuth;
import controllers.auth.UserAuth;
import controllers.tools.ActorController;
import controllers.tools.ChatbotController;
import datasets.DatasetConnector;
import datasets.DatasetUpdateQueue;
import models.Dataset;
import models.DatasetType;
import models.LabNotesEntry;
import models.LabNotesEntry.LabNotesEntryType;
import models.Person;
import models.Project;
import models.ds.CompleteDS;
import models.ds.LinkedDS;
import models.sr.Cluster;
import models.sr.Device;
import models.sr.Participant;
import models.sr.Wearable;
import models.vm.TimedMedia;
import play.Logger;
import play.api.mvc.Call;
import play.cache.SyncCacheApi;
import play.data.DynamicForm;
import play.data.FormFactory;
import play.filters.csrf.AddCSRFToken;
import play.filters.csrf.RequireCSRFCheck;
import play.libs.Json;
import play.mvc.Http.MimeTypes;
import play.mvc.Http.Request;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import play.routing.JavaScriptReverseRouter;
import services.inlets.OOCSIService;
import services.inlets.OOCSIService.OOCSIDiagnostics;
import services.outlets.OOCSIStreamOutService;
import utils.DataUtils;
import utils.DatasetUtils;
import utils.auth.Hash;
import utils.auth.TokenResolverUtil;
import utils.rendering.FormMarkdown;
import utils.rendering.PlaygroundBridgeUtil;
import utils.validators.AbstractValidator;
import utils.validators.FileTypeUtils;
import utils.validators.Validators;

public class DatasetsController extends AbstractAsyncController {

	@Inject
	TimeseriesDSController timeseriesDSController;
	@Inject
	EntityDSController entityDSController;
	@Inject
	AnnotationDSController annotationDSController;
	@Inject
	DiaryDSController diaryDSController;
	@Inject
	FormDSController formDSController;
	@Inject
	SurveyDSController surveyDSController;
	@Inject
	CompleteDSController completeDSController;
	@Inject
	LinkedDSController linkedDSController;
	@Inject
	ExpSamplingDSController expSamplingDSController;
	@Inject
	MovementDSController movementDSController;
	@Inject
	MediaDSController mediaDSController;
	@Inject
	FitbitDSController fitbitDSController;
	@Inject
	GoogleFitDSController googleFitDSController;
	@Inject
	ActorController actorController;
	@Inject
	ChatbotController chatbotController;
	@Inject
	TokenResolverUtil tokenResolverUtil;
	@Inject
	DatasetConnector datasetConnector;
	@Inject
	SyncCacheApi cache;
	@Inject
	OOCSIService oocsiService;
	@Inject
	FormFactory formFactory;
	@Inject
	DatasetUpdateQueue datasetUpdateQueue;

	private static final Logger.ALogger logger = Logger.of(DatasetsController.class);

	@AddCSRFToken
	public Result view(Request request, long id) {
		// only continue if user is logged in
		Person user = getAuthenticatedUserOrReturn(request, redirect(controllers.routes.HomeController.login("", ""))
				.addingToSession(request, AbstractAsyncController.REDIRECT_URL, request.path()));

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME);
		}

		Project project = ds.getProject();
		if (!project.visibleFor(user)) {
			// non-public project --> home
			if (!project.isPublicProject()) {
				return redirect(HOME);
			}

			// public project
			return ok(views.html.datasets.viewPublic.render(ds, null, request));
		}

		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.view(request, id);
		case ENTITY:
			return entityDSController.view(request, id);
		case ANNOTATION:
			return annotationDSController.view(request, id);
		case DIARY:
			return diaryDSController.view(request, id);
		case FORM:
			return formDSController.view(request, id);
		case SURVEY:
			return surveyDSController.view(request, id);
		case COMPLETE:
			return ds.getCollectorType() != null ? switch (ds.getCollectorType()) {
			case Dataset.ACTOR:
				yield actorController.view(request, id);
			case Dataset.CHATBOT:
				yield chatbotController.view(request, id);
			default:
				yield completeDSController.view(request, id);
			} : completeDSController.view(request, id);
		case LINKED:
			return linkedDSController.view(request, id);
		case ES:
			return expSamplingDSController.view(request, id);
		case MOVEMENT:
			return movementDSController.view(request, id);
		case MEDIA:
			return mediaDSController.view(request, id);
		case FITBIT:
			return fitbitDSController.view(request, id);
		case GOOGLEFIT:
			return googleFitDSController.view(request, id);
		default:
			return redirect(PROJECT(id));
		}
	}

	@Authenticated(UserAuth.class)
	@AddCSRFToken
	public Result edit(Request request, Long id) {

		// check if user exists
		Person user = getAuthenticatedUserOrReturn(request, redirect(HOME));

		// check if dataset exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME);
		}

		// check ownership
		Project project = ds.getProject();
		if (!project.editableBy(user)) {
			return redirect(PROJECT(project.getId()));
		}

		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.edit(request, id);
		case ENTITY:
			return entityDSController.edit(request, id);
		case ANNOTATION:
			return annotationDSController.edit(request, id);
		case DIARY:
			return diaryDSController.edit(request, id);
		case FORM:
			return formDSController.edit(request, id);
		case SURVEY:
			return surveyDSController.edit(request, id);
		case COMPLETE:
			return completeDSController.edit(request, id);
		case LINKED:
			return linkedDSController.edit(request, id);
		case ES:
			return expSamplingDSController.edit(request, id);
		case MOVEMENT:
			return movementDSController.edit(request, id);
		case MEDIA:
			return mediaDSController.edit(request, id);
		case FITBIT:
			return fitbitDSController.edit(request, id);
		case GOOGLEFIT:
			return googleFitDSController.edit(request, id);
		default:
			return redirect(routes.ProjectsController.view(id));
		}
	}

	@Authenticated(UserAuth.class)
	public Result delete(Request request, Long id) {

		// check if user exists
		String username = getAuthenticatedUserNameOrReturn(request, redirect(HOME));

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect("/");
		}

		// check ownership
		Project project = ds.getProject();
		if (!project.editableBy(username)) {
			return redirect(PROJECT(project.getId()));
		}

		// this is ONLY possible for saved exports -- for now
		if (!ds.isSavedExport()) {
			return redirect(PROJECT(project.getId()));
		}

		// remove dataset
		project.getDatasets().remove(ds);
		project.update();
		ds.delete();
		datasetUpdateQueue.enqueue(id);

		// back to export tool
		return redirect(controllers.tools.routes.DataExportController.index(-1)).addingToSession(request, "message",
				"Saved export deleted.");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * retrieve json array with all available downloads for this user
	 * 
	 * @return
	 */
	public Result allDownloads(Request request) {

		// check if user exists
		Person user = getAuthenticatedUserOrReturn(request, redirect(HOME));

		// retrieve all available project dataset downloads
		ArrayNode an = Json.newArray();
		user.projects().stream().forEach(p -> {
			p.refresh();
			ObjectNode pon = an.addObject();
			pon.put("name", p.getName());
			ArrayNode apon = pon.putArray("datasets");
			p.getDatasets().stream().forEach(ds -> {
				ObjectNode dson = apon.addObject();
				dson.put("name", ds.getName());
				dson.put("url", routes.DatasetsController.download(ds.getId(), -1, -1, -1).path());
			});
		});
		user.collaborations().forEach(p -> {
			p.refresh();
			ObjectNode pon = an.addObject();
			pon.put("name", p.getName());
			ArrayNode apon = pon.putArray("datasets");
			p.getDatasets().stream().forEach(ds -> {
				ObjectNode dson = apon.addObject();
				dson.put("name", ds.getName());
				dson.put("url", routes.DatasetsController.download(ds.getId(), -1, -1, -1).path());
			});
		});

		// TODO this is taken out for now, because we need a better way to deal with license agreements
//		user.get().subscriptions.stream().map(c -> c.project).forEach(p -> {
//			p.refresh();
//			ObjectNode pon = an.addObject();
//			pon.put("name", p.name);
//			ArrayNode apon = pon.putArray("datasets");
//			p.datasets.stream().forEach(ds -> {
//				ObjectNode dson = apon.addObject();
//				dson.put("name", ds.name);
//				dson.put("url", routes.DatasetsController.download(ds.id, -1, -1).path());
//			});
//		});

		return ok(an);
	}

	////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * output HTTP POST diagnostics: the last successful upload
	 * 
	 * @param request
	 * @param id
	 * @return
	 */
	public Result httpPostDiagnostics(Request request, long id) {
		// check if user exists
		String username = getAuthenticatedUserNameOrReturn(request, noContent());

		// check dataset and permissions
		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(username)) {
			return noContent();
		}

		Optional<String> message = cache.get("DatasetsController_httpPostDiagnostics_" + id);
		return message.isPresent() ? ok("🥁 " + message.get()) : ok("😴");
	}

	/**
	 * output OOCSI channel subscription diagnostics: the last successful message, warnings about event rate, loops,
	 * device_id etc.
	 * 
	 * @param request
	 * @param id
	 * @return
	 */
	public Result oocsiDiagnostics(Request request, long id) {
		// check if user exists
		String username = getAuthenticatedUserNameOrReturn(request, noContent());

		// check dataset and permissions
		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(username)) {
			return noContent();
		}

		OOCSIDiagnostics od = oocsiService.getDiagnostics(id);
		return ok(views.html.elements.dataset.oocsiDiagnostics.render(od));
	}

	////////////////////////////////////////////////////////////////////////////////////////////////////

	@Authenticated(UserAuth.class)
	public Result table(Request request, Long id) {

		// check if user exists
		String username = getAuthenticatedUserNameOrReturn(request, redirect(HOME));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "Dataset is not available.");
		}

		Project p = ds.getProject();
		p.refresh();
		if (!p.visibleFor(username)) {
			return redirect(HOME).addingToSession(request, "error", "Project not accessible.");
		}

		// dynamically add to projection so the table view shows additional properties
		switch (ds.getDsType()) {
		case DIARY:
			ds.getConfiguration().put(Dataset.DATA_PROJECTION, "title,text");
			break;
		case ANNOTATION:
			ds.getConfiguration().put(Dataset.DATA_PROJECTION, "cluster_id,title,text");
			break;
		case COMPLETE:
			ds.getConfiguration().put(Dataset.DATA_PROJECTION, "description,file_name");
			break;
		case MEDIA:
			ds.getConfiguration().put(Dataset.DATA_PROJECTION, "participant_id,description,link");
			break;
		default:
			break;
		}

		return ok(views.html.datasets.table.render(ds));
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
	///
	/// CSV DOWNLOAD
	///
	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	@Authenticated(UserAuth.class)
	public Result downloadTemporaryFile(Request request, String token) {
		Optional<String> filePath = cache.get("cachedTemporaryFile_" + token);
		if (filePath.isPresent()) {
			File file = new File(filePath.get());
			if (file.exists()) {
				String fileName = (String) cache.get("cachedTemporaryFileName_" + token).orElse(file.getName());
				return ok(file, false, Optional.of(fileName)).as("application/zip");
			}
		}
		return notFound("The exported file was not found or has expired. Please try exporting again.");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * download CSV data, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> download(Request request, Long id, long limit, long start, long end) {
		return downloadCluster(request, id, -1l, limit, start, end);
	}

	/**
	 * download CSV data for a cluster, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param cluster_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadCluster(Request request, long id, long cluster_id, long limit, long start,
			long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (cluster_id > -1) {
			Optional<Cluster> clusterOpt = project.getClusters().stream().filter(c -> c.getId().equals(cluster_id))
					.findFirst();
			if (!clusterOpt.isPresent()) {
				return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request,
						"error", "Cluster is not part of this project."));
			} else {
				cluster = clusterOpt.get();
			}
		} else {
			cluster = null;
		}

		// only show if user is owner or guest within DF
		String username = getAuthenticatedUserNameOrReturn(request,
				redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request, "error",
						"Please log in to access the dataset."));

		// check if user exists
		if (!Person.findByEmail(username).isPresent()) {
			return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request, "error",
					"User not found."));
		}

		// check ownership
		if (!project.visibleFor(username)) {
			return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Project is not accessible."));
		}

		if (acceptLicenseFirst(request, username, project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadCluster(id, cluster_id, limit, start, end).relativeTo("/")));
		}

		return downloadExternal(request, id, ds, cluster, limit, start, end);
	}

	/**
	 * download CSV data for a device, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param device_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadDevice(Request request, long id, long device_id, long limit, long start,
			long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (device_id > -1) {
			Optional<Device> deviceOpt = project.getDevices().stream().filter(c -> c.getId().equals(device_id))
					.findFirst();
			if (!deviceOpt.isPresent()) {
				return notFoundCS("Device is not part of this project.");
			} else {
				Device device = deviceOpt.get();

				// try to find a cluster for the device
				Optional<Cluster> clusterOpt = device.getClusters().stream().findAny();
				if (clusterOpt.isPresent()) {
					cluster = clusterOpt.get();
				} else {
					cluster = new Cluster(device.getSlug());
					cluster.getDevices().add(device);
				}
			}
		} else {
			return CompletableFuture.completedFuture(noContent());
		}

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, notFound("Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return forbiddenCS("Project is not accessible.");
		}

		if (acceptLicenseFirst(request, user.getEmail(), project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadJsonDevice(id, device_id, limit, start, end).relativeTo("/")));
		}

		// prepare the cluster for proper filtering
		DatasetUtils.fillClusterSlots(cluster);
		return downloadExternal(request, id, ds, cluster, limit, start, end);
	}

	/**
	 * download JSON data for a participant, optionally filtered by limit, start and end timestamp
	 * 
	 * @param request
	 * @param id
	 * @param participant_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadParticipant(Request request, long id, long participant_id, long limit,
			long start, long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (participant_id > -1) {
			Optional<Participant> participantOpt = project.getParticipants().stream()
					.filter(c -> c.getId().equals(participant_id)).findFirst();
			if (!participantOpt.isPresent()) {
				return notFoundCS("Participant is not part of this project.");
			} else {
				Participant participant = participantOpt.get();

				// try to find participant's cluster first
				Optional<Cluster> clusterOpt = participant.getCluster();
				if (clusterOpt.isPresent()) {
					cluster = clusterOpt.get();
				} else {
					cluster = new Cluster(participant.getSlug());
					cluster.getParticipants().add(participant);
				}
			}
		} else {
			return CompletableFuture.completedFuture(noContent());
		}

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, notFound("Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return forbiddenCS("Project is not accessible.");
		}

		if (acceptLicenseFirst(request, user.getEmail(), project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadParticipant(id, participant_id, limit, start, end).relativeTo("/")));
		}

		// prepare the cluster for proper filtering
		DatasetUtils.fillClusterSlots(cluster);
		return downloadExternal(request, id, ds, cluster, limit, start, end);
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * public token CSV data download; this does NOT need the license acceptance because that would not work with
	 * external clients downloading the data
	 * 
	 * @param request
	 * @param token
	 * @param cluster_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	public CompletionStage<Result> downloadPublic(Request request, String token, Long cluster_id, long limit,
			long start, long end) {

		// retrieve id from token
		Long id = tokenResolverUtil.getDatasetIdFromToken(token);

		// check id
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();

		// check if dataset is active, if not reject
		if (!project.isActive()) {
			return cs(() -> status(GONE, "The project is not active, download is not available anymore."));
		}

		// check if the token is current (require public_access_token only)
		String pat = ds.getConfiguration().get(Dataset.PUBLIC_ACCESS_TOKEN);
		if (!tokenResolverUtil.isTokenMatch(token, pat)) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "The dataset is not accessible."));
		}

		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (cluster_id > -1) {
			Optional<Cluster> cl = project.getClusters().stream().filter(c -> c.getId().equals(cluster_id)).findFirst();
			if (!cl.isPresent()) {
				return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request,
						"error", "Cluster is not part of this project."));
			} else {
				cluster = cl.get();
			}
		} else {
			cluster = null;
		}

		return downloadExternalPublic(request, id, ds, cluster, limit, start, end)
				.thenApply(res -> applyPublicDownloadCors(request, res));
	}

	private Result applyPublicDownloadCors(Request request, Result res) {
		String origin = request != null ? request.header("Origin").orElse(null) : null;
		String host = request != null ? request.host() : "";
		if (origin != null && !"null".equalsIgnoreCase(origin)
				&& (!host.isEmpty() && (origin.equalsIgnoreCase("https://" + host)
						|| origin.equalsIgnoreCase("http://" + host)))) {
			return res.withHeader("Access-Control-Allow-Origin", origin).withHeader("Vary", "Origin");
		}
		return res.withHeader("Vary", "Origin");
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	private CompletionStage<Result> downloadExternal(Request request, long id, Dataset ds, final Cluster cluster,
			long limit, long start, long end) {
		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.downloadExternal(ds, cluster, limit, start, end);
		case ANNOTATION:
			return annotationDSController.downloadExternal(ds, cluster, limit, start, end);
		case ENTITY:
			return entityDSController.downloadExternal(ds, cluster, limit, start, end);
		case DIARY:
			return diaryDSController.downloadExternal(ds, cluster, limit, start, end);
		case FORM:
			return formDSController.downloadExternal(ds, limit, start, end);
		case SURVEY:
			return surveyDSController.downloadExternal(ds, cluster, limit, start, end);
		case COMPLETE:
			// call with transformation function for embedded links
			return completeDSController.downloadExternal(filePath -> {
				String fileName = DataUtils.extractFileNameFromPath(filePath);
				return controllers.api.routes.CompleteDSController.downloadLatestFile(ds.getId(), fileName)
						.absoluteURL(request, true);
			}, ds, limit, start, end);
		case LINKED: {
			String target = ds.getTargetObject();
			if (target != null
					&& (target.startsWith("http://") || target.startsWith("https://") || target.startsWith("/"))) {
				return redirectCS(Call.apply("GET", target, ""));
			}
			return redirectCS(controllers.routes.DatasetsController.view(ds.getId()));
		}
		case ES:
			return expSamplingDSController.downloadExternal(ds, cluster, limit, start, end);
		case MOVEMENT:
			return movementDSController.downloadExternal(ds, cluster, limit, start, end);
		case MEDIA:
			// call with transformation function for embedded links
			return mediaDSController.downloadExternal(ds, filePath -> {
				String fileName = DataUtils.extractFileNameFromPath(filePath);
				fileName = utils.StringUtils.url2s(fileName);
				// remove all non-printable, non-ASCII characters
				fileName = fileName.replaceAll("\\P{Print}", "%");
				fileName = fileName.replaceAll("\\s", "%");
				return controllers.api.routes.CompleteDSController.downloadLatestFile(ds.getId(), fileName)
						.absoluteURL(request, true);
			}, cluster, limit, start, end);
		case FITBIT:
			return fitbitDSController.downloadExternal(ds, cluster, limit, start, end);
		case GOOGLEFIT:
			return googleFitDSController.downloadExternal(ds, cluster, limit, start, end);
		default:
			return redirectCS(PROJECT(id));
		}
	}

	private CompletionStage<Result> downloadExternalPublic(Request request, long id, Dataset ds, final Cluster cluster,
			long limit, long start, long end) {
		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.downloadExternal(ds, cluster, limit, start, end);
		case ANNOTATION:
			return annotationDSController.downloadExternal(ds, cluster, limit, start, end);
		case ENTITY:
			return entityDSController.downloadExternal(ds, cluster, limit, start, end);
		case DIARY:
			return diaryDSController.downloadExternal(ds, cluster, limit, start, end);
		case FORM:
			return formDSController.downloadExternal(ds, limit, start, end);
		case SURVEY:
			return surveyDSController.downloadExternal(ds, cluster, limit, start, end);
		case COMPLETE:
			// call with transformation function for embedded links
			return completeDSController.downloadExternal(filePath -> {
				String fileName = DataUtils.extractFileNameFromPath(filePath);
				if (ds.configuration(Dataset.PUBLIC_ACCESS_TOKEN, "").isEmpty()) {
					return controllers.api.routes.CompleteDSController.downloadLatestFile(ds.getId(), fileName)
							.absoluteURL(request, true);
				} else {
					return controllers.api.routes.CompleteDSController
							.downloadFilePublic(fileName, ds.configuration(Dataset.PUBLIC_ACCESS_TOKEN, ""))
							.absoluteURL(request, true);
				}
			}, ds, limit, start, end);
		case LINKED: {
			String target = ds.getTargetObject();
			if (target != null
					&& (target.startsWith("http://") || target.startsWith("https://") || target.startsWith("/"))) {
				return redirectCS(Call.apply("GET", target, ""));
			}
			return redirectCS(controllers.routes.DatasetsController.view(ds.getId()));
		}
		case ES:
			return expSamplingDSController.downloadExternal(ds, cluster, limit, start, end);
		case MOVEMENT:
			return movementDSController.downloadExternal(ds, cluster, limit, start, end);
		case MEDIA:
			// call with transformation function for embedded links
			return mediaDSController.downloadExternal(ds, filePath -> {
				String fileName = DataUtils.extractFileNameFromPath(filePath);
				fileName = utils.StringUtils.url2s(fileName);
				// remove all non-printable, non-ASCII characters
				fileName = fileName.replaceAll("\\P{Print}", "%");
				fileName = fileName.replaceAll("\\s", "%");
				if (ds.configuration(Dataset.PUBLIC_ACCESS_TOKEN, "").isEmpty()) {
					return controllers.api.routes.CompleteDSController.downloadLatestFile(ds.getId(), fileName)
							.absoluteURL(request, true);
				} else {
					return controllers.api.routes.CompleteDSController
							.downloadFilePublic(fileName, ds.configuration(Dataset.PUBLIC_ACCESS_TOKEN, ""))
							.absoluteURL(request, true);
				}
			}, cluster, limit, start, end);
		case FITBIT:
			return fitbitDSController.downloadExternal(ds, cluster, limit, start, end);
		case GOOGLEFIT:
			return googleFitDSController.downloadExternal(ds, cluster, limit, start, end);
		default:
			return redirectCS(PROJECT(id));
		}
	}

	/**
	 * internal CSV data download, optionally filtered by cluster, limit, start and end timestamp
	 * 
	 * @param request
	 * @param id
	 * @param ds
	 * @param cluster
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	public CompletionStage<Result> downloadInternal(Request request, long id, Dataset ds, final Cluster cluster,
			long limit, long start, long end) {
		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.downloadInternal(ds, cluster, limit, start, end);
		case ANNOTATION:
			return annotationDSController.downloadInternal(ds, cluster, limit, start, end);
		case ENTITY:
			return entityDSController.downloadInternal(ds, cluster, limit, start, end);
		case DIARY:
			return diaryDSController.downloadInternal(ds, cluster, limit, start, end);
		case FORM:
			return formDSController.downloadInternal(ds, limit, start, end);
		case SURVEY:
			return surveyDSController.downloadInternal(ds, cluster, limit, start, end);
		case COMPLETE:
			return completeDSController.downloadInternal(Function.identity(), ds, limit, start, end);
		case LINKED: {
			String target = ds.getTargetObject();
			if (target != null
					&& (target.startsWith("http://") || target.startsWith("https://") || target.startsWith("/"))) {
				return redirectCS(Call.apply("GET", target, ""));
			}
			return redirectCS(controllers.routes.DatasetsController.view(ds.getId()));
		}
		case ES:
			return expSamplingDSController.downloadInternal(ds, cluster, limit, start, end);
		case MOVEMENT:
			return movementDSController.downloadInternal(ds, cluster, limit, start, end);
		case MEDIA:
			return mediaDSController.downloadInternal(ds, cluster, limit, start, end);
		case FITBIT:
			return fitbitDSController.downloadInternal(ds, cluster, limit, start, end);
		case GOOGLEFIT:
			return googleFitDSController.downloadInternal(ds, cluster, limit, start, end);
		default:
			return redirectCS(PROJECT(id));
		}
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
	///
	/// JSON DOWNLOAD
	///
	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * download JSON data, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadJson(Request request, Long id, long limit, long start, long end) {
		return downloadJsonCluster(request, id, -1L, limit, start, end);
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * download JSON data for a cluster, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param cluster_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadJsonCluster(Request request, long id, long cluster_id, long limit,
			long start, long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (cluster_id > -1) {
			Optional<Cluster> cl = project.getClusters().stream().filter(c -> c.getId().equals(cluster_id)).findFirst();
			if (!cl.isPresent()) {
				return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request,
						"error", "Cluster is not part of this project."));
			} else {
				cluster = cl.get();
			}
		} else {
			cluster = null;
		}

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, redirect(controllers.routes.DatasetsController.view(id))
				.addingToSession(request, "error", "Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Project is not accessible."));
		}

		if (acceptLicenseFirst(request, user.getEmail(), project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadCluster(id, cluster_id, limit, start, end).relativeTo("/")));
		}

		return CompletableFuture.supplyAsync(() -> {
			File tempFile = play.libs.Files.singletonTemporaryFileCreator().create("data", "json").path().toFile();
			try (FileWriter fw = new FileWriter(tempFile)) {
				datasetConnector.getDatasetDS(ds).exportProjectedToFile(fw, cluster, limit, start, end);
			} catch (Exception e) {
				return notFound();
			}

			String filename = (cluster != null ? cluster.getSlug() : "data") + ".json";
			return ok(tempFile).withHeader(CONTENT_DISPOSITION, "attachment; filename=" + filename)
					.as(MimeTypes.JSON);
		}, dbExecutor());
	}

	/**
	 * PACKAGE INTERNAL download JSON data for a cluster, potentially restricted by time start - end
	 * 
	 * @param request
	 * @param id
	 * @param cluster
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	public Result downloadJsonCluster(Request request, long id, Cluster cluster, long limit, long start, long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "We could not find this dataset.");
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, redirect(controllers.routes.DatasetsController.view(id))
				.addingToSession(request, "error", "Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Project is not accessible.");
		}

		// generate export
		File tempFile = play.libs.Files.singletonTemporaryFileCreator().create("data", "json").path().toFile();
		try (FileWriter fw = new FileWriter(tempFile)) {
			datasetConnector.getDatasetDS(ds).exportProjectedToFile(fw, cluster, -1l, -1l, -1l);
		} catch (Exception e) {
			return notFound();
		}

		String filename = (cluster != null ? cluster.getSlug() : "data") + ".json";
		return ok(tempFile).withHeader(CONTENT_DISPOSITION, "attachment; filename=" + filename)
				.as(MimeTypes.JSON);
	}

	/**
	 * download JSON data for a device, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param device_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadJsonDevice(Request request, long id, long device_id, long limit, long start,
			long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing device id
		final Cluster cluster;
		if (device_id > -1) {
			Optional<Device> deviceOpt = project.getDevices().stream().filter(c -> c.getId().equals(device_id))
					.findFirst();
			if (!deviceOpt.isPresent()) {
				return notFoundCS("Device is not part of this project.");
			} else {
				Device device = deviceOpt.get();
				cluster = new Cluster(device.getSlug());
				cluster.getDevices().add(device);
			}
		} else {
			return CompletableFuture.completedFuture(noContent());
		}

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, notFound("Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return forbiddenCS("Project is not accessible.");
		}

		if (acceptLicenseFirst(request, user.getEmail(), project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadJsonDevice(id, device_id, limit, start, end).relativeTo("/")));
		}

		// prepare the cluster for proper filtering
		DatasetUtils.fillClusterSlots(cluster);
		return CompletableFuture.supplyAsync(() -> {
			File tempFile = play.libs.Files.singletonTemporaryFileCreator().create("data", "json").path().toFile();
			try (FileWriter fw = new FileWriter(tempFile)) {
				datasetConnector.getDatasetDS(ds).exportProjectedToFile(fw, cluster, limit, start, end);
			} catch (Exception e) {
				return notFound();
			}

			String filename = (cluster != null ? cluster.getSlug() : "data") + ".json";
			return ok(tempFile).withHeader(CONTENT_DISPOSITION, "attachment; filename=" + filename)
					.as(MimeTypes.JSON);
		}, dbExecutor());
	}

	/**
	 * download JSON data for a participant, potentially restricted by limit, time start and end
	 * 
	 * @param request
	 * @param id
	 * @param participant_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public CompletionStage<Result> downloadJsonParticipant(Request request, long id, long participant_id, long limit,
			long start, long end) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (participant_id > -1) {
			Optional<Participant> cl = project.getParticipants().stream().filter(c -> c.getId().equals(participant_id))
					.findFirst();
			if (!cl.isPresent()) {
				return notFoundCS("Participant is not part of this project.");
			} else {
				Participant participant = cl.get();
				cluster = new Cluster(participant.getSlug());
				cluster.getParticipants().add(participant);
			}
		} else {
			return CompletableFuture.completedFuture(noContent());
		}

		// only show if user is owner or guest within DF
		Person user = getAuthenticatedUserOrReturn(request, notFound("Please log in to access the dataset."));

		// check ownership
		if (!project.visibleFor(user)) {
			return forbiddenCS("Project is not accessible.");
		}

		if (acceptLicenseFirst(request, user.getEmail(), project)) {
			// redirect to accept license first
			return redirectCS(
					controllers.routes.ProjectsController.license(project.getId(), controllers.routes.DatasetsController
							.downloadJsonParticipant(id, participant_id, limit, start, end).relativeTo("/")));
		}

		// prepare the cluster for proper filtering
		DatasetUtils.fillClusterSlots(cluster);
		return CompletableFuture.supplyAsync(() -> {
			return ok(datasetConnector.getDatasetDS(ds).retrieveProjected(cluster, limit, start, end));
		}, dbExecutor());
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * public token Json download; this does NOT need the license acceptance because that would not work with external
	 * clients downloading the data
	 * 
	 * @param token
	 * @param cluster_id
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	public CompletionStage<Result> downloadJsonPublic(Request request, String token, Long cluster_id, long limit,
			long start, long end) {

		// retrieve id from token
		Long id = tokenResolverUtil.getDatasetIdFromToken(token);

		// check id
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "We could not find this dataset."));
		}

		// check project
		Project project = ds.getProject();

		// check if dataset is active, if not reject
		if (!project.isActive()) {
			return cs(() -> status(GONE, "The project is not active, download is not available anymore."));
		}

		// check if the token is current (require public_access_token only)
		String pat = ds.getConfiguration().get(Dataset.PUBLIC_ACCESS_TOKEN);
		if (!tokenResolverUtil.isTokenMatch(token, pat)) {
			return cs(() -> redirect(HOME).addingToSession(request, "error", "The dataset is not accessible."));
		}

		project.refresh();

		// check existing cluster id
		final Cluster cluster;
		if (cluster_id > -1) {
			Optional<Cluster> cl = project.getClusters().stream().filter(c -> c.getId().equals(cluster_id)).findFirst();
			if (!cl.isPresent()) {
				return cs(() -> redirect(controllers.routes.DatasetsController.view(id)).addingToSession(request,
						"error", "Cluster is not part of this project."));
			} else {
				cluster = cl.get();
			}
		} else {
			cluster = null;
		}

		return CompletableFuture.supplyAsync(() -> {
			File tempFile = play.libs.Files.singletonTemporaryFileCreator().create("data", "json").path().toFile();
			try (FileWriter fw = new FileWriter(tempFile)) {
				datasetConnector.getDatasetDS(ds).exportProjectedToFile(fw, cluster, -1l, -1l, -1l);
			} catch (Exception e) {
				return notFound();
			}

			String filename = (cluster != null ? cluster.getSlug() : "data") + ".json";
			Result res = ok(tempFile).withHeader(CONTENT_DISPOSITION, "attachment; filename=" + filename)
					.as(MimeTypes.JSON);
			return applyPublicDownloadCors(request, res);
		}, dbExecutor());
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	private static final String WEB_CSP_SANDBOX = "sandbox allow-scripts allow-forms allow-downloads allow-modals allow-popups";
	private static final String WEB_CSP_COMMON = "connect-src 'self' https: wss:; form-action 'self' https:; base-uri 'self'";

	// For internal authenticated access: includes frame-ancestors 'self' to prevent clickjacking
	private static final String WEB_CSP_HEADER = WEB_CSP_SANDBOX + "; frame-ancestors 'self'; " + WEB_CSP_COMMON;

	// For public web token access: omits frame-ancestors to permit embedding in external research/portfolio sites
	private static final String WEB_TOKEN_CSP_HEADER = WEB_CSP_SANDBOX + "; " + WEB_CSP_COMMON;

	private static boolean isWebAsset(String filename) {
		if (filename == null) {
			return false;
		}
		String lower = filename.toLowerCase();
		return lower.endsWith(".css") || lower.endsWith(".js") || lower.endsWith(".mjs") || lower.endsWith(".cjs")
				|| lower.endsWith(".png") || lower.endsWith(".jpg") || lower.endsWith(".jpeg") || lower.endsWith(".gif")
				|| lower.endsWith(".webp") || lower.endsWith(".svg") || lower.endsWith(".ico")
				|| lower.endsWith(".avif") || lower.endsWith(".woff") || lower.endsWith(".woff2")
				|| lower.endsWith(".ttf") || lower.endsWith(".otf") || lower.endsWith(".eot") || lower.endsWith(".json")
				|| lower.endsWith(".map") || lower.endsWith(".txt") || lower.endsWith(".csv") || lower.endsWith(".xml")
				|| lower.endsWith(".pdf") || lower.endsWith(".mp3") || lower.endsWith(".wav") || lower.endsWith(".ogg")
				|| lower.endsWith(".mp4") || lower.endsWith(".webm");
	}

	private static String getWebAssetMimeType(String filename, File file) {
		if (filename == null) {
			return "application/octet-stream";
		}
		String lower = filename.toLowerCase();
		if (lower.endsWith(".css")) {
			return "text/css; charset=utf-8";
		}
		if (lower.endsWith(".js") || lower.endsWith(".mjs") || lower.endsWith(".cjs")) {
			return "text/javascript; charset=utf-8";
		}
		if (lower.endsWith(".html") || lower.endsWith(".htm")) {
			return "text/html; charset=utf-8";
		}
		if (lower.endsWith(".json") || lower.endsWith(".map")) {
			return "application/json; charset=utf-8";
		}
		if (lower.endsWith(".svg")) {
			return "image/svg+xml";
		}
		if (lower.endsWith(".png")) {
			return "image/png";
		}
		if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) {
			return "image/jpeg";
		}
		if (lower.endsWith(".gif")) {
			return "image/gif";
		}
		if (lower.endsWith(".webp")) {
			return "image/webp";
		}
		if (lower.endsWith(".ico")) {
			return "image/x-icon";
		}
		if (lower.endsWith(".avif")) {
			return "image/avif";
		}
		if (lower.endsWith(".woff")) {
			return "font/woff";
		}
		if (lower.endsWith(".woff2")) {
			return "font/woff2";
		}
		if (lower.endsWith(".ttf")) {
			return "font/ttf";
		}
		if (lower.endsWith(".otf")) {
			return "font/otf";
		}
		if (lower.endsWith(".eot")) {
			return "application/vnd.ms-fontobject";
		}
		if (lower.endsWith(".txt") || lower.endsWith(".md") || lower.endsWith(".markdown")) {
			return "text/plain; charset=utf-8";
		}
		if (lower.endsWith(".csv")) {
			return "text/csv; charset=utf-8";
		}
		if (lower.endsWith(".xml")) {
			return "application/xml; charset=utf-8";
		}
		if (lower.endsWith(".pdf")) {
			return "application/pdf";
		}
		if (lower.endsWith(".mp3")) {
			return "audio/mpeg";
		}
		if (lower.endsWith(".wav")) {
			return "audio/wav";
		}
		if (lower.endsWith(".ogg")) {
			return "audio/ogg";
		}
		if (lower.endsWith(".mp4")) {
			return "video/mp4";
		}
		if (lower.endsWith(".webm")) {
			return "video/webm";
		}
		if (file != null) {
			String detected = FileTypeUtils.detectMime(file);
			if (detected != null && !detected.isEmpty() && !detected.equals("application/octet-stream")) {
				String lowerDetected = detected.toLowerCase();
				if (lowerDetected.contains("html") || lowerDetected.contains("xml") || lowerDetected.contains("svg")
						|| lowerDetected.contains("javascript") || lowerDetected.contains("ecmascript")) {
					return "text/plain; charset=utf-8";
				}
				return detected;
			}
		}
		return "application/octet-stream";
	}

	private static String extractSafeFileName(String rawPath) {
		if (rawPath == null || rawPath.isEmpty()) {
			return "";
		}
		String decoded = utils.StringUtils.url2s(rawPath).trim();
		if (decoded.isEmpty() || decoded.contains("..") || decoded.contains("\\") || decoded.indexOf('\0') >= 0) {
			return null;
		}
		try {
			java.nio.file.Path p = Paths.get(decoded).getFileName();
			return p != null ? p.toString() : null;
		} catch (Exception e) {
			return null;
		}
	}

	private Result renderSandboxedShell(Request request, Dataset ds, String filename, File file, String baseHref) {
		String lowerFilename = filename.toLowerCase();
		String content = "";
		try {
			if (lowerFilename.endsWith(".md") || lowerFilename.endsWith(".markdown")) {
				String raw = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
				content = views.html.datasets.complete.webmdStandalone.render(ds, FormMarkdown.renderHtml(raw)).body();
			} else {
				String bridged = PlaygroundBridgeUtil.injectHtmlBridge(file);
				content = bridged != null ? bridged : new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
			}
		} catch (Exception e) {
			content = "<!DOCTYPE html><html><body><p>Could not read file contents.</p></body></html>";
		}

		String baseTag = "<base href=\"" + baseHref + "\">";
		if (content.toLowerCase().contains("<head")) {
			content = content.replaceFirst("(?i)(<head[^>]*>)", "$1\n" + java.util.regex.Matcher.quoteReplacement(baseTag));
		} else {
			content = baseTag + "\n" + content;
		}

		String base64Content = java.util.Base64.getEncoder().encodeToString(content.getBytes(StandardCharsets.UTF_8));
		return ok(views.html.datasets.complete.webTab.render(ds, filename, base64Content))
				.as("text/html; charset=utf-8").withHeader("X-Frame-Options", "SAMEORIGIN");
	}

	/**
	 * redirect to index
	 * 
	 * @param request
	 * @param id
	 * @return
	 */
	public Result webRedirect(Request request, Long id) {
		return redirect(routes.DatasetsController.web(id, ""));
	}

	/**
	 * canonical URL format
	 * 
	 * @param request
	 * @param id
	 * @param filePath
	 * @return
	 */
	public CompletionStage<Result> web(Request request, Long id, String filePath) {

		// high-load possibility, wrap in CompletableFuture
		return CompletableFuture.supplyAsync(() -> {

			if (filePath != null && !filePath.isEmpty() && extractSafeFileName(filePath) == null) {
				return notFound("Invalid path.");
			}

			// check ownership or collaboration
			Optional<String> usernameOpt = getAuthenticatedUserName(request);

			// check if project exists
			Dataset ds = Dataset.find.byId(id);
			if (ds == null) {
				return redirect(HOME);
			}

			// redirect to the right data set
			final Result redirectToDSResponse = redirect(controllers.routes.DatasetsController.view(id));
			if (!ds.getDsType().equals(DatasetType.COMPLETE)) {
				return redirectToDSResponse.addingToSession(request, "error",
						"No web access possible for this dataset.");
			}

			// refresh project
			Project project = ds.getProject();
			project.refresh();

			final Result redirectToProjectResponse = redirect(PROJECT(project.getId()));
			final Result notFoundPageResponse = notFound("Sorry, no content found for file \"" + filePath + "\".");

			final Optional<Boolean> framedPageOpt = request.header("Sec-Fetch-Dest").map(s -> s.indexOf("frame") > -1);
			final boolean framedPage = !framedPageOpt.isEmpty() && framedPageOpt.get();

			// no public access --> check user credentials
			// further checks needed if project is not public and dataset does not have a public web token
			if (!project.isPublicProject() && !ds.hasWebOrPublicToken()) {
				// access is ok, if this project belongs to the logged-in user or they are collaborating
				// no user --> check participant
				if (usernameOpt.isEmpty() || !project.visibleFor(usernameOpt.get())) {
					// try to find a participant
					String invite_token = session(request, ParticipantAuth.PARTICIPANT_ID);
					if (!nnne(invite_token)) {
						if (isWebAsset(filePath)) {
							return unauthorized("Authentication required.");
						}
						return framedPage ? notFoundPageResponse
								: redirectToDSResponse.addingToSession(request, "error",
										"Please log in to access the dataset.");
					}

					// check participant
					long participant_id = tokenResolverUtil.getParticipantIdFromParticipationToken(invite_token);
					if (participant_id < 0) {
						if (isWebAsset(filePath)) {
							return unauthorized("Authentication required.");
						}
						return framedPage ? notFoundPageResponse
								: redirectToProjectResponse.addingToSession(request, "error",
										"Please log in to access the dataset.");
					}

					// check participant is part of project
					Participant participant = Participant.find.byId(participant_id);
					if (participant == null || !project.hasParticipant(participant)) {
						if (isWebAsset(filePath)) {
							return unauthorized("Authentication required.");
						}
						return framedPage ? notFoundPageResponse
								: redirectToProjectResponse.addingToSession(request, "error",
										"Please log in to access the dataset.");
					}
				}
			}

			CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(ds);

			// Determine target file: if empty, resolve configured or default entry point
			String targetFile = filePath != null ? filePath : "";
			if (targetFile.equals("")) {
				String entryPointFile = ds.configuration(Dataset.WEB_ACCESS_ENTRY, "");
				if (entryPointFile.isEmpty()) {
					if (cpds.getFile("index.html").isPresent()) {
						entryPointFile = "index.html";
					} else if (cpds.getFile("index.md").isPresent()) {
						entryPointFile = "index.md";
					}
				}
				targetFile = entryPointFile;
			}

			if (targetFile.isEmpty()) {
				// no entry points present
				if (usernameOpt.isPresent()) {
					return notFound(views.html.datasets.complete.web.render(project, ds,
							"No entry point (index.html or index.md) available or configured."));
				} else {
					return framedPage ? notFoundPageResponse
							: redirectToProjectResponse.addingToSession(request, "error",
									"No content available at this point.");
				}
			}

			// ensure we have a decoded and validated file name
			final String filename = extractSafeFileName(targetFile);
			if (filename == null || filename.isEmpty()) {
				return notFound("Invalid path.");
			}
			final String lowerFilename = filename.toLowerCase();

			// For HTML/Markdown pages: redirect to tokenized route so opaque sandboxed frames can load subresources
			// without cookies
			if (lowerFilename.endsWith(".html") || lowerFilename.endsWith(".htm") || lowerFilename.endsWith(".md")
					|| lowerFilename.endsWith(".markdown")) {
				String publicToken = ds.getEffectiveWebToken();
				if (!publicToken.isEmpty()) {
					if (!utils.conf.ConfigurationUtils.getWebProxyBaseUrl().isEmpty()) {
						return redirect(utils.DatasetUtils.getWebUrl(publicToken, request, filename));
					}
					String viewParam = "tab".equalsIgnoreCase(request.getQueryString("view")) ? "?view=tab" : "";
					return redirect(routes.DatasetsController.webToken(publicToken, filename).url() + viewParam);
				}
				String viewerToken = tokenResolverUtil.createViewerToken(id,
						System.currentTimeMillis() + TokenResolverUtil.VIEWER_TOKEN_VALIDITY_MS);
				if (!utils.conf.ConfigurationUtils.getWebProxyBaseUrl().isEmpty()) {
					return redirect(utils.DatasetUtils.getWebUrl(viewerToken, request, filename));
				}
				String viewParam = "tab".equalsIgnoreCase(request.getQueryString("view")) ? "?view=tab" : "";
				return redirect(routes.DatasetsController.webViewer(viewerToken, filename).url() + viewParam);
			}

			// request the file
			Optional<File> requestedFile = cpds.getFile(filename);
			// file does not exist
			if (!requestedFile.isPresent()) {
				if (isWebAsset(filename)) {
					return notFound("Asset not found: " + filename);
				}
				if (usernameOpt.isPresent()) {
					return framedPage ? notFoundPageResponse
							: notFound(views.html.datasets.complete.web.render(project, ds, "File not found."));
				} else {
					return framedPage ? notFoundPageResponse
							: redirectToProjectResponse.addingToSession(request, "error",
									"No content available at this point.");
				}
			}

			// check the file for special website properties
			File file = requestedFile.get();
			String mimeType = getWebAssetMimeType(filename, file);
			Result res = ok(file).as(mimeType).withHeader("X-Content-Type-Options", "nosniff")
					.withHeader("Access-Control-Allow-Origin", "*")
					.withHeader("Content-Security-Policy", WEB_CSP_HEADER);
			if (lowerFilename.endsWith(".min.js") || lowerFilename.endsWith(".min.css")) {
				return res.withHeader("Cache-Control", "max-age=3600");
			} else if (lowerFilename.endsWith(".js") || lowerFilename.endsWith(".css")) {
				return res.withHeader("Cache-Control", "max-age=60");
			} else if (FileTypeUtils.looksLikeImageFile(file) || lowerFilename.endsWith(".woff")
					|| lowerFilename.endsWith(".woff2") || lowerFilename.endsWith(".ttf")
					|| lowerFilename.endsWith(".otf")) {
				return res.withHeader("Cache-Control", "max-age=3600");
			} else {
				return res;
			}
		}, dbExecutor());
	}

	/**
	 * canonical token URL format
	 * 
	 * @param request
	 * @param webToken
	 * @param filepath
	 * @return
	 */
	public CompletionStage<Result> webToken(Request request, String webToken, String filepath) {

		// high-load possibility, wrap in CompletableFuture
		return CompletableFuture.supplyAsync(() -> {

			if (filepath != null && !filepath.isEmpty() && extractSafeFileName(filepath) == null) {
				return notFound("Invalid path.");
			}

			String rawToken = webToken != null ? webToken.trim() : "";
			String decodedToken = rawToken;
			if (rawToken.contains("%")) {
				try {
					decodedToken = java.net.URLDecoder.decode(rawToken, StandardCharsets.UTF_8);
				} catch (Exception ignored) {
				}
			}

			// try to resolve the token to the dataset id algorithmically
			long id = tokenResolverUtil.getDatasetIdFromToken(rawToken);
			if (id <= 0 && !decodedToken.equals(rawToken)) {
				id = tokenResolverUtil.getDatasetIdFromToken(decodedToken);
			}
			// try with trailing slash stripped
			if (id <= 0 && rawToken.endsWith("/")) {
				id = tokenResolverUtil.getDatasetIdFromToken(rawToken.replaceAll("/+$", ""));
			}
			if (id <= 0 && decodedToken.endsWith("/")) {
				id = tokenResolverUtil.getDatasetIdFromToken(decodedToken.replaceAll("/+$", ""));
			}
			// try without path ending as fallback
			if (id <= 0 && rawToken.contains("/")) {
				id = tokenResolverUtil.getDatasetIdFromToken(rawToken.replaceAll("[/].*", ""));
			}
			if (id <= 0 && decodedToken.contains("/")) {
				id = tokenResolverUtil.getDatasetIdFromToken(decodedToken.replaceAll("[/].*", ""));
			}

			// check if token is an ephemeral viewer token
			TokenResolverUtil.ViewerTokenInfo viewerInfo = null;
			if (id <= 0) {
				viewerInfo = tokenResolverUtil.resolveViewerToken(rawToken);
				if (viewerInfo == null && !decodedToken.equals(rawToken)) {
					viewerInfo = tokenResolverUtil.resolveViewerToken(decodedToken);
				}
				if (viewerInfo == null && rawToken.endsWith("/")) {
					viewerInfo = tokenResolverUtil.resolveViewerToken(rawToken.replaceAll("/+$", ""));
				}
				if (viewerInfo == null && decodedToken.endsWith("/")) {
					viewerInfo = tokenResolverUtil.resolveViewerToken(decodedToken.replaceAll("/+$", ""));
				}
				if (viewerInfo == null && rawToken.contains("/")) {
					viewerInfo = tokenResolverUtil.resolveViewerToken(rawToken.replaceAll("[/].*", ""));
				}
				if (viewerInfo == null && decodedToken.contains("/")) {
					viewerInfo = tokenResolverUtil.resolveViewerToken(decodedToken.replaceAll("[/].*", ""));
				}
				if (viewerInfo != null) {
					if (viewerInfo.isExpired()) {
						logger.warn("[webToken 403] Viewer token expired");
						return forbidden("Viewer token expired.");
					}
					id = viewerInfo.getDatasetId();
				}
			}

			if (id <= 0) {
				logger.warn("[webToken 404] Could not decrypt token to dataset ID");
				return notFound();
			}

			String canonicalToken = !decodedToken.isEmpty() ? decodedToken : rawToken;
			canonicalToken = canonicalToken.replaceAll("/+$", "");
			if (canonicalToken.contains("/")) {
				canonicalToken = canonicalToken.replaceAll("[/].*", "");
			}
			String webTokenStr = canonicalToken;

			// check if project exists
			Dataset ds = Dataset.find.byId(id);
			if (ds == null) {
				logger.warn("[webToken 404] Dataset ID {} not found in database", id);
				return notFound();
			}

			// check data set type
			if (!ds.getDsType().equals(DatasetType.COMPLETE)) {
				logger.warn("[webToken 404] Dataset ID {} dsType {} is not COMPLETE", id, ds.getDsType());
				return notFound();
			}

			Optional<String> usernameOpt = getAuthenticatedUserName(request);

			if (viewerInfo == null) {
				// check token existence and correctness against effective web token
				String effectiveWebToken = ds.getEffectiveWebToken();
				boolean tokenMatches = !effectiveWebToken.isEmpty()
						&& (tokenResolverUtil.isTokenMatch(rawToken, effectiveWebToken)
								|| tokenResolverUtil.isTokenMatch(decodedToken, effectiveWebToken));
				if (!tokenMatches) {
					logger.warn("[webToken 404] Token mismatch for dataset {}", id);
					return notFound();
				}

				// check project
				Project project = ds.getProject();
				project.refresh();

				// abort if there is no user logged in, or the project does not belong to the logged-in user or they are
				// collaborating, AND web access token is not set
				if ((usernameOpt.isEmpty() || !project.editableBy(usernameOpt.get())) && !ds.hasWebOrPublicToken()) {
					return redirect(HOME).addingToSession(request, "error",
							"Website not accessible for guests at the moment.");
				}
			} else {
				// Valid ephemeral viewer token presented
				Project project = ds.getProject();
				project.refresh();
			}

			CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(ds);

			// treatment of index or missing filename
			if (filepath == null || filepath.equals("")) {

				// first check whether we have a configured entry point
				String entryPointFile = ds.configuration(Dataset.WEB_ACCESS_ENTRY, "");
				if (!entryPointFile.isEmpty()) {
					return redirect(routes.DatasetsController.webToken(webTokenStr, entryPointFile));
				}

				// if there is no entry point, we try default entry points: index.html
				Optional<File> htmlIndexFile = cpds.getFile("index.html");
				if (htmlIndexFile.isPresent()) {
					return redirect(routes.DatasetsController.webToken(webTokenStr, "index.html"));
				}

				// if there is no entry point, we try default entry points: index.md
				Optional<File> mdIndexFile = cpds.getFile("index.md");
				if (mdIndexFile.isPresent()) {
					return redirect(routes.DatasetsController.webToken(webTokenStr, "index.md"));
				}

				// no index files present
				return usernameOpt.isEmpty() ? notFound()
						: redirect(LANDING).addingToSession(request, "error", "No content available at this point.");
			}

			// remove path from filename safely
			final String filename = extractSafeFileName(filepath);
			if (filename == null || filename.isEmpty()) {
				return notFound("Invalid path.");
			}

			// request the file
			Optional<File> requestedFile = cpds.getFile(filename);
			// file does not exist
			if (!requestedFile.isPresent()) {
				return notFound(isWebAsset(filename) ? "Asset not found: " + filename : "File not found.");
			}

			// check the file for special website properties
			File file = requestedFile.get();
			String lowerFilename = file.getName().toLowerCase();
			if ("tab".equalsIgnoreCase(request.getQueryString("view")) && (lowerFilename.endsWith(".html")
					|| lowerFilename.endsWith(".htm") || lowerFilename.endsWith(".md")
					|| lowerFilename.endsWith(".markdown"))) {
				if (!utils.conf.ConfigurationUtils.getWebProxyBaseUrl().isEmpty()) {
					return redirect(utils.DatasetUtils.getWebUrl(rawToken, request, filename));
				}
				return renderSandboxedShell(request, ds, filename, file, "/web/" + webTokenStr + "/");
			}
			if ((lowerFilename.endsWith(".md") || lowerFilename.endsWith(".markdown")) && file.length() < 1024 * 1024) {
				// read file contents
				try {
					String contents = new String(Files.readAllBytes(Paths.get(file.getAbsolutePath())));
					return ok(
							views.html.datasets.complete.webmdStandalone.render(ds, FormMarkdown.renderHtml(contents)))
							.as("text/html; charset=utf-8").withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				} catch (IOException e) {
					// log and return the file safely as plain text
					logger.error("Markdown transformation failed: " + file.getAbsolutePath());
					return ok(file).as("text/plain; charset=utf-8")
							.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				}
			} else if (lowerFilename.endsWith(".html") || lowerFilename.endsWith(".htm")) {
				String bridgedHtml = PlaygroundBridgeUtil.injectHtmlBridge(file);
				if (bridgedHtml != null) {
					return ok(bridgedHtml).as("text/html; charset=utf-8")
							.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				}
				return ok(file).as("text/html; charset=utf-8")
						.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
						.withHeader("X-Content-Type-Options", "nosniff");
			} else {
				String mimeType = getWebAssetMimeType(filename, file);
				Result res = ok(file).as(mimeType).withHeader("X-Content-Type-Options", "nosniff")
						.withHeader("Access-Control-Allow-Origin", "*")
						.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER);
				if (lowerFilename.endsWith(".min.js") || lowerFilename.endsWith(".min.css")) {
					return res.withHeader("Cache-Control", "max-age=3600");
				} else if (lowerFilename.endsWith(".js") || lowerFilename.endsWith(".css")) {
					return res.withHeader("Cache-Control", "max-age=60");
				} else if (FileTypeUtils.looksLikeImageFile(file) || lowerFilename.endsWith(".woff")
						|| lowerFilename.endsWith(".woff2") || lowerFilename.endsWith(".ttf")
						|| lowerFilename.endsWith(".otf")) {
					return res.withHeader("Cache-Control", "max-age=3600");
				} else {
					return res;
				}
			}
		}, dbExecutor());
	}

	/**
	 * canonical ephemeral viewer token URL format
	 * 
	 * @param request
	 * @param token
	 * @param filepath
	 * @return
	 */
	public CompletionStage<Result> webViewer(Request request, String token, String filepath) {

		// high-load possibility, wrap in CompletableFuture
		return CompletableFuture.supplyAsync(() -> {

			if (filepath != null && !filepath.isEmpty() && extractSafeFileName(filepath) == null) {
				return notFound("Invalid path.");
			}

			String rawToken = token != null ? token.trim() : "";
			String decodedToken = rawToken;
			if (rawToken.contains("%")) {
				try {
					decodedToken = java.net.URLDecoder.decode(rawToken, StandardCharsets.UTF_8);
				} catch (Exception ignored) {
				}
			}

			TokenResolverUtil.ViewerTokenInfo tokenInfo = tokenResolverUtil.resolveViewerToken(rawToken);
			if (tokenInfo == null && !decodedToken.equals(rawToken)) {
				tokenInfo = tokenResolverUtil.resolveViewerToken(decodedToken);
			}
			if (tokenInfo == null && rawToken.endsWith("/")) {
				tokenInfo = tokenResolverUtil.resolveViewerToken(rawToken.replaceAll("/+$", ""));
			}
			if (tokenInfo == null && decodedToken.endsWith("/")) {
				tokenInfo = tokenResolverUtil.resolveViewerToken(decodedToken.replaceAll("/+$", ""));
			}
			if (tokenInfo == null && rawToken.contains("/")) {
				tokenInfo = tokenResolverUtil.resolveViewerToken(rawToken.replaceAll("[/].*", ""));
			}
			if (tokenInfo == null && decodedToken.contains("/")) {
				tokenInfo = tokenResolverUtil.resolveViewerToken(decodedToken.replaceAll("[/].*", ""));
			}
			if (tokenInfo == null) {
				logger.warn("[webViewer 403] Invalid viewer token presented");
				return forbidden("Invalid viewer token.");
			}

			String canonicalToken = !decodedToken.isEmpty() ? decodedToken : rawToken;
			canonicalToken = canonicalToken.replaceAll("/+$", "");
			if (canonicalToken.contains("/")) {
				canonicalToken = canonicalToken.replaceAll("[/].*", "");
			}
			String viewerTokenStr = canonicalToken;

			// If token has expired:
			if (tokenInfo.isExpired()) {
				if (isWebAsset(filepath)) {
					return forbidden("Viewer token expired.");
				}
				// Auto-renewal redirect for HTML page requests / entry points
				return redirect(routes.DatasetsController.web(tokenInfo.getDatasetId(), filepath));
			}

			long id = tokenInfo.getDatasetId();

			// check if project exists
			Dataset ds = Dataset.find.byId(id);
			if (ds == null) {
				return notFound();
			}

			// check data set type
			if (!ds.getDsType().equals(DatasetType.COMPLETE)) {
				return notFound();
			}

			// check project
			Project project = ds.getProject();
			project.refresh();

			CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(ds);

			// treatment of index or missing filename
			if (filepath == null || filepath.equals("")) {

				// first check whether we have a configured entry point
				String entryPointFile = ds.configuration(Dataset.WEB_ACCESS_ENTRY, "");
				if (!entryPointFile.isEmpty()) {
					return redirect(routes.DatasetsController.webViewer(viewerTokenStr, entryPointFile));
				}

				// if there is no entry point, we try default entry points: index.html
				Optional<File> htmlIndexFile = cpds.getFile("index.html");
				if (htmlIndexFile.isPresent()) {
					return redirect(routes.DatasetsController.webViewer(viewerTokenStr, "index.html"));
				}

				// if there is no entry point, we try default entry points: index.md
				Optional<File> mdIndexFile = cpds.getFile("index.md");
				if (mdIndexFile.isPresent()) {
					return redirect(routes.DatasetsController.webViewer(viewerTokenStr, "index.md"));
				}

				// no index files present
				return notFound();
			}

			// remove path from filename safely
			final String filename = extractSafeFileName(filepath);
			if (filename == null || filename.isEmpty()) {
				return notFound("Invalid path.");
			}

			// request the file
			Optional<File> requestedFile = cpds.getFile(filename);
			// file does not exist
			if (!requestedFile.isPresent()) {
				return notFound(isWebAsset(filename) ? "Asset not found: " + filename : "File not found.");
			}

			// check the file for special website properties
			File file = requestedFile.get();
			String lowerFilename = file.getName().toLowerCase();
			if ("tab".equalsIgnoreCase(request.getQueryString("view")) && (lowerFilename.endsWith(".html")
					|| lowerFilename.endsWith(".htm") || lowerFilename.endsWith(".md")
					|| lowerFilename.endsWith(".markdown"))) {
				if (!utils.conf.ConfigurationUtils.getWebProxyBaseUrl().isEmpty()) {
					return redirect(utils.DatasetUtils.getWebUrl(viewerTokenStr, request, filename));
				}
				return renderSandboxedShell(request, ds, filename, file, "/web/view/" + viewerTokenStr + "/");
			}
			if ((lowerFilename.endsWith(".md") || lowerFilename.endsWith(".markdown")) && file.length() < 1024 * 1024) {
				// read file contents
				try {
					String contents = new String(Files.readAllBytes(Paths.get(file.getAbsolutePath())));
					return ok(
							views.html.datasets.complete.webmdStandalone.render(ds, FormMarkdown.renderHtml(contents)))
							.as("text/html; charset=utf-8").withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				} catch (IOException e) {
					// log and return the file safely as plain text
					logger.error("Markdown transformation failed: " + file.getAbsolutePath());
					return ok(file).as("text/plain; charset=utf-8")
							.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				}
			} else if (lowerFilename.endsWith(".html") || lowerFilename.endsWith(".htm")) {
				String bridgedHtml = PlaygroundBridgeUtil.injectHtmlBridge(file);
				if (bridgedHtml != null) {
					return ok(bridgedHtml).as("text/html; charset=utf-8")
							.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
							.withHeader("X-Content-Type-Options", "nosniff");
				}
				return ok(file).as("text/html; charset=utf-8")
						.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER)
						.withHeader("X-Content-Type-Options", "nosniff");
			} else {
				String mimeType = getWebAssetMimeType(filename, file);
				Result res = ok(file).as(mimeType).withHeader("X-Content-Type-Options", "nosniff")
						.withHeader("Access-Control-Allow-Origin", "*")
						.withHeader("Content-Security-Policy", WEB_TOKEN_CSP_HEADER);
				if (lowerFilename.endsWith(".min.js") || lowerFilename.endsWith(".min.css")) {
					return res.withHeader("Cache-Control", "max-age=3600");
				} else if (lowerFilename.endsWith(".js") || lowerFilename.endsWith(".css")) {
					return res.withHeader("Cache-Control", "max-age=60");
				} else if (FileTypeUtils.looksLikeImageFile(file) || lowerFilename.endsWith(".woff")
						|| lowerFilename.endsWith(".woff2") || lowerFilename.endsWith(".ttf")
						|| lowerFilename.endsWith(".otf")) {
					return res.withHeader("Cache-Control", "max-age=3600");
				} else {
					return res;
				}
			}
		}, dbExecutor());
	}

	@Authenticated(UserAuth.class)
	@AddCSRFToken
	public Result webEntryPointSelection(Request request, Long id) {
		Person user = getAuthenticatedUserOrReturn(request, forbidden());

		// find dataset and check access
		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !user.canEdit(ds.getProject())) {
			return forbidden();
		}

		// list files to choose an entry point from
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(ds);
		List<TimedMedia> files = cpds.getFiles();
		return ok(views.html.elements.dataset.config.outletWebAccessEntryPoint.render(ds, files, csrfToken(request)));
	}

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result saveWebEntryPointSelection(Request request, Long id) {
		Person user = getAuthenticatedUserOrReturn(request, forbidden());

		// find dataset and check access
		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !user.canEdit(ds.getProject())) {
			return forbidden();
		}

		// parse input and check if an entrypoint or -1 were given
		DynamicForm df = formFactory.form().bindFromRequest(request);
		Optional<Object> filename = df.value("filename");
		if (filename.isEmpty()) {
			return badRequest();
		}

		// we set the entry point here:
		// entrypoint -1 means no or default entry point
		String selectedEntryPoint = filename.get().toString();
		ds.getConfiguration().put(Dataset.WEB_ACCESS_ENTRY, selectedEntryPoint.equals("-1") ? "" : selectedEntryPoint);
		ds.update();

		return noContent();
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public CompletionStage<Result> timeseries(Request request, Long id) {

		// check if project exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return notFoundCS("");
		}

		// check project
		Project project = ds.getProject();
		project.refresh();

		// only show if user is owner or
		Optional<Person> user = getAuthenticatedUser(request);
		if (!user.isPresent()) {
			if (!project.isPublicProject()) {
				return forbiddenCS("");
			}
		} else {
			// check ownership
			if (!project.visibleFor(user.get())) {
				return forbiddenCS("");
			}
		}

		// don't do this for linked datasets
		if (ds.getDsType() == DatasetType.LINKED) {
			return notFoundCS("");
		}

		return ((AbstractDSController) timeseriesDSController).timeseries(request, ds.getId()).exceptionally((e) -> {
			return ok("");
		});
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result resetDataset(Request request, Long id) {
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "Dataset not found.");
		}

		String username = getAuthenticatedUserNameOrReturn(request,
				redirect(HOME).addingToSession(request, "error", "This action is not permitted for you."));
		Project p = Project.find.byId(ds.getProject().getId());
		if (p == null || !p.editableBy(username)) {
			return redirect(HOME).addingToSession(request, "error", "This action is not permitted for you.");
		}

		// reset the extension column names for the dataset
		ds.getConfiguration().put(Dataset.DATA_PROJECTION, "");
		ds.update();

		// reset data
		LinkedDS lds = datasetConnector.getDatasetDS(ds);
		lds.resetDataset();

		// reset wearables
		if (ds.getDsType() == DatasetType.FITBIT || ds.getDsType() == DatasetType.GOOGLEFIT) {
			for (Wearable w : ds.getProject().getWearables()) {
				w.resetExpiry();
			}

			LabNotesEntry.log(Wearable.class, LabNotesEntryType.DELETE,
					"Expiry of the wearables in the project, " + ds.getProject().getName() + ", are reset.", p);
		}

		LabNotesEntry.log(Dataset.class, LabNotesEntryType.DELETE, "Dataset," + ds.getName() + ", is reset.", p);

		return redirect(routes.DatasetsController.view(id)).addingToSession(request, "message", "Dataset was reset.");
	}

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result selectiveDeleteDataset(Request request, Long id) {
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "Dataset not found.");
		}

		String username = getAuthenticatedUserNameOrReturn(request,
				redirect(HOME).addingToSession(request, "error", "This action is not permitted for you."));
		Project p = Project.find.byId(ds.getProject().getId());
		if (p == null || !p.editableBy(username)) {
			return redirect(HOME).addingToSession(request, "error", "This action is not permitted for you.");
		}

		DynamicForm df = formFactory.form().bindFromRequest(request);
		String columnName = df.get("columnName");
		String value = df.get("value");

		if (columnName == null || value == null || columnName.isEmpty() || value.isEmpty()) {
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Invalid input for selective delete.");
		}

		// check if the columnName is the ID column and if the value needs to be resolved from refId to ID
		String idColumn = ds.getIdColumnType();
		if (columnName.equals(idColumn)) {
			// resolve refId to Long ID
			if ("device_id".equals(idColumn)) {
				Device d = Device.find.query().where().eq("refId", value).findOne();
				if (d != null) {
					value = d.getId().toString();
				}
			} else if ("wearable_id".equals(idColumn)) {
				Wearable w = Wearable.find.query().where().eq("refId", value).findOne();
				if (w != null) {
					value = w.getId().toString();
				}
			} else if ("participant_id".equals(idColumn)) {
				Participant part = Participant.find.query().where().eq("refId", value).findOne();
				if (part != null) {
					value = part.getId().toString();
				}
			}
		}

		LinkedDS lds = datasetConnector.getDatasetDS(ds);
		int rows = lds.selectiveDelete(columnName, value);

		if (rows >= 0) {
			LabNotesEntry.log(Dataset.class, LabNotesEntryType.DELETE, "Dataset, " + ds.getName()
					+ ", selective delete: " + columnName + " = " + value + " (" + rows + " rows).", p);
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "message",
					"Successfully deleted " + rows + " rows.");
		} else {
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "error",
					"An error occurred while deleting data.");
		}
	}

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result selectiveDeleteDatasetByTime(Request request, Long id) {
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "Dataset not found.");
		}

		String username = getAuthenticatedUserNameOrReturn(request,
				redirect(HOME).addingToSession(request, "error", "This action is not permitted for you."));
		Project p = Project.find.byId(ds.getProject().getId());
		if (p == null || !p.editableBy(username)) {
			return redirect(HOME).addingToSession(request, "error", "This action is not permitted for you.");
		}

		DynamicForm df = formFactory.form().bindFromRequest(request);
		String startStr = df.get("start");
		String endStr = df.get("end");

		long start = -1L;
		long end = -1L;

		try {
			if (startStr != null && !startStr.trim().isEmpty()) {
				start = Long.parseLong(startStr);
			}
			if (endStr != null && !endStr.trim().isEmpty()) {
				end = Long.parseLong(endStr);
			}
		} catch (NumberFormatException e) {
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Invalid input for selective delete by time.");
		}

		if (start < 0 && end < 0) {
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "error",
					"Invalid input for selective delete by time.");
		}

		LinkedDS lds = datasetConnector.getDatasetDS(ds);
		int rows = lds.selectiveDeleteByTime(start, end);

		if (rows >= 0) {
			LabNotesEntry.log(
					Dataset.class, LabNotesEntryType.DELETE, "Dataset, " + ds.getName()
							+ ", selective delete by time: start=" + start + ", end=" + end + " (" + rows + " rows).",
					p);
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "message",
					"Successfully deleted " + rows + " rows.");
		} else {
			return redirect(routes.DatasetsController.view(id)).addingToSession(request, "error",
					"An error occurred while deleting data.");
		}
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result configure(Request request, Long id, String key, String value) {
		String username = getAuthenticatedUserNameOrReturn(request, redirect(HOME));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME);
		}

		Project p = ds.getProject();
		p.refresh();
		if (!p.editableBy(username)) {
			return redirect(HOME);
		}

		// validate the data for the key
		AbstractValidator configurationValidator = Validators.get(key);
		if (!configurationValidator.validate(value)) {
			return badRequest(configurationValidator.explainNo(key, value));
		}

		// configure something
		ds.getConfiguration().put(key, value);
		ds.update();
		datasetUpdateQueue.enqueue(ds);

		LabNotesEntry.log(Dataset.class, LabNotesEntryType.CONFIGURE, "Dataset configured", p);

		// redirect to datasets view if value is empty (we are deleting a configuration), otherwise just ok back
		return value.isEmpty() ? redirect(routes.DatasetsController.view(id)) : ok();
	}

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result configurePost(Request request, Long id, String key) {
		String username = getAuthenticatedUserNameOrReturn(request, redirect(HOME));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME);
		}

		Project p = ds.getProject();
		p.refresh();
		if (!p.editableBy(username)) {
			return redirect(HOME);
		}

		String value = request.body().asText();
		if (value == null) {
			value = "";
		}

		// validate the data for the key (DF-28)
		AbstractValidator configurationValidator = Validators.get(key);
		if (!configurationValidator.validate(value)) {
			return badRequest(configurationValidator.explainNo(key, value));
		}

		// configure something
		ds.getConfiguration().put(key, value);
		ds.update();
		datasetUpdateQueue.enqueue(ds);

		LabNotesEntry.log(Dataset.class, LabNotesEntryType.CONFIGURE, "Dataset configured", p);

		return ok();
	}

	@Authenticated(UserAuth.class)
	@RequireCSRFCheck
	public Result configureWithToken(Request request, Long id, String key) {
		String username = getAuthenticatedUserNameOrReturn(request, redirect(HOME));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME);
		}

		Project p = ds.getProject();
		p.refresh();
		if (!p.editableBy(username)) {
			return redirect(HOME);
		}

		if (Dataset.PUBLIC_ACCESS_TOKEN.equals(key) && !ds.getConfiguration().containsKey(Dataset.WEB_ACCESS_TOKEN)) {
			// Ensure generating a PUBLIC_ACCESS_TOKEN does not implicitly publish the dataset as a website
			// If a legacy website is already live, preserve its token under WEB_ACCESS_TOKEN
			if (ds.isWebsiteLive()) {
				String existingWebToken = ds.getEffectiveWebToken();
				if (!existingWebToken.isEmpty()) {
					ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, existingWebToken);
				} else {
					ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "");
				}
			} else {
				ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "");
			}
		}

		// configure the dataset with key and token
		ds.getConfiguration().put(key, tokenResolverUtil.getDatasetToken(ds.getId()));
		if (Dataset.WEB_ACCESS_TOKEN.equals(key)
				&& ds.configuration(Dataset.PUBLIC_ACCESS_TOKEN, "").trim().isEmpty()) {
			// Provision a distinct PUBLIC_ACCESS_TOKEN so Starboard notebooks have a dedicated download token
			ds.getConfiguration().put(Dataset.PUBLIC_ACCESS_TOKEN, tokenResolverUtil.getDatasetToken(ds.getId()));
		}
		ds.update();
		datasetUpdateQueue.enqueue(ds);

		LabNotesEntry.log(Dataset.class, LabNotesEntryType.CONFIGURE, "Dataset configured", p);

		// redirect to dataset view
		return redirect(routes.DatasetsController.view(id));
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * checks whether the project license needs to be accepted and was already accepted (cookie as evidence)
	 * 
	 * @param username
	 * @param project
	 * @return true if the license to be first accepted
	 */
	protected boolean acceptLicenseFirst(Request request, String username, Project project) {
		if (username == null || (!project.belongsTo(username) && !project.collaboratesWith(username)
				&& !project.subscribedBy(username))) {
			// check whether license was accepted first
			String licenseAccepted = session(request, "license_p_" + project.getId());
			return !nnne(licenseAccepted);
		}
		return false;
	}

	/**
	 * return the number of other datasets this channel is used for the same target
	 * 
	 * @param id
	 * @param targetChannel
	 * @param channelName
	 * @return
	 */
	@Authenticated(UserAuth.class)
	public Result hasOOCSIChannel(long id, String targetChannel, String channelName) {

		// check channel name and also the targetChannel
		if (!nnne(channelName) || !(nss(targetChannel).equals(OOCSIService.OOCSI_CHANNEL)
				|| nss(targetChannel).equals(OOCSIService.OOCSI_SERVICE)
				|| nss(targetChannel).equals(OOCSIStreamOutService.OOCSI_OUTPUT))) {
			return ok("");
		}

		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return ok("");
		}

		// check in-memory OOCSI subscriptions and registered services
		int count = oocsiService.countSubscriptions(channelName, ds.getId());
		if (count == 0) {
			return ok("");
		}

		return ok(count + "");
	}

	/**
	 *
	 * @param request
	 * @return
	 */
	@Authenticated(UserAuth.class)
	@AddCSRFToken
	public Result duplicate(Request request, Long id) {
		// only continue if user is logged in
		Person user = getAuthenticatedUserOrReturn(request, redirect(controllers.routes.HomeController.login("", ""))
				.addingToSession(request, AbstractAsyncController.REDIRECT_URL, request.path()));

		// check if dataset exists
		Dataset ds = Dataset.find.byId(id);
		if (ds == null) {
			return redirect(HOME).addingToSession(request, "error", "Dataset is not available.");
		}

		Project project = ds.getProject();
		if (project == null || !project.editableBy(user)) {
			return redirect(HOME).addingToSession(request, "error",
					"You don't have permissions for this action. Need to be the owner or a collaborator of the project.");
		}

		// redirect to the right data set
		switch (ds.getDsType()) {
		case IOT:
		case TIMESERIES:
			return timeseriesDSController.duplicate(request, id);
		case ENTITY:
			return entityDSController.duplicate(request, id);
		case ANNOTATION:
			return annotationDSController.duplicate(request, id);
		case DIARY:
			return diaryDSController.duplicate(request, id);
		case FORM:
			return formDSController.duplicate(request, id);
		case SURVEY:
			return surveyDSController.duplicate(request, id);
		case COMPLETE:
			return completeDSController.duplicate(request, id);
		// case LINKED:
		// return linkedDSController.duplicate(request, id);
		// case ES:
		// return expSamplingDSController.duplicate(request, id);
		case MOVEMENT:
			return movementDSController.duplicate(request, id);
		case MEDIA:
			return mediaDSController.duplicate(request, id);
		case FITBIT:
			return fitbitDSController.duplicate(request, id);
		default:
			return redirect(routes.ProjectsController.view(project.getId()));
		}
	}

	/**
	 * generate Javascript routes resource
	 *
	 * @param request
	 * @return
	 */
	public Result jsRoutes(Request request) {
		return ok(JavaScriptReverseRouter.create("jsRoutes", "jQuery.ajax", request.host(),
				routes.javascript.DatasetsController.configure(), //
				routes.javascript.DatasetsController.configurePost(), //
				routes.javascript.DatasetsController.download(), //
				routes.javascript.DatasetsController.downloadJson(), //
				routes.javascript.DatasetsController.downloadPublic(), //
				routes.javascript.DatasetsController.web(), //
				routes.javascript.DatasetsController.hasOOCSIChannel(), //
				routes.javascript.UsersController.setState(), //
				routes.javascript.ClustersController.view(), //
				routes.javascript.ClustersController.rename(), //
				routes.javascript.ClustersController.addDevice(), //
				routes.javascript.ClustersController.removeDevice(), //
				routes.javascript.ClustersController.addWearable(), //
				routes.javascript.ClustersController.removeWearable(), //
				routes.javascript.ClustersController.addParticipant(), //
				routes.javascript.ClustersController.removeParticipant(), //
				controllers.api2.routes.javascript.AuthApiController.generate(), //
				controllers.tools.routes.javascript.ActorController.execute(), //
				controllers.tools.routes.javascript.ActorController.save(), //
				controllers.tools.routes.javascript.ActorController.install(), //
				controllers.tools.routes.javascript.ActorController.log(), //
				controllers.tools.routes.javascript.ActorController.fileList(), //
				controllers.tools.routes.javascript.ActorController.file(), //
				controllers.tools.routes.javascript.DataExportController.data(), //
				controllers.tools.routes.javascript.DataExportController.save(), //
				controllers.api.routes.javascript.AnnotationDSController.record(), //
				controllers.api.routes.javascript.AnnotationDSController.recordForProject(), //
				controllers.api.routes.javascript.CompleteDSController.saveFile(), //
				controllers.api.routes.javascript.CompleteDSController.downloadFile(), //
				controllers.api.routes.javascript.CompleteDSController.importFileMe(), //
				controllers.api.routes.javascript.CompleteDSController.importStatus(), //
				controllers.api.routes.javascript.EntityDSController.addItem(), //
				controllers.api.routes.javascript.EntityDSController.getItem(), //
				controllers.api.routes.javascript.EntityDSController.updateItem(), //
				controllers.api.routes.javascript.EntityDSController.deleteItem(), //
				controllers.api.routes.javascript.EntityDSController.getItems(), //
				controllers.api.routes.javascript.EntityDSController.getItemsNested(), //
				controllers.api.routes.javascript.EntityDSController.getItemsMatching(), //
				controllers.api.routes.javascript.TimeseriesDSController.getItemsNested(), //
				controllers.api.routes.javascript.FitbitDSController.heartrate(), //
				controllers.api.routes.javascript.FormDSController.transform(), //
				controllers.api.routes.javascript.SurveyDSController.transform(), //
				controllers.api.routes.javascript.GoogleFitDSController.heartrate() //

		)).as(MimeTypes.JAVASCRIPT);
	}
}
