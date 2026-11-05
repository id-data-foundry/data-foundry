package controllers.tools;

import java.io.File;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.inject.Inject;

import controllers.AbstractAsyncController;
import controllers.auth.UserAuth;
import datasets.DatasetConnector;
import datasets.DatasetUpdateQueue;
import models.Dataset;
import models.DatasetType;
import models.LabNotesEntry;
import models.LabNotesEntry.LabNotesEntryType;
import models.Person;
import models.Project;
import models.ds.CompleteDS;
import models.vm.TimedMedia;
import play.data.DynamicForm;
import play.data.FormFactory;
import play.filters.csrf.AddCSRFToken;
import play.filters.csrf.RequireCSRFCheck;
import play.libs.Time.CronExpression;
import play.mvc.Http.MimeTypes;
import play.mvc.Http.Request;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import services.jsexecutor.JSActor;
import services.jsexecutor.JSExecutorService;
import utils.DataUtils;
import utils.StringUtils;

@Authenticated(UserAuth.class)
public class ActorController extends AbstractAsyncController {

	private final JSExecutorService jsExecService;
	private final FormFactory formFactory;
	private final DatasetConnector datasetConnector;
	private final DatasetUpdateQueue datasetUpdateQueue;

	@Inject
	public ActorController(JSExecutorService jsExecService, FormFactory formFactory, DatasetConnector datasetConnector,
			DatasetUpdateQueue datasetUpdateQueue) {
		this.jsExecService = jsExecService;
		this.formFactory = formFactory;
		this.datasetConnector = datasetConnector;
		this.datasetUpdateQueue = datasetUpdateQueue;
	}

	@AddCSRFToken
	public Result index(Request request) {
		Person user = getAuthenticatedUserOrReturn(request, redirect(LANDING));

		if (user.projects().size() + user.collaborations().size() == 0) {
			return redirect(controllers.routes.ProjectsController.index()).addingToSession(request, "message",
					"No project scripts to show.");
		}

		return ok(views.html.tools.actor.index.render(user, csrfToken(request)));
	}

	@RequireCSRFCheck
	public Result add(Request request, long id) {
		Person user = getAuthenticatedUserOrReturn(request, redirect(LANDING));

		DynamicForm df = formFactory.form().bindFromRequest(request);
		if (df == null) {
			return redirect(HOME).addingToSession(request, "error", "Expecting some data.");
		}

		// check project id, replace by form project id, if necessary
		if (id == -1l) {
			String projectId = nss(df.get("project"));
			id = DataUtils.parseLong(projectId);
		}
		if (id == -1l) {
			return redirect(HOME).addingToSession(request, "error", "Project id not valid.");
		}

		// scripts can be added by the project owner or collaborator
		Project p = Project.find.byId(id);
		if (p == null || !p.editableBy(user)) {
			return redirect(routes.ActorController.index());
		}

		String name = !nss(df.get("dataset_name")).isEmpty() ? nss(df.get("dataset_name")) : nss(df.get("name"));
		String rawDesc = df.get("description");
		String description = (rawDesc != null && !rawDesc.trim().isEmpty()) ? rawDesc : "Script dataset";

		// create new dataset for the actor
		Dataset ds = datasetConnector.create(name, DatasetType.COMPLETE, p, description,
				"Data Foundry scripting", null, df.get("license"));
		ds.setCollectorType(Dataset.ACTOR);
		ds.save();
		datasetUpdateQueue.enqueue(ds);

		// create actor
		jsExecService.addActor(ds);

		return redirect(routes.ActorController.view(ds.getId())).addingToSession(request, "message",
				"Script " + ds.getName() + " created in project " + p.getName());
	}

	private String extractCodeFromBody(Request request) {
		String text = request.body().asText();
		if (text != null && !text.isEmpty()) {
			return StringUtils.unscrambleTransport(nss(text));
		}
		if (request.body().asFormUrlEncoded() != null) {
			String[] vals = request.body().asFormUrlEncoded().get("code");
			if (vals != null && vals.length > 0) {
				return StringUtils.unscrambleTransport(nss(vals[0]));
			}
		}
		try {
			DynamicForm df = formFactory.form().bindFromRequest(request);
			if (df != null && df.get("code") != null) {
				return StringUtils.unscrambleTransport(nss(df.get("code")));
			}
		} catch (Exception e) {
			// ignore
		}
		return "";
	}

	@AddCSRFToken
	public Result view(Request request, long id) {
		Person user = getAuthenticatedUserOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(user.getEmail())) {
			return redirect(routes.ActorController.index());
		}

		return ok(views.html.tools.actor.view.render(user, ds, csrfToken(request)));
	}

	@RequireCSRFCheck
	public CompletionStage<Result> execute(Request request, long id) {

		String username = getAuthenticatedUserNameOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(username)) {
			return redirectCS(routes.ActorController.index());
		}

		// check actor
		JSActor actor = jsExecService.getTrialActor(ds.getId());
		if (actor == null) {
			// actor is not available, craete new one
			actor = jsExecService.addTrialActor(ds);
		}

		String code = extractCodeFromBody(request);

		LabNotesEntry.log(ActorController.class, LabNotesEntryType.DATA, "Script trial executed: " + ds.getName(),
				ds.getProject(), ds);

		final JSActor finalActor = actor;
		long start = System.currentTimeMillis();
		return CompletableFuture.supplyAsync(() -> finalActor.runTrial(code), jsExecService.getExecutor()).thenCompose(output -> {
			long elapsed = System.currentTimeMillis() - start;
			long remainingDelay = Math.max(0, 800 - elapsed);
			if (remainingDelay > 0) {
				return CompletableFuture.supplyAsync(() -> ok(output),
						CompletableFuture.delayedExecutor(remainingDelay, TimeUnit.MILLISECONDS));
			}
			return CompletableFuture.completedFuture(ok(output));
		});
	}

	@RequireCSRFCheck
	public Result save(Request request, long id) {
		Person user = getAuthenticatedUserOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(user.getEmail())) {
			return redirect(routes.ActorController.index());
		}

		String code = extractCodeFromBody(request);

		// update dataset
		ds.getConfiguration().put(Dataset.ACTOR_CODE, code);
		ds.update();
		datasetUpdateQueue.enqueue(ds);

		// check actor
		JSActor actor = jsExecService.getActor(ds.getId());
		if (actor == null) {
			// actor is not available, craete new one
			actor = jsExecService.addActor(ds);
		}

		LabNotesEntry.log(ActorController.class, LabNotesEntryType.MODIFY, "Script saved: " + ds.getName(),
				ds.getProject(), ds);

		// try to set an compile the code, return depending on compilation result
		if (actor.setCode(code, user)) {
			return noContent();
		} else {
			return badRequest("Problem in code.");
		}
	}

	/**
	 * install this actor on an OOCSI channel or Telegram input
	 * 
	 * @param request
	 * @param id
	 * @param channelName
	 * @return
	 */
	@RequireCSRFCheck
	public Result install(Request request, long id, String channelName) {
		Person user = getAuthenticatedUserOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.editableBy(user.getEmail())) {
			return forbidden("This did not work.");
		}

		// check that this actor is active
		if (!ds.isActive()) {
			String output = "This script dataset is inactive and cannot be registered on channel. Change start and end to install.";
			return badRequest(output).as(MimeTypes.HTML);
		}

		// ensure that users don't have too many scripts running at a time
		if (!channelName.isEmpty() && !ds.isScriptLive() && user.getLiveUserActors().size() > 4) {
			String output = "You have more than five scripts running live. Deactivate one to activate this script.";
			return badRequest(output).as(MimeTypes.HTML);
		}

		// modify channel name for Telegram subscriptions
		channelName = channelName.replace("\"", "");
		if (channelName.toLowerCase().startsWith("telegram")) {
			channelName = channelName + "_" + ds.getProject().getId();
		} else if (channelName.toLowerCase().startsWith("cron:")) {
			// check for valid cron expression
			try {
				new CronExpression(channelName.substring(5).trim());
			} catch (Exception e) {
				return badRequest("Invalid cron expression for timer.").as(MimeTypes.HTML);
			}
		}

		String code = extractCodeFromBody(request);

		// update dataset
		ds.getConfiguration().put(Dataset.ACTOR_CHANNEL, channelName);
		ds.getConfiguration().put(Dataset.ACTOR_CODE, code);
		ds.update();
		datasetUpdateQueue.enqueue(ds);

		// check actor
		JSActor actor = jsExecService.getActor(ds.getId());
		if (actor == null) {
			// actor is not available, create new one
			actor = jsExecService.addActor(ds);
		}

		actor.messages.clear();
		actor.setCode(code, user);

		LabNotesEntry.log(ActorController.class, LabNotesEntryType.CONFIGURE,
				"Script installed: " + ds.getName() + " on " + (channelName.isEmpty() ? "none (disabled)" : channelName),
				ds.getProject(), ds);

		return noContent();
	}

	public Result log(Request request, long id) {
		String username = getAuthenticatedUserNameOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.isScript() || !ds.editableBy(username)) {
			return ok("error: dataset not found").as(MimeTypes.HTML);
		}

		if (!ds.isActive()) {
			String output = "<span style=\"color:red;\">This script dataset is inactive and cannot be registered on channel. Change start and end to install.</span>";
			return ok(output).as(MimeTypes.HTML);
		}

		// check actor
		JSActor actor = jsExecService.getActor(ds.getId());
		if (actor == null) {
			// actor is not available, create new one
			actor = jsExecService.addActor(ds);
		}

		return ok(actor.messages.stream().collect(Collectors.joining())).as(MimeTypes.HTML)
				.withHeader("Content-Security-Policy", "sandbox")
				.withHeader("X-Content-Type-Options", "nosniff");
	}

	public Result fileList(Request request, long id) {

		String username = getAuthenticatedUserNameOrReturn(request, redirect(LANDING));

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.isScript() || !ds.editableBy(username)) {
			return ok("").as(MimeTypes.HTML);
		}

		final CompleteDS cpsc = (CompleteDS) datasetConnector.getDatasetDS(ds);
		final List<TimedMedia> fileList = cpsc.getFiles();
		return ok(views.html.tools.actor.files.render(ds, fileList));
	}

	public Result file(Request request, long id, String filename) {

		String username = getAuthenticatedUserNameOrReturn(request, redirect(LANDING));

		if (filename == null || filename.trim().isEmpty() || filename.contains("..") || filename.contains("/")
				|| filename.contains("\\")) {
			return notFound("file not found").as("text/plain; charset=utf-8");
		}

		Dataset ds = Dataset.find.byId(id);
		if (ds == null || !ds.isScript() || !ds.editableBy(username)) {
			return notFound("file not found").as("text/plain; charset=utf-8");
		}

		final CompleteDS cpsc = (CompleteDS) datasetConnector.getDatasetDS(ds);
		Optional<File> file = cpsc.getFile(filename);
		if (!file.isPresent()) {
			return notFound("file not found").as("text/plain; charset=utf-8");
		}

		return ok(file.get()).as("text/plain; charset=utf-8")
				.withHeader("X-Content-Type-Options", "nosniff")
				.withHeader("Content-Security-Policy", "sandbox");
	}
}
