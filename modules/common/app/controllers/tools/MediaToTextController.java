package controllers.tools;

import java.io.File;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.pekko.actor.ActorSystem;

import com.google.inject.Inject;

import controllers.AbstractAsyncController;
import controllers.auth.UserAuth;
import models.Person;
import play.cache.SyncCacheApi;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.mvc.Http.MultipartFormData;
import play.mvc.Http.Request;
import play.mvc.Result;
import play.mvc.Security.Authenticated;
import services.api.ApiServiceConstants;
import services.api.ai.UnmanagedAIApiService;
import services.api.remoting.RemoteApiRequest;
import services.processing.MediaProcessingService;
import utils.auth.TokenResolverUtil;

@Authenticated(UserAuth.class)
public class MediaToTextController extends AbstractAsyncController implements ApiServiceConstants {
	@Inject
	ActorSystem actorSystem;
	@Inject
	MediaProcessingService mediaProcessingService;
	@Inject
	SyncCacheApi cache;
	@Inject
	TokenResolverUtil tokenResolverUtil;
	@Inject
	UnmanagedAIApiService aiApiService;

	// Queue for audio transcriptions
	private final ExecutorService transcriptionQueue = Executors.newSingleThreadExecutor();

	public Result index(Request request) {
		return ok(views.html.tools.transcribe.index.render(aiApiService != null && aiApiService.isLlmAvailable()));
	}

	public CompletionStage<Result> submit(Request request, String lang, String type) {
		Person user = getAuthenticatedUserOrReturn(request,
				redirect(LANDING).addingToSession(request, "error", "Please log in first to use this tool."));

		// create user access token and set cache to empty string
		final String publicToken = UUID.randomUUID().toString();
		final String internalToken = internalToken(publicToken);
		cache.set(internalToken, "", MediaProcessingService.EXPIRATION_TIMEOUT_SECS);

		if (type.startsWith("application/pdf")) {
			// process PDF file
			return processPDF(request, lang, type, user, publicToken);
		} else {
			// process image or anything else
			return processAV(request, lang, type, user, publicToken);
		}
	}

	/**
	 * submit the processing request and waits until the result is available
	 * 
	 * @param request
	 * @param type
	 * @return
	 */
	public CompletionStage<Result> submitAndProcess(Request request, String type) {
		Person user = getAuthenticatedUserOrReturn(request,
				redirect(LANDING).addingToSession(request, "error", "Please log in first to use this tool."));

		// create user access token and set cache to empty string
		final String publicToken = UUID.randomUUID().toString();
		final String internalToken = internalToken(publicToken);
		cache.set(internalToken, "", MediaProcessingService.EXPIRATION_TIMEOUT_SECS);

		// get the uploaded file
		File file = request.body().asRaw().asFile();

		// check the uploaded file
		if (!file.exists()) {
			return CompletableFuture.completedStage(badRequest("[ERROR] File missing."));
		}

		// schedule the job and return data as String when the processing is done
		return mediaProcessingService.scheduleMediaToTextProcess(file, "", nss(type), user.getName(), internalToken)
				.thenApply(s -> {
					if (s.startsWith("[ERROR]")) {
						return badRequest(s);
					} else {
						return ok(s);
					}
				});
	}

	public Result result(Request request, String publicToken) {
		getAuthenticatedUserOrReturn(request,
				redirect(LANDING).addingToSession(request, "error", "Please log in first to use this tool."));

		Optional<String> content = cache.get(internalToken(publicToken));
		if (!content.isPresent()) {
			return notFound("No content found.");
		}

		return ok(content.get());
	}

	public Result resultView(Request request, String publicToken) {
		getAuthenticatedUserOrReturn(request,
				redirect(LANDING).addingToSession(request, "error", "Please log in first to use this tool."));

		return ok(views.html.tools.transcribe.result.render(publicToken,
				aiApiService != null && aiApiService.isLlmAvailable()));
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	private CompletionStage<Result> processPDF(Request request, String lang, String type, Person user,
			String publicToken) {
		// get the uploaded file
		MultipartFormData<TemporaryFile> mpfd = request.body().asMultipartFormData();
		if (mpfd == null || mpfd.isEmpty()) {
			return CompletableFuture.completedStage(badRequest("File to transcribe missing."));
		}

		File file = mpfd.getFile("file").getRef().path().toFile();
		if (!file.exists()) {
			return CompletableFuture.completedStage(badRequest("[ERROR] File missing."));
		}

		mediaProcessingService.scheduleMediaToTextProcess(file, nss(lang), nss(type), user.getName(),
				internalToken(publicToken));

		// return token immediately
		return CompletableFuture.completedStage(ok(publicToken));
	}

	private CompletionStage<Result> processAV(Request request, String lang, String type, Person user,
			String publicToken) {

		final int timeoutMs = 1800000; // 30 minutes timeout for audio transcriptions

		// create request with empty parameters; they will be set differently later on
		RemoteApiRequest internalAPIRequest = new RemoteApiRequest(REQUEST_TASK_AUDIO_TRANSCRIPTION, timeoutMs, "",
				aiApiService.getInternalDocumentationAPIKey(), -1L, Json.newObject());

		// set file and params in request via multi-part form data
		MultipartFormData<TemporaryFile> mpfd = request.body().asMultipartFormData();
		if (mpfd == null || mpfd.isEmpty()) {
			return CompletableFuture.completedStage(badRequest("File to transcribe missing."));
		}
		internalAPIRequest.setMultipartFormData(mpfd);

		// schedule the job in the sequential queue and return data as String
		transcriptionQueue.execute(() -> {
			try {
				// submit and wait for timeout
				aiApiService.submitApiRequest(internalAPIRequest).toCompletableFuture().get(timeoutMs,
						TimeUnit.MILLISECONDS);
				String rawResult = internalAPIRequest.getResult();
				if (rawResult != null && !rawResult.isEmpty()) {
					com.fasterxml.jackson.databind.JsonNode json = Json.parse(rawResult);
					if (json.has("text")) {
						String resultText = json.get("text").asText();
						resultText = resultText.isEmpty() ? "[ERROR] Empty transcription returned." : resultText;
						cache.set(internalToken(publicToken), resultText, MediaProcessingService.EXPIRATION_TIMEOUT_SECS);
						return;
					} else if (json.has("error")) {
						String errMsg = json.get("error").has("message") ? json.get("error").get("message").asText()
								: json.get("error").asText();
						cache.set(internalToken(publicToken), "[ERROR] " + errMsg,
								MediaProcessingService.EXPIRATION_TIMEOUT_SECS);
						return;
					}
				}
				cache.set(internalToken(publicToken), "[ERROR] Transcription failed.",
						MediaProcessingService.EXPIRATION_TIMEOUT_SECS);
			} catch (Exception e) {
				cache.set(internalToken(publicToken),
						"[ERROR] " + (e.getMessage() != null ? e.getMessage() : "Transcription error."),
						MediaProcessingService.EXPIRATION_TIMEOUT_SECS);
			}
		});

		// return token immediately
		return CompletableFuture.completedStage(ok(publicToken));
	}

	private String internalToken(final String publicToken) {
		return "SpeechToTextController_" + publicToken;
	}
}
