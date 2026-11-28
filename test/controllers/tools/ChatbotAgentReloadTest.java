package controllers.tools;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.OK;
import static play.test.Helpers.DELETE;
import static play.test.Helpers.POST;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Before;
import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import controllers.tools.ChatbotController.ChatbotAgentContext;
import datasets.DatasetConnector;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.extensions.model.openai.OpenAIChatModel;
import io.agentscope.harness.agent.HarnessAgent;
import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import models.ds.CompleteDS;
import models.vm.TimedMedia;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.libs.Files.TemporaryFile;
import play.mvc.Http;
import play.mvc.Result;
import play.mvc.Security;
import play.test.WithApplication;
import utils.auth.TokenResolverUtil;

public class ChatbotAgentReloadTest extends WithApplication {

	private ChatbotController chatbotController;
	private DatasetConnector datasetConnector;
	private TokenResolverUtil tokenResolver;
	private SessionStore sessionStore;

	private Person ownerUser;
	private Project project;
	private Dataset completeDataset;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.configure("df.keys.project", "test-project-token-secret-123456")
				.configure("df.keys.registration", Collections.singletonList("reg-key"))
				.build();
	}

	@Before
	public void setUp() throws Exception {
		chatbotController = app.injector().instanceOf(ChatbotController.class);
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		tokenResolver = app.injector().instanceOf(TokenResolverUtil.class);
		sessionStore = app.injector().instanceOf(SessionStore.class);

		ownerUser = new Person();
		ownerUser.setUser_id(UUID.randomUUID().toString());
		ownerUser.setFirstname("Owner");
		ownerUser.setLastname("User");
		ownerUser.setEmail("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		ownerUser.save();

		project = Project.create("Chatbot Reload Project " + UUID.randomUUID(), ownerUser, "Description", false, false);
		project.save();

		completeDataset = datasetConnector.create("Chatbot Reload KB", DatasetType.COMPLETE, project, "Complete KB",
				"Target", "true");
		completeDataset.getConfiguration().put(Dataset.API_TOKEN,
				tokenResolver.getDatasetToken(completeDataset.getId()));
		completeDataset.getConfiguration().put(Dataset.CHATBOT_MODEL, "qwen/qwen3.6-27b");
		completeDataset.save();
	}

	private HarnessAgent dummyAgent(File workspace) {
		OpenAIChatModel dummyModel = OpenAIChatModel.builder().modelName("test-model").apiKey("test-key")
				.baseUrl("http://localhost:1234/v1").build();
		return HarnessAgent.builder().name("Agent").agentId("dataset-" + completeDataset.getId())
				.model(dummyModel).toolkit(new Toolkit()).workspace(workspace.toPath()).build();
	}

	private Http.Request createAuthenticatedRequest(String method, String uri, Person user) {
		Http.RequestBuilder requestBuilder = new Http.RequestBuilder().method(method).uri(uri);
		requestBuilder.attr(Security.USERNAME, user.getEmail());
		Http.Request request = requestBuilder.build();
		PlayWebContext context = new PlayWebContext(request);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(user.getEmail());
		profile.addAttribute(Person.USER_NAME, user.getEmail());
		profile.addAttribute(Person.USER_ID, user.getId());
		manager.save(true, profile, false);
		return context.supplementRequest(request);
	}

	@Test
	public void needsAgentReload_falseWhenNothingChanged() {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		ChatbotAgentContext ctx = new ChatbotAgentContext(dummyAgent(cpds.getFolder()), new Toolkit(), cpds,
				completeDataset);
		ctx.setAgentsMdLastModified(1000L);
		ctx.setConfiguredModel("qwen/qwen3.6-27b");
		ctx.setBuiltForDate("11/13/26");

		assertFalse(ChatbotController.needsAgentReload(ctx, 1000L, "qwen/qwen3.6-27b", "11/13/26"));
	}

	@Test
	public void needsAgentReload_trueWhenDateChanges() {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		ChatbotAgentContext ctx = new ChatbotAgentContext(dummyAgent(cpds.getFolder()), new Toolkit(), cpds,
				completeDataset);
		ctx.setAgentsMdLastModified(1000L);
		ctx.setConfiguredModel("qwen/qwen3.6-27b");
		ctx.setBuiltForDate("11/12/26");

		assertTrue(ChatbotController.needsAgentReload(ctx, 1000L, "qwen/qwen3.6-27b", "11/13/26"));
	}

	@Test
	public void needsAgentReload_trueWhenAgentsMdOrModelOrAgentChanges() {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		ChatbotAgentContext ctx = new ChatbotAgentContext(dummyAgent(cpds.getFolder()), new Toolkit(), cpds,
				completeDataset);
		ctx.setAgentsMdLastModified(1000L);
		ctx.setConfiguredModel("qwen/qwen3.6-27b");
		ctx.setBuiltForDate("11/13/26");

		assertTrue(ChatbotController.needsAgentReload(ctx, 2000L, "qwen/qwen3.6-27b", "11/13/26"));
		assertTrue(ChatbotController.needsAgentReload(ctx, 1000L, "other/model", "11/13/26"));

		ctx.setAgent(null);
		assertTrue(ChatbotController.needsAgentReload(ctx, 1000L, "qwen/qwen3.6-27b", "11/13/26"));
	}

	@Test
	public void uploadFileApi_invalidatesCachedAgent() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		ChatbotAgentContext cached = new ChatbotAgentContext(dummyAgent(cpds.getFolder()), new Toolkit(), cpds,
				completeDataset);
		chatbotController.agentContexts.put(completeDataset.getId(), cached);
		assertTrue(chatbotController.agentContexts.containsKey(completeDataset.getId()));

		TemporaryFile tempFile = play.libs.Files.singletonTemporaryFileCreator().create("protocol", ".md");
		Files.writeString(tempFile.path(), "# Study Protocol\n", StandardCharsets.UTF_8);

		Http.MultipartFormData.FilePart<TemporaryFile> filePart = new Http.MultipartFormData.FilePart<>("file",
				"study_protocol.md", "text/markdown", tempFile);
		String datasetToken = completeDataset.configuration(Dataset.API_TOKEN, "");

		Http.Request req = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/file")
				.header("Authorization", "Bearer " + datasetToken)
				.bodyMultipart(Collections.emptyMap(), Collections.singletonList(filePart))
				.build();

		Result res = chatbotController.uploadFileApi(req, completeDataset.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, res.status());
		assertFalse("Cached agent must be invalidated after KB upload",
				chatbotController.agentContexts.containsKey(completeDataset.getId()));
	}

	@Test
	public void deleteFile_invalidatesCachedAgent() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		File fileA = File.createTempFile("note", ".md");
		Files.writeString(fileA.toPath(), "# Note\n\nSome content.\n", StandardCharsets.UTF_8);
		cpds.storeFile(fileA, "note.md");
		cpds.addRecord("note.md", "note", new Date());
		fileA.delete();

		Long fileId = null;
		for (TimedMedia tm : cpds.getFiles()) {
			if ("note.md".equals(tm.getLink())) {
				fileId = tm.getId();
				break;
			}
		}
		assertNotNull(fileId);

		ChatbotAgentContext cached = new ChatbotAgentContext(dummyAgent(cpds.getFolder()), new Toolkit(), cpds,
				completeDataset);
		chatbotController.agentContexts.put(completeDataset.getId(), cached);
		assertTrue(chatbotController.agentContexts.containsKey(completeDataset.getId()));

		Http.Request deleteReq = createAuthenticatedRequest(DELETE,
				"/tools/chatbots/" + completeDataset.getId() + "/file?fileId=" + fileId, ownerUser);
		Result res = chatbotController.deleteFile(deleteReq, completeDataset.getId(), fileId)
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, res.status());
		assertFalse("Cached agent must be invalidated after KB delete",
				chatbotController.agentContexts.containsKey(completeDataset.getId()));
	}
}
