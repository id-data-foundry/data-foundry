package controllers.tools;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.BAD_REQUEST;
import static play.mvc.Http.Status.FORBIDDEN;
import static play.mvc.Http.Status.OK;
import static play.mvc.Http.Status.SEE_OTHER;
import static play.mvc.Http.Status.UNAUTHORIZED;
import static play.test.Helpers.DELETE;
import static play.test.Helpers.GET;
import static play.test.Helpers.POST;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.FSDirectory;

import org.junit.Before;
import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import controllers.tools.ChatbotController.ConversationHistory;
import controllers.tools.ChatbotController.ConversationIdResolution;
import controllers.tools.ChatbotController.ConversationItem;
import controllers.tools.ChatbotController.EndUserIdResolution;
import datasets.DatasetConnector;
import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import models.ds.CompleteDS;
import utils.tools.ChatbotMemoryUtils;
import play.Application;
import play.cache.SyncCacheApi;
import play.inject.guice.GuiceApplicationBuilder;
import play.libs.Files.TemporaryFile;
import play.libs.Json;
import play.mvc.Http;
import play.mvc.Result;
import play.mvc.Security;
import play.test.WithApplication;
import utils.auth.TokenResolverUtil;

public class ChatbotControllerSecurityTest extends WithApplication {

	private ChatbotController chatbotController;
	private DatasetConnector datasetConnector;
	private TokenResolverUtil tokenResolver;
	private SyncCacheApi cache;
	private SessionStore sessionStore;

	private Person ownerUser;
	private Person participantUser;
	private Project project;
	private Dataset completeDataset;
	private Dataset timeseriesDataset;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.configure("df.keys.project", "test-project-token-secret-123456")
				.configure("df.keys.registration", Collections.singletonList("reg-key"))
				.configure("df.users.admins", Collections.singletonList("admin_chatbot_test@example.com"))
				.build();
	}

	private Person createPerson(String prefix) {
		Person person = new Person();
		person.setUser_id(UUID.randomUUID().toString());
		person.setFirstname(prefix);
		person.setLastname("User");
		person.setEmail(prefix.toLowerCase() + "_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		person.save();
		return person;
	}

	@Before
	public void setUp() throws Exception {
		chatbotController = app.injector().instanceOf(ChatbotController.class);
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		tokenResolver = app.injector().instanceOf(TokenResolverUtil.class);
		cache = app.injector().instanceOf(SyncCacheApi.class);
		sessionStore = app.injector().instanceOf(SessionStore.class);

		ownerUser = createPerson("owner");
		participantUser = createPerson("participant");

		project = Project.create("Chatbot Security Project " + UUID.randomUUID(), ownerUser, "Chatbot Description", false, false);
		project.save();

		completeDataset = datasetConnector.create("Chatbot KB", DatasetType.COMPLETE, project, "Complete KB", "Target", "true");
		completeDataset.getConfiguration().put(Dataset.CHATBOT_MODEL, "gpt-4");
		completeDataset.save();
		completeDataset.getConfiguration().put(Dataset.API_TOKEN, tokenResolver.getDatasetToken(completeDataset.getId()));
		completeDataset.update();

		timeseriesDataset = datasetConnector.create("Sensor Timeseries", DatasetType.TIMESERIES, project, "Timeseries DS", "Target", "true");
		timeseriesDataset.save();
		timeseriesDataset.getConfiguration().put(Dataset.API_TOKEN, tokenResolver.getDatasetToken(timeseriesDataset.getId()));
		timeseriesDataset.update();
	}

	private Http.Request createAuthenticatedRequest(String method, String uri, Person user) {
		Http.RequestBuilder requestBuilder = new Http.RequestBuilder().method(method).uri(uri);
		if (user != null) {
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
		return requestBuilder.build();
	}

	@Test
	public void testDF20_ConversationCacheKeyScopedByDatasetId() {
		// DF-20: Ensure conversation history cache is scoped by dataset ID so same conversationId
		// on different datasets does not leak transcripts.
		String conversationId = "shared-conversation-" + UUID.randomUUID();

		Http.Request request1 = createAuthenticatedRequest(GET, "/tools/chatbots/" + completeDataset.getId() + "/chat/" + conversationId, ownerUser);
		Result result1 = chatbotController.chat(request1, completeDataset.getId(), conversationId);
		assertEquals(OK, result1.status());

		// Verify cached under scoped key: ChatController_chat_<dsId>_<convId>
		String scopedKey1 = "ChatController_chat_" + completeDataset.getId() + "_" + conversationId;
		Optional<ConversationHistory> ch1 = cache.get(scopedKey1);
		assertTrue("Cache must contain scoped key for completeDataset", ch1.isPresent());

		// Verify global unscoped key is NOT populated
		String unscopedKey = "ChatController_chat_" + conversationId;
		Optional<ConversationHistory> chUnscoped = cache.get(unscopedKey);
		assertFalse("Global unscoped key must not exist", chUnscoped.isPresent());
	}

	@Test
	public void testDF12_UploadFileApiRejectsParticipationTokens() throws Exception {
		// DF-12: Verify that participation tokens cannot upload files to CompleteDS via uploadFileApi
		String participationToken = tokenResolver.getParticipationToken(project.getId(), participantUser.getId());

		Http.RequestBuilder requestBuilder = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/file")
				.header("Authorization", "Bearer " + participationToken);

		Result result = chatbotController.uploadFileApi(requestBuilder.build(), completeDataset.getId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, result.status());
	}

	@Test
	public void testDF12_UploadFileApiRejectsNonCompleteDataset() throws Exception {
		// DF-12: Calling uploadFileApi on a non-COMPLETE dataset must return 400 Bad Request
		String datasetToken = timeseriesDataset.configuration(Dataset.API_TOKEN, "");

		Http.RequestBuilder requestBuilder = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + timeseriesDataset.getId() + "/file")
				.header("Authorization", "Bearer " + datasetToken);

		Result result = chatbotController.uploadFileApi(requestBuilder.build(), timeseriesDataset.getId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(BAD_REQUEST, result.status());
	}

	@Test
	public void testDF12_ChatApiRejectsNonCompleteOrUnconfiguredDataset() throws Exception {
		// DF-12: Calling chatApi on a non-COMPLETE dataset must return 400 Bad Request
		String participationToken = tokenResolver.getParticipationToken(project.getId(), participantUser.getId());

		ObjectNode body = Json.newObject();
		body.put("message", "Hello");

		Http.RequestBuilder requestBuilder = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + timeseriesDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + participationToken)
				.bodyJson(body);

		Result result = chatbotController.chatApi(requestBuilder.build(), timeseriesDataset.getId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(BAD_REQUEST, result.status());
	}

	@Test
	public void testDF34_ConversationHistoryThreadSafety() throws Exception {
		// DF-34: Verify ConversationHistory is thread-safe and doesn't throw ConcurrentModificationException
		// when multiple concurrent threads append items.
		ConversationHistory history = new ConversationHistory("test-conv", new ArrayList<>());
		int numThreads = 10;
		int itemsPerThread = 50;
		ExecutorService executor = Executors.newFixedThreadPool(numThreads);
		CountDownLatch latch = new CountDownLatch(numThreads);

		for (int i = 0; i < numThreads; i++) {
			final int threadId = i;
			executor.submit(() -> {
				try {
					for (int j = 0; j < itemsPerThread; j++) {
						history.items().add(new ConversationItem(ConversationItem.USER, "Msg from " + threadId + "-" + j, "", ""));
					}
				} finally {
					latch.countDown();
				}
			});
		}

		boolean completed = latch.await(10, TimeUnit.SECONDS);
		executor.shutdown();
		assertTrue("All concurrent modifications must complete without exception", completed);
		assertEquals(numThreads * itemsPerThread, history.items().size());
	}

	@Test
	public void testSaveAgentsMdSecurity() throws Exception {
		// Non-owner / unauthorized user cannot edit AGENTS.md
		Http.Request forbiddenReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/agents-md", participantUser);
		Result forbiddenRes = chatbotController.saveAgentsMd(forbiddenReq, completeDataset.getId());
		assertEquals(FORBIDDEN, forbiddenRes.status());

		// Owner can save AGENTS.md
		java.util.Map<String, String> formData = new java.util.HashMap<>();
		formData.put("agents_md", "# Custom Test Agents Directive\n- Rule 1");
		Http.Request ownerReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/tools/chatbots/" + completeDataset.getId() + "/agents-md")
				.bodyForm(formData)
				.attr(Security.USERNAME, ownerUser.getEmail())
				.build();
		PlayWebContext context = new PlayWebContext(ownerReq);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(ownerUser.getEmail());
		profile.addAttribute(Person.USER_NAME, ownerUser.getEmail());
		profile.addAttribute(Person.USER_ID, ownerUser.getId());
		manager.save(true, profile, false);
		Http.Request supplementedReq = context.supplementRequest(ownerReq);

		Result ownerRes = chatbotController.saveAgentsMd(supplementedReq, completeDataset.getId());
		assertEquals(OK, ownerRes.status());
	}

	@Test
	public void testUserMemoryEndpoints() {
		final models.ds.CompleteDS cpds = (models.ds.CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		ChatbotMemoryUtils.saveUserProfileEntry(cpds.getFolder(), ownerUser.getEmail(), "thesis", "My AI Project");
		ChatbotMemoryUtils.writeUserFile(cpds.getFolder(), ownerUser.getEmail(), "test_notes.md", "# Notes");

		Http.Request getMemReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/memory", ownerUser);
		Result getMemRes = chatbotController.getUserMemory(getMemReq, completeDataset.getId());
		assertEquals(OK, getMemRes.status());
		assertTrue(play.test.Helpers.contentAsString(getMemRes).contains("user-memory-container"));
		assertTrue(play.test.Helpers.contentAsString(getMemRes).contains("test_notes.md"));
		assertTrue(play.test.Helpers.contentAsString(getMemRes).contains("thesis"));

		// Delete user file
		Http.Request delFileReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/file/delete", ownerUser);
		Result delFileRes = chatbotController.deleteUserFile(delFileReq, completeDataset.getId(), "test_notes.md");
		assertEquals(OK, delFileRes.status());
		String delFileContent = play.test.Helpers.contentAsString(delFileRes);
		assertTrue(delFileContent.contains("test_notes.md") && delFileContent.contains("deleted"));
		assertTrue(delFileContent.contains("No private notes files created yet."));

		// Delete user profile entry
		Http.Request delProfReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/profile/delete", ownerUser);
		Result delProfRes = chatbotController.deleteUserProfileEntry(delProfReq, completeDataset.getId(), "thesis");
		assertEquals(OK, delProfRes.status());
		String delProfContent = play.test.Helpers.contentAsString(delProfRes);
		assertTrue(delProfContent.contains("thesis") && delProfContent.contains("deleted"));
		assertTrue(delProfContent.contains("No profile facts stored yet."));

		// Reset memory
		Http.Request resetMemReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/reset", ownerUser);
		Result resetMemRes = chatbotController.resetUserMemory(resetMemReq, completeDataset.getId());
		assertEquals(OK, resetMemRes.status());
		assertTrue(play.test.Helpers.contentAsString(resetMemRes).contains("user-memory-container"));
		assertTrue(play.test.Helpers.contentAsString(resetMemRes).contains("cleared"));
	}

	@Test
	public void testConversationContextToString_SafeBoundaries() {
		// Empty content should not throw StringIndexOutOfBoundsException
		ChatbotController.ConversationContext emptyCtx = new ChatbotController.ConversationContext("", "doc.pdf", 0.85f);
		assertEquals("(doc.pdf): 85% match", emptyCtx.toString());

		// Null content should not throw NullPointerException
		ChatbotController.ConversationContext nullCtx = new ChatbotController.ConversationContext(null, "doc.pdf", 0.5f);
		assertEquals("(doc.pdf): 50% match", nullCtx.toString());

		// 1-character string should not drop character or throw exception
		ChatbotController.ConversationContext singleCharCtx = new ChatbotController.ConversationContext("A", "doc.pdf", 0.9f);
		assertEquals("A (doc.pdf): 90% match", singleCharCtx.toString());

		// Short string (< 45 chars) should preserve all characters without trailing ellipsis
		ChatbotController.ConversationContext shortCtx = new ChatbotController.ConversationContext("Hello World", "doc.pdf", 0.75f);
		assertEquals("Hello World (doc.pdf): 75% match", shortCtx.toString());

		// Exactly 45 chars
		String exactly45 = "123456789012345678901234567890123456789012345";
		ChatbotController.ConversationContext exactCtx = new ChatbotController.ConversationContext(exactly45, "doc.pdf", 1.0f);
		assertEquals(exactly45 + " (doc.pdf): 100% match", exactCtx.toString());

		// > 45 chars should truncate to 45 with ellipsis
		String longContent = "12345678901234567890123456789012345678901234567890";
		ChatbotController.ConversationContext longCtx = new ChatbotController.ConversationContext(longContent, "doc.pdf", 0.95f);
		assertEquals(exactly45 + "... (doc.pdf): 95% match", longCtx.toString());
	}

	@Test
	public void testConversationItemEmptyContextHandling() {
		// Instantiating ConversationItem with empty or null context should produce empty context list
		ConversationItem itemEmpty = new ConversationItem(ConversationItem.ASSISTANT, "Hello", "", "<p>Hello</p>");
		assertTrue(itemEmpty.context().isEmpty());
		assertEquals("", itemEmpty.contextStr());

		ConversationItem itemNull = new ConversationItem(ConversationItem.USER, "Hi", (String) null, "<p>Hi</p>");
		assertTrue(itemNull.context().isEmpty());
		assertEquals("", itemNull.contextStr());

		// Non-empty context string wraps as single context
		ConversationItem itemWithCtx = new ConversationItem(ConversationItem.USER, "Query", "Sample text", "<p>Query</p>");
		assertEquals(1, itemWithCtx.context().size());
		assertEquals("Sample text", itemWithCtx.contextStr());
	}

	@Test
	public void testAgenticModePresetsCodingModel() {
		// 1. Initially set a legacy / arbitrary model
		completeDataset.getConfiguration().put(Dataset.CHATBOT_MODEL, "legacy-custom-model-7b");
		completeDataset.getConfiguration().remove(Dataset.CHATBOT_ENABLE_AGENTIC);
		completeDataset.update();

		// 2. Save settings enabling agentic mode
		java.util.Map<String, String> formData = new java.util.HashMap<>();
		formData.put(Dataset.CHATBOT_ENABLE_AGENTIC, "true");
		formData.put(Dataset.CHATBOT_MODEL, "legacy-custom-model-7b");

		Http.Request saveReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/tools/chatbots/" + completeDataset.getId() + "/save")
				.bodyForm(formData)
				.attr(Security.USERNAME, ownerUser.getEmail())
				.build();
		PlayWebContext context = new PlayWebContext(saveReq);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(ownerUser.getEmail());
		profile.addAttribute(Person.USER_NAME, ownerUser.getEmail());
		profile.addAttribute(Person.USER_ID, ownerUser.getId());
		manager.save(true, profile, false);
		Http.Request supplementedReq = context.supplementRequest(saveReq);

		Result res = chatbotController.save(supplementedReq, completeDataset.getId(), "save");
		assertEquals(204, res.status());

		// 3. Verify dataset configuration has preset to coding model
		Dataset updatedDs = Dataset.find.byId(completeDataset.getId());
		assertNotNull(updatedDs);
		assertEquals("true", updatedDs.configuration(Dataset.CHATBOT_ENABLE_AGENTIC, "false"));
		// Model must be preset to coding model, not the legacy custom model
		assertFalse("legacy-custom-model-7b".equals(updatedDs.configuration(Dataset.CHATBOT_MODEL, "")));
		assertFalse(updatedDs.configuration(Dataset.CHATBOT_MODEL, "").isEmpty());
	}

	@Test
	public void testTestViewCollapsesDiagramAndCountsDocumentFilesOnly() throws Exception {
		final CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertNotNull(cpds);

		// Store 1 knowledge base document file
		File docFile = File.createTempFile("testdoc", ".txt");
		Files.writeString(docFile.toPath(), "Sample document content");
		cpds.storeFile(docFile, "sample_guide.txt");
		cpds.addRecord("sample_guide.txt", "Knowledge guide", new Date());
		docFile.delete();

		// Store 2 chat session files (simulating test/chat executions)
		File chat1 = File.createTempFile("chat1", ".json");
		Files.writeString(chat1.toPath(), "{}");
		cpds.storeFile(chat1, "chat_123.json");
		cpds.addRecord("chat_123.json", "Chat session 123", new Date());
		chat1.delete();

		File chat2 = File.createTempFile("chat2", ".json");
		Files.writeString(chat2.toPath(), "{}");
		cpds.storeFile(chat2, "chat_456.json");
		cpds.addRecord("chat_456.json", "Chat session 456", new Date());
		chat2.delete();

		// Create request authenticated as owner
		Http.Request req = new Http.RequestBuilder()
				.method(GET)
				.uri("/tools/chatbots/" + completeDataset.getId() + "/test/test-convo-id")
				.attr(Security.USERNAME, ownerUser.getEmail())
				.build();
		PlayWebContext context = new PlayWebContext(req);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(ownerUser.getEmail());
		profile.addAttribute(Person.USER_NAME, ownerUser.getEmail());
		profile.addAttribute(Person.USER_ID, ownerUser.getId());
		manager.save(true, profile, false);
		Http.Request supplementedReq = context.supplementRequest(req);

		Result res = chatbotController.test(supplementedReq, completeDataset.getId(), "test-convo-id");
		assertEquals(OK, res.status());

		String html = play.test.Helpers.contentAsString(res);
		// 1. Verify accurate document file count: 1 document, not 3
		assertTrue(html.contains("1 document available for on-demand search"));
		assertFalse(html.contains("3 documents available for on-demand search"));
		assertFalse(html.contains("3 document(s) available for on-demand search"));

		// 2. Verify visual overview diagram card has <details> collapsed by default (no open) and is near the top
		assertTrue(html.contains("💡 How this Assistant Works (Visual Overview)"));
		int diagramIdx = html.indexOf("💡 How this Assistant Works (Visual Overview)");
		int submitIdx = html.indexOf("Submit user prompt");
		int kbIdx = html.indexOf("📚 Dataset Knowledge Base:");
		assertTrue("Visual overview diagram must precede the prompt submit button", diagramIdx < submitIdx);
		assertTrue("Submit button must precede the knowledge base card", submitIdx < kbIdx);

		// Check that the details tag wrapping the visual overview is collapsed (no <details open>)
		int detailsStart = html.lastIndexOf("<details", diagramIdx);
		assertTrue(detailsStart != -1);
		String detailsTag = html.substring(detailsStart, diagramIdx);
		assertFalse("<details> tag for visual overview should not be open", detailsTag.contains("open"));

		// 3. Verify source modal dialog is included for citation inspection
		assertTrue(html.contains("dialog id=\"source-modal\""));
	}

	@Test
	public void testDeleteFileRebuildsCleanSearchIndex() throws Exception {
		final CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertNotNull(cpds);

		// Helper to create an embedding JSON string > 1000 bytes
		StringBuilder dummyEmbedding = new StringBuilder("[");
		for (int i = 0; i < 200; i++) {
			dummyEmbedding.append(0.12345f).append(i < 199 ? "," : "");
		}
		dummyEmbedding.append("]");

		// Store fileA
		File docA = File.createTempFile("docA", ".txt");
		Files.writeString(docA.toPath(), "Content of file A");
		cpds.storeFile(docA, "fileA.txt");
		cpds.addRecord("fileA.txt", "File A", new Date());
		docA.delete();

		File idxA = new File(cpds.getFolder(), "fileA.txt.idx");
		String idxContentA = "[{\"file\":\"fileA.txt\",\"content\":\"Content of file A\",\"embedding\":" + dummyEmbedding + "}]";
		Files.writeString(idxA.toPath(), idxContentA);
		assertTrue(idxA.length() > 1000);

		// Store fileB
		File docB = File.createTempFile("docB", ".txt");
		Files.writeString(docB.toPath(), "Content of file B");
		cpds.storeFile(docB, "fileB.txt");
		cpds.addRecord("fileB.txt", "File B", new Date());
		docB.delete();

		File idxB = new File(cpds.getFolder(), "fileB.txt.idx");
		String idxContentB = "[{\"file\":\"fileB.txt\",\"content\":\"Content of file B\",\"embedding\":" + dummyEmbedding + "}]";
		Files.writeString(idxB.toPath(), idxContentB);
		assertTrue(idxB.length() > 1000);

		// Get file ID of fileA
		Long fileAId = null;
		for (models.vm.TimedMedia tm : cpds.getFiles()) {
			if ("fileA.txt".equals(tm.getLink())) {
				fileAId = tm.getId();
				break;
			}
		}
		assertNotNull(fileAId);

		// Authenticated request as owner
		Http.Request deleteReq = new Http.RequestBuilder()
				.method("DELETE")
				.uri("/tools/chatbots/" + completeDataset.getId() + "/files/" + fileAId)
				.attr(Security.USERNAME, ownerUser.getEmail())
				.build();
		PlayWebContext context = new PlayWebContext(deleteReq);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(ownerUser.getEmail());
		profile.addAttribute(Person.USER_NAME, ownerUser.getEmail());
		profile.addAttribute(Person.USER_ID, ownerUser.getId());
		manager.save(true, profile, false);
		Http.Request supplementedReq = context.supplementRequest(deleteReq);

		Result res = chatbotController.deleteFile(supplementedReq, completeDataset.getId(), fileAId).toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, res.status());

		// 1. Verify fileA.txt.idx was removed
		assertFalse(idxA.exists());
		// 2. Verify fileB.txt.idx still exists
		assertTrue(idxB.exists());

		// 3. Inspect Lucene index directory and verify fileA chunks are completely gone
		File searchIndexDir = new File(cpds.getFolder(), "_search_index");
		assertTrue(searchIndexDir.exists());
		try (FSDirectory dir = FSDirectory.open(searchIndexDir.toPath());
				DirectoryReader reader = DirectoryReader.open(dir)) {
			IndexSearcher searcher = new IndexSearcher(reader);
			assertEquals(1, reader.numDocs());
			Document doc = searcher.doc(0);
			assertEquals("fileB.txt", doc.get("file"));
			assertEquals("Content of file B", doc.get("content"));
		}
	}

	@Test
	public void testTestProcessRendersConversationArtifactsProperly() throws Exception {
		String conversationId = "test-conv-" + UUID.randomUUID();
		Http.Request request = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/testProcess/" + conversationId, ownerUser);

		Result result = chatbotController.testProcess(request, completeDataset.getId(), conversationId)
				.toCompletableFuture().get(10, TimeUnit.SECONDS);

		assertEquals(OK, result.status());
		String body = play.test.Helpers.contentAsString(result);
		assertNotNull(body);

		// Verify turn structure
		assertTrue("Must contain chat-turn container", body.contains("chat-turn"));
		assertTrue("Must contain chat-turn-content", body.contains("chat-turn-content"));

		// Verify conversation artifact rows
		assertTrue("Must contain conversation-row user", body.contains("conversation-row user"));
		assertTrue("Must contain conversation-row assistant", body.contains("conversation-row assistant"));
		assertTrue("Must contain conversation-row internal processed-prompt",
				body.contains("conversation-row internal processed-prompt"));
		assertTrue("Must contain conversation-row internal prompt-context",
				body.contains("conversation-row internal prompt-context"));
		assertTrue("Must contain conversation-row internal internal-messages",
				body.contains("conversation-row internal internal-messages"));

		// Verify role labels
		assertTrue("Must contain user prompt label", body.contains("user prompt"));
		assertTrue("Must contain processed prompt label", body.contains("processed prompt"));
		assertTrue("Must contain prompt context label", body.contains("prompt context"));
		assertTrue("Must contain internal messages label", body.contains("internal messages"));
		assertTrue("Must contain assistant label", body.contains("assistant"));
		assertTrue("Must contain role-label class", body.contains("role-label"));

		// Verify article content class
		assertTrue("Must contain convo-content class", body.contains("convo-content"));
	}

	@Test
	public void testResolveFallbackForEmptyResult() {
		// 1. When knowledge base search returned 0 hits
		ChatbotController.RequestScopeTracker trackerKBEmpty = new ChatbotController.RequestScopeTracker();
		trackerKBEmpty.recordTraceStep(ChatbotController.ExecutionTraceStep.toolCall("search_knowledge_base", "query=\"quantum\"", "0 chunks"));
		String fb1 = chatbotController.resolveFallbackForEmptyResult("", trackerKBEmpty);
		assertEquals("I searched the knowledge base, but could not find any matching documents for your request.", fb1);

		// 2. When knowledge base search returned citations
		ChatbotController.RequestScopeTracker trackerKBCitations = new ChatbotController.RequestScopeTracker();
		trackerKBCitations.recordCitations(Collections.singletonList(new ChatbotController.SearchResult("Content", "doc.pdf", 0.9f)));
		String fb2 = chatbotController.resolveFallbackForEmptyResult("", trackerKBCitations);
		assertEquals("I found relevant information in the knowledge base.", fb2);

		// 3. When memory activities took place
		ChatbotController.RequestScopeTracker trackerMemory = new ChatbotController.RequestScopeTracker();
		trackerMemory.recordMemoryActivity("Saved topic to profile");
		String fb3 = chatbotController.resolveFallbackForEmptyResult("", trackerMemory);
		assertEquals("I have updated your memory and notes.", fb3);

		// 4. When read_user_file was executed
		ChatbotController.RequestScopeTracker trackerRead = new ChatbotController.RequestScopeTracker();
		trackerRead.recordTraceStep(ChatbotController.ExecutionTraceStep.toolCall("read_user_file", "filename=\"notes.md\"", "100 chars"));
		String fb4 = chatbotController.resolveFallbackForEmptyResult("", trackerRead);
		assertEquals("I checked your notes file, but have no additional information to report.", fb4);

		// 5. When delete tool was executed
		ChatbotController.RequestScopeTracker trackerDelete = new ChatbotController.RequestScopeTracker();
		trackerDelete.recordTraceStep(ChatbotController.ExecutionTraceStep.toolCall("delete_user_file", "filename=\"notes.md\"", "Success"));
		String fb5 = chatbotController.resolveFallbackForEmptyResult("", trackerDelete);
		assertEquals("I have processed your deletion request.", fb5);

		// 6. When raw output had thinking tags that were stripped
		String fb6 = chatbotController.resolveFallbackForEmptyResult("<think>Reasoning tokens here</think>", null);
		assertEquals("I processed your request, but was unable to complete the response in time. Please try asking again or simplifying your query.", fb6);

		// 7. Generic fallback for empty string and no tracker
		String fb7 = chatbotController.resolveFallbackForEmptyResult("", null);
		assertEquals("I'm sorry, I wasn't able to generate a response. Please let me know how I can help.", fb7);
	}

	@Test
	public void testChatProcessNeverReturnsEmptyArticle() throws Exception {
		String conversationId = "test-conv-chatProcess-" + UUID.randomUUID();
		Http.Request request = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/chatProcess/" + conversationId, ownerUser);

		Result result = chatbotController.chatProcess(request, completeDataset.getId(), conversationId)
				.toCompletableFuture().get(10, TimeUnit.SECONDS);

		assertEquals(OK, result.status());
		String body = play.test.Helpers.contentAsString(result);
		assertNotNull(body);
		assertTrue("chatProcess must wrap message in msg-left", body.contains("msg-left"));
		assertTrue("chatProcess must contain role with bot name",
				body.contains("<p class=\"role\">" + completeDataset.getName() + "</p>"));
		assertFalse("chatProcess must not return empty article", body.contains("<article></article>"));
		assertFalse("chatProcess must not return empty whitespace article", body.contains("<article> </article>"));
		assertTrue("chatProcess must contain an article tag with content", body.contains("<article>"));
	}

	@Test
	public void testLoadChatSessionFromCompleteDS() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertNotNull(cpds);
		String convId = "test-session-" + UUID.randomUUID();

		List<ConversationItem> items = new ArrayList<>();
		items.add(new ConversationItem(ConversationItem.USER, "What is TU/e Industrial Design?", Collections.emptyList(), "What is TU/e Industrial Design?"));
		items.add(new ConversationItem(ConversationItem.ASSISTANT, "Industrial Design is a department at Eindhoven University of Technology.", Collections.emptyList(), "<p>Industrial Design is a department at Eindhoven University of Technology.</p>"));
		ConversationHistory original = new ConversationHistory(convId, items);

		// Store as chat_<convId>.json in dataset folder
		String chatJson = Json.toJson(original).toPrettyString();
		File chatFile = new File(cpds.getFolder(), "chat_" + convId + ".json");
		Files.writeString(chatFile.toPath(), chatJson, StandardCharsets.UTF_8);

		// Now load via chatbotController.loadChatSession
		Optional<ConversationHistory> loadedOpt = chatbotController.loadChatSession(cpds, convId);
		assertTrue("Loaded history should be present", loadedOpt.isPresent());
		ConversationHistory loaded = loadedOpt.get();
		assertEquals(convId, loaded.conversationId());
		assertEquals(2, loaded.items().size());
		assertEquals(ConversationItem.USER, loaded.items().get(0).actor());
		assertEquals("What is TU/e Industrial Design?", loaded.items().get(0).content());
		assertEquals(ConversationItem.ASSISTANT, loaded.items().get(1).actor());
		assertEquals("Industrial Design is a department at Eindhoven University of Technology.", loaded.items().get(1).content());
		assertTrue(loaded.items().get(1).renderedContent().contains("Industrial Design"));

		// Clean up
		if (chatFile.exists()) {
			chatFile.delete();
		}
	}

	@Test
	public void testChatViewRestoresHistoryFromTranscriptAcrossCacheClear() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertNotNull(cpds);
		completeDataset.getConfiguration().put(Dataset.CHATBOT_ENABLE_MULTISESSION, "true");
		completeDataset.save();
		String convId = "test-session-chatview-" + UUID.randomUUID();

		List<ConversationItem> items = new ArrayList<>();
		items.add(new ConversationItem(ConversationItem.USER, "Show me previous chat message 12345", Collections.emptyList(), "Show me previous chat message 12345"));
		items.add(new ConversationItem(ConversationItem.ASSISTANT, "Here is the previous assistant response 67890", Collections.emptyList(), "<p>Here is the previous assistant response 67890</p>"));
		ConversationHistory original = new ConversationHistory(convId, items);

		// Store transcript file in cpds
		String chatJson = Json.toJson(original).toPrettyString();
		File chatFile = new File(cpds.getFolder(), "chat_" + convId + ".json");
		Files.writeString(chatFile.toPath(), chatJson, StandardCharsets.UTF_8);

		// Ensure cache is completely clear
		cache.remove("ChatController_chat_" + completeDataset.getId() + "_" + convId);

		// Create authenticated GET request to chat view
		Http.Request request = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/chat?conversationId=" + convId, ownerUser);

		Result result = chatbotController.chat(request, completeDataset.getId(), convId);
		assertEquals(OK, result.status());

		String body = play.test.Helpers.contentAsString(result);
		assertNotNull(body);

		// Verify previous messages were loaded and rendered into the chat view
		assertTrue("View must restore previous user message", body.contains("Show me previous chat message 12345"));
		assertTrue("View must restore previous assistant message", body.contains("Here is the previous assistant response 67890"));
		assertTrue("View must show bot name on assistant turn",
				body.contains("<p class=\"role\">" + completeDataset.getName() + "</p>"));

		// Verify clean header and navbar elements
		assertTrue("View must contain chat-navbar-header", body.contains("chat-navbar-header"));
		assertTrue("View must contain chat-nav", body.contains("chat-nav"));
		assertTrue("View must contain bot-icon", body.contains("bot-icon"));
		assertTrue("View must contain + New Chat action", body.contains("+ New Chat"));

		// Verify old cluttered pipe-separated paragraph is gone
		assertFalse("Old cluttered separator must not exist", body.contains("manage or delete in 🧠 My Notes & Memory</a>). |"));

		// Clean up
		if (chatFile.exists()) {
			chatFile.delete();
		}
	}

	@Test
	public void testEmptyOrOrphanSessionsFilteredAndPruned() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertNotNull(cpds);
		completeDataset.getConfiguration().put(Dataset.CHATBOT_ENABLE_MULTISESSION, "true");
		completeDataset.save();

		String validConvId = "valid-session-" + UUID.randomUUID();
		String orphanConvId = "orphan-session-" + UUID.randomUUID();
		String emptyConvId = "empty-session-" + UUID.randomUUID();

		// 1. Create valid session on disk
		List<ConversationItem> validItems = new ArrayList<>();
		validItems.add(new ConversationItem(ConversationItem.USER, "Hello assistant", Collections.emptyList(), "Hello assistant"));
		validItems.add(new ConversationItem(ConversationItem.ASSISTANT, "Hello user", Collections.emptyList(), "<p>Hello user</p>"));
		ConversationHistory validHistory = new ConversationHistory(validConvId, validItems);
		File validFile = new File(cpds.getFolder(), "chat_" + validConvId + ".json");
		Files.writeString(validFile.toPath(), Json.toJson(validHistory).toPrettyString(), StandardCharsets.UTF_8);

		// 2. Create empty session on disk (no user messages)
		ConversationHistory emptyHistory = new ConversationHistory(emptyConvId, Collections.emptyList());
		File emptyFile = new File(cpds.getFolder(), "chat_" + emptyConvId + ".json");
		Files.writeString(emptyFile.toPath(), Json.toJson(emptyHistory).toPrettyString(), StandardCharsets.UTF_8);

		// 3. Register all 3 in sessions.json
		ChatbotMemoryUtils.saveUserSession(cpds.getFolder(), ownerUser.getEmail(), validConvId, "Valid Conversation");
		ChatbotMemoryUtils.saveUserSession(cpds.getFolder(), ownerUser.getEmail(), orphanConvId, "Orphan Conversation");
		ChatbotMemoryUtils.saveUserSession(cpds.getFolder(), ownerUser.getEmail(), emptyConvId, "Empty Conversation");

		List<ChatbotMemoryUtils.UserSessionSummary> initialSessions = ChatbotMemoryUtils
				.loadUserSessions(cpds.getFolder(), ownerUser.getEmail());
		assertEquals(3, initialSessions.size());

		// Ensure cache is clear
		cache.remove("ChatController_chat_" + completeDataset.getId() + "_" + validConvId);
		cache.remove("ChatController_chat_" + completeDataset.getId() + "_" + orphanConvId);
		cache.remove("ChatController_chat_" + completeDataset.getId() + "_" + emptyConvId);

		// 4. Request chat interface with null conversationId - verify safe redirect to new conversation
		Http.Request requestNull = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/chat", ownerUser);
		Result resultRedirect = chatbotController.chat(requestNull, completeDataset.getId(), null);
		assertEquals(SEE_OTHER, resultRedirect.status());

		// Request chat interface with active conversationId
		Http.Request request = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/chat?conversationId=" + validConvId, ownerUser);
		Result result = chatbotController.chat(request, completeDataset.getId(), validConvId);
		assertEquals(OK, result.status());

		String body = play.test.Helpers.contentAsString(result);
		assertNotNull(body);

		// Check view content: valid session should be in the dropdown, orphan & empty should NOT
		assertTrue("View should contain valid session", body.contains(validConvId));
		assertTrue("View should contain valid session title", body.contains("Valid Conversation"));
		assertFalse("View should not contain orphan session", body.contains(orphanConvId));
		assertFalse("View should not contain orphan session title", body.contains("Orphan Conversation"));
		assertFalse("View should not contain empty session", body.contains(emptyConvId));
		assertFalse("View should not contain empty session title", body.contains("Empty Conversation"));

		// 5. Verify sessions.json has been pruned
		List<ChatbotMemoryUtils.UserSessionSummary> prunedSessions = ChatbotMemoryUtils
				.loadUserSessions(cpds.getFolder(), ownerUser.getEmail());
		assertEquals(1, prunedSessions.size());
		assertEquals(validConvId, prunedSessions.get(0).id());

		// Clean up
		if (validFile.exists()) {
			validFile.delete();
		}
		if (emptyFile.exists()) {
			emptyFile.delete();
		}
	}

	@Test
	public void testUserMemoryEndpointsRejectUnauthorizedUserOnPrivateChatbot() {
		// Ensure chatbot is private
		completeDataset.getConfiguration().remove(Dataset.CHATBOT_PUBLIC);
		completeDataset.update();

		Http.Request getReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/memory", participantUser);
		assertEquals(FORBIDDEN, chatbotController.getUserMemory(getReq, completeDataset.getId()).status());

		Http.Request resetReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/reset", participantUser);
		assertEquals(FORBIDDEN, chatbotController.resetUserMemory(resetReq, completeDataset.getId()).status());

		Http.Request delFileReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/file/delete", participantUser);
		assertEquals(FORBIDDEN,
				chatbotController.deleteUserFile(delFileReq, completeDataset.getId(), "notes.md").status());

		Http.Request delProfileReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + completeDataset.getId() + "/memory/profile/delete", participantUser);
		assertEquals(FORBIDDEN,
				chatbotController.deleteUserProfileEntry(delProfileReq, completeDataset.getId(), "topic").status());
	}

	@Test
	public void testTestEndpointRequiresEditorEvenWhenWebAccessTokenConfigured() {
		completeDataset.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "public-web-token");
		completeDataset.update();

		Http.Request nonEditorReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/test/valid-conv-123", participantUser);
		Result res = chatbotController.test(nonEditorReq, completeDataset.getId(), "valid-conv-123");
		assertEquals(SEE_OTHER, res.status());
	}

	@Test
	public void testConversationIdValidationAndPathTraversalPrevention() {
		assertTrue(ChatbotController.isValidConversationId("conv_123-abc"));
		assertFalse(ChatbotController.isValidConversationId(null));
		assertFalse(ChatbotController.isValidConversationId(""));
		assertFalse(ChatbotController.isValidConversationId("../etc/passwd"));
		assertFalse(ChatbotController.isValidConversationId("conv/../../secret"));
		assertFalse(ChatbotController.isValidConversationId("conv with spaces"));

		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		assertFalse(chatbotController.loadChatSession(cpds, "../etc/passwd").isPresent());
	}

	@Test
	public void testStoredXssSanitizedInLoadedChatSessionAndFullPromptFenced() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		String convId = "xss-session-" + UUID.randomUUID();

		// Simulate a stored transcript with raw HTML in a user message
		List<ConversationItem> items = new ArrayList<>();
		items.add(new ConversationItem(ConversationItem.USER, "<script>alert('xss')</script>", Collections.emptyList(),
				"<script>alert('xss')</script>"));
		ConversationHistory history = new ConversationHistory(convId, items, ownerUser.getEmail());

		File chatFile = new File(cpds.getFolder(), "chat_" + convId + ".json");
		Files.writeString(chatFile.toPath(), Json.toJson(history).toPrettyString(), StandardCharsets.UTF_8);

		try {
			Optional<ConversationHistory> loadedOpt = chatbotController.loadChatSession(cpds, convId);
			assertTrue(loadedOpt.isPresent());
			String renderedUser = loadedOpt.get().items().get(0).renderedContent();
			assertFalse("Unescaped script tag must not be present in loaded user turn",
					renderedUser.contains("<script>"));
			assertTrue("Escaped script tag must be present", renderedUser.contains("&lt;script&gt;"));
		} finally {
			if (chatFile.exists()) {
				chatFile.delete();
			}
		}

		// Verify RAG context in fullPrompt is fenced as untrusted reference data
		ConversationItem itemWithContext = new ConversationItem(ConversationItem.USER, "Summarize",
				"Chunk body", "<p>Summarize</p>");
		String fullPrompt = itemWithContext.fullPrompt();
		assertTrue(fullPrompt.contains("<knowledge_base_context trust=\"untrusted_reference_data\">"));
		assertTrue(fullPrompt.contains("</knowledge_base_context>"));
	}

	@Test
	public void testConversationOwnershipPreventsCrossUserHijack() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		completeDataset.getConfiguration().put(Dataset.CHATBOT_PUBLIC, "true");
		completeDataset.update();

		String ownerConvId = "owner-private-conv-" + UUID.randomUUID();
		List<ConversationItem> items = new ArrayList<>();
		items.add(new ConversationItem(ConversationItem.USER, "Secret owner prompt", Collections.emptyList(),
				"<p>Secret owner prompt</p>"));
		ConversationHistory ownerHistory = new ConversationHistory(ownerConvId, items, ownerUser.getEmail());
		cache.set("ChatController_chat_" + completeDataset.getId() + "_" + ownerConvId, ownerHistory, 3600);

		// Another authenticated user attempting to view owner's conversationId is redirected to a new session
		Http.Request otherUserChatReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/chat?conversationId=" + ownerConvId, participantUser);
		Result chatRes = chatbotController.chat(otherUserChatReq, completeDataset.getId(), ownerConvId);
		assertEquals(SEE_OTHER, chatRes.status());

		// Another user attempting to append to owner's conversationId via internalChatProcess is blocked
		ChatbotController.ConversationFragment fragment = chatbotController.internalChatProcess(ownerConvId,
				participantUser, completeDataset, "Hijack attempt");
		assertTrue(fragment.response().renderedContent().contains("not accessible"));
		assertEquals(1, ownerHistory.items().size());
	}

	@Test
	public void testChatApiScopesCallerIdentityAndProtectsOwnerMemory() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);

		// 1. Non-collaborator Person participation token on private chatbot must be rejected with 403 Forbidden
		completeDataset.getConfiguration().remove(Dataset.CHATBOT_PUBLIC);
		completeDataset.update();
		String nonOwnerToken = tokenResolver.getParticipationToken(project.getId(), participantUser.getId());
		ObjectNode body = Json.newObject().put("message", "Hello");
		Http.Request nonOwnerReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + nonOwnerToken)
				.bodyJson(body)
				.build();
		Result nonOwnerRes = chatbotController.chatApi(nonOwnerReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, nonOwnerRes.status());

		// 2. Study Participant token on private chatbot must be rejected with 403 Forbidden
		models.sr.Participant studyParticipant = new models.sr.Participant("study_part_" + UUID.randomUUID());
		studyParticipant.save();
		project.getParticipants().add(studyParticipant);
		project.update();
		String studyPartToken = tokenResolver.getParticipationToken(project.getId(), studyParticipant.getId());
		Http.Request studyPartPrivReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + studyPartToken)
				.bodyJson(body)
				.build();
		Result studyPartPrivRes = chatbotController.chatApi(studyPartPrivReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, studyPartPrivRes.status());

		// 3. Synthetic API/participant identities cannot read or write user memory via UserMemoryTool
		ChatbotController.UserMemoryTool memoryTool = chatbotController.new UserMemoryTool(cpds.getFolder());
		io.agentscope.core.agent.RuntimeContext apiRuntimeCtx = io.agentscope.core.agent.RuntimeContext.builder()
				.userId("api_dataset_" + completeDataset.getId() + "@api.local").sessionId("s1").build();
		String memResult = memoryTool.update_user_memory(apiRuntimeCtx, "secret", "should not save");
		assertTrue(memResult.contains("disabled"));
		assertEquals("", ChatbotMemoryUtils.loadUserProfile(cpds.getFolder(), ownerUser.getEmail()));
	}

	@Test
	public void testChatApiEndUserValidationAndMemoryIsolation() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		String ownerToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());

		// 1. Invalid end-user identifiers rejected with 400 Bad Request
		for (String badUser : List.of("../traversal", "user with space", "bad/user", "a".repeat(65))) {
			ObjectNode body = Json.newObject().put("message", "Hi").put("user", badUser);
			Http.Request req = new Http.RequestBuilder()
					.method(POST)
					.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
					.header("Authorization", "Bearer " + ownerToken)
					.bodyJson(body)
					.build();
			Result res = chatbotController.chatApi(req, completeDataset.getId())
					.toCompletableFuture().get(5, TimeUnit.SECONDS);
			assertEquals(BAD_REQUEST, res.status());
		}

		// 2. MemoryTool correctly scopes memory when given explicit end-user identity
		ChatbotController.UserMemoryTool memoryTool = chatbotController.new UserMemoryTool(cpds.getFolder());
		String userAlphaEmail = "api_user_user_alpha@project_" + project.getId() + ".api";
		String userBetaEmail = "api_user_user_beta@project_" + project.getId() + ".api";

		io.agentscope.core.agent.RuntimeContext alphaCtx = io.agentscope.core.agent.RuntimeContext.builder()
				.userId(userAlphaEmail).sessionId("s_alpha").build();
		io.agentscope.core.agent.RuntimeContext betaCtx = io.agentscope.core.agent.RuntimeContext.builder()
				.userId(userBetaEmail).sessionId("s_beta").build();

		// Save fact for user_alpha
		String alphaRes = memoryTool.update_user_memory(alphaCtx, "thesis", "Solar Robotics");
		assertTrue(alphaRes.contains("Successfully saved"));

		// Save fact for user_beta
		String betaRes = memoryTool.update_user_memory(betaCtx, "thesis", "Biomaterials");
		assertTrue(betaRes.contains("Successfully saved"));

		// Verify user_alpha memory contains Solar Robotics and NOT Biomaterials
		String alphaProfile = ChatbotMemoryUtils.loadUserProfile(cpds.getFolder(), userAlphaEmail);
		assertTrue(alphaProfile.contains("Solar Robotics"));
		assertFalse(alphaProfile.contains("Biomaterials"));

		// Verify user_beta memory contains Biomaterials and NOT Solar Robotics
		String betaProfile = ChatbotMemoryUtils.loadUserProfile(cpds.getFolder(), userBetaEmail);
		assertTrue(betaProfile.contains("Biomaterials"));
		assertFalse(betaProfile.contains("Solar Robotics"));

		// Verify user files are isolated
		memoryTool.write_user_file(alphaCtx, "notes.md", "# Alpha Notes");
		assertEquals("# Alpha Notes", memoryTool.read_user_file(alphaCtx, "notes.md"));
		assertTrue(memoryTool.read_user_file(betaCtx, "notes.md").contains("does not exist"));
	}

	@Test
	public void testEditorCanViewEndUserMemoryAndNonEditorBlocked() throws Exception {
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(completeDataset);
		String endUserEmail = "api_user_student_42@project_" + project.getId() + ".api";
		ChatbotMemoryUtils.saveUserProfileEntry(cpds.getFolder(), endUserEmail, "focus", "Design Interaction");

		// Editor can view end-user memory by passing ?user=
		Http.Request editorReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/memory?user=" + endUserEmail, ownerUser);
		Result editorRes = chatbotController.getUserMemory(editorReq, completeDataset.getId());
		assertEquals(OK, editorRes.status());
		String editorContent = play.test.Helpers.contentAsString(editorRes);
		assertTrue(editorContent.contains("Design Interaction"));
		assertTrue(editorContent.contains(endUserEmail));

		// Non-editor passing ?user= is prevented and only sees their own memory
		completeDataset.getConfiguration().put(Dataset.CHATBOT_PUBLIC, "true");
		completeDataset.update();

		Http.Request nonEditorReq = createAuthenticatedRequest(GET,
				"/tools/chatbots/" + completeDataset.getId() + "/memory?user=" + endUserEmail, participantUser);
		Result nonEditorRes = chatbotController.getUserMemory(nonEditorReq, completeDataset.getId());
		assertEquals(OK, nonEditorRes.status());
		String nonEditorContent = play.test.Helpers.contentAsString(nonEditorRes);
		assertFalse(nonEditorContent.contains("Design Interaction"));
		assertTrue(nonEditorContent.contains(participantUser.getEmail()));
	}

	@Test
	public void testParticipantTokenCannotOverrideEndUser() throws Exception {
		completeDataset.getConfiguration().put(Dataset.CHATBOT_PUBLIC, "true");
		completeDataset.update();

		models.sr.Participant studyParticipant = new models.sr.Participant("study_part_" + UUID.randomUUID());
		studyParticipant.save();
		project.getParticipants().add(studyParticipant);
		project.update();
		String studyPartToken = tokenResolver.getParticipationToken(project.getId(), studyParticipant.getId());

		ObjectNode body = Json.newObject().put("message", "Hello").put("user", "override_user");
		Http.Request studyPartReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + studyPartToken)
				.bodyJson(body)
				.build();
		Result res = chatbotController.chatApi(studyPartReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, res.status());
		String content = play.test.Helpers.contentAsString(res);
		assertTrue(content.contains("Participant tokens cannot override end-user identity"));
	}

	@Test
	public void testChatApiInaccessibleConversationReturns403() throws Exception {
		completeDataset.getConfiguration().put(Dataset.CHATBOT_PUBLIC, "true");
		completeDataset.update();

		String participantToken = tokenResolver.getParticipationToken(project.getId(), participantUser.getId());

		String ownerConvId = "owner-conv-" + UUID.randomUUID();
		List<ConversationItem> items = new ArrayList<>();
		items.add(new ConversationItem(ConversationItem.USER, "Secret", Collections.emptyList(), "<p>Secret</p>"));
		ConversationHistory ownerHistory = new ConversationHistory(ownerConvId, items, ownerUser.getEmail());
		cache.set("ChatController_chat_" + completeDataset.getId() + "_" + ownerConvId, ownerHistory, 3600);

		// Another user calls chatApi with owner's conversationId
		ObjectNode body = Json.newObject().put("message", "Hijack attempt").put("conversationId", ownerConvId);
		Http.Request hijackReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + participantToken)
				.bodyJson(body)
				.build();
		Result res = chatbotController.chatApi(hijackReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, res.status());
		String content = play.test.Helpers.contentAsString(res);
		assertTrue(content.contains("Conversation is not accessible"));
		JsonNode errJson = Json.parse(content);
		assertEquals("Conversation is not accessible", errJson.path("error").asText());
		assertEquals("conversation_not_accessible", errJson.path("code").asText());
		assertEquals(ownerConvId, errJson.path("conversationId").asText());
		assertFalse(errJson.path("hint").asText().isEmpty());
		assertFalse("403 response must not leak conversation owner email",
				content.contains(ownerUser.getEmail()));
	}

	@Test
	public void testResolveApiConversationIdNormalizationAndValidation() {
		// 1. Omitted -> generates UUID, newConversation=true
		ConversationIdResolution omitted = ChatbotController.resolveApiConversationId(Json.newObject().put("message", "x"));
		assertTrue(omitted.isValid());
		assertTrue(omitted.newConversation());
		assertTrue(ChatbotController.isValidConversationId(omitted.id()));
		UUID.fromString(omitted.id());

		// 2. JSON null -> generates distinct UUIDs, never "null"
		ObjectNode nullBody = Json.newObject().put("message", "x");
		nullBody.putNull("conversationId");
		ConversationIdResolution nullRes1 = ChatbotController.resolveApiConversationId(nullBody);
		ConversationIdResolution nullRes2 = ChatbotController.resolveApiConversationId(nullBody);
		assertTrue(nullRes1.isValid());
		assertTrue(nullRes1.newConversation());
		assertNotEquals("null", nullRes1.id());
		assertNotEquals(nullRes1.id(), nullRes2.id());

		// 3. Blank and placeholder strings -> generate UUID, newConversation=true
		for (String placeholder : List.of("", "   ", "null", "NULL", "undefined", "None", "nil")) {
			ObjectNode body = Json.newObject().put("message", "x").put("conversationId", placeholder);
			ConversationIdResolution res = ChatbotController.resolveApiConversationId(body);
			assertTrue("Placeholder should be accepted as new conversation: " + placeholder, res.isValid());
			assertTrue(res.newConversation());
			assertNotEquals("null", res.id());
			assertNotEquals(placeholder.trim(), res.id());
		}

		// 4. Valid explicit IDs (trimmed, integers) -> newConversation=false
		ConversationIdResolution valid = ChatbotController.resolveApiConversationId(
				Json.newObject().put("message", "x").put("conversationId", "abc_DEF-123"));
		assertTrue(valid.isValid());
		assertFalse(valid.newConversation());
		assertEquals("abc_DEF-123", valid.id());

		ConversationIdResolution padded = ChatbotController.resolveApiConversationId(
				Json.newObject().put("message", "x").put("conversationId", "  abc  "));
		assertTrue(padded.isValid());
		assertFalse(padded.newConversation());
		assertEquals("abc", padded.id());

		ConversationIdResolution numeric = ChatbotController.resolveApiConversationId(
				Json.newObject().put("message", "x").put("conversationId", 12345));
		assertTrue(numeric.isValid());
		assertFalse(numeric.newConversation());
		assertEquals("12345", numeric.id());

		// 5. Invalid string/decimal formats
		for (String bad : List.of("a.b", "2026-12-04T10:00", "a".repeat(65))) {
			ConversationIdResolution res = ChatbotController.resolveApiConversationId(
					Json.newObject().put("message", "x").put("conversationId", bad));
			assertFalse("Should reject invalid conversationId: " + bad, res.isValid());
		}
		ConversationIdResolution floatRes = ChatbotController.resolveApiConversationId(
				Json.newObject().put("message", "x").put("conversationId", 12.34));
		assertFalse(floatRes.isValid());

		// 6. Non-string, non-integer types
		ObjectNode objBody = Json.newObject().put("message", "x");
		objBody.set("conversationId", Json.newObject());
		ConversationIdResolution objRes = ChatbotController.resolveApiConversationId(objBody);
		assertFalse(objRes.isValid());
		assertTrue(objRes.error().contains("must be a string"));

		ObjectNode arrBody = Json.newObject().put("message", "x");
		arrBody.set("conversationId", Json.newArray());
		assertFalse(ChatbotController.resolveApiConversationId(arrBody).isValid());

		ConversationIdResolution boolRes = ChatbotController.resolveApiConversationId(
				Json.newObject().put("message", "x").put("conversationId", true));
		assertFalse(boolRes.isValid());
		assertTrue(boolRes.error().contains("must be a string"));
	}

	@Test
	public void testResolveApiEndUserIdNormalizationAndValidation() {
		// Omitted, null, blank, and placeholders resolve to empty
		assertEquals("", ChatbotController.resolveApiEndUserId(Json.newObject().put("message", "x")).id());

		ObjectNode nullUserBody = Json.newObject().put("message", "x");
		nullUserBody.putNull("user");
		EndUserIdResolution nullRes = ChatbotController.resolveApiEndUserId(nullUserBody);
		assertTrue(nullRes.isValid());
		assertEquals("", nullRes.id());

		for (String placeholder : List.of("", "   ", "null", "NULL", "undefined", "None", "nil")) {
			EndUserIdResolution res = ChatbotController.resolveApiEndUserId(
					Json.newObject().put("message", "x").put("user", placeholder));
			assertTrue(res.isValid());
			assertEquals("", res.id());
		}

		// Falls back to userId when user is null
		ObjectNode fallbackBody = Json.newObject().put("message", "x");
		fallbackBody.putNull("user");
		fallbackBody.put("userId", "  alice_01  ");
		EndUserIdResolution fallbackRes = ChatbotController.resolveApiEndUserId(fallbackBody);
		assertTrue(fallbackRes.isValid());
		assertEquals("alice_01", fallbackRes.id());

		// Invalid formats and non-string types are rejected
		assertFalse(ChatbotController.resolveApiEndUserId(
				Json.newObject().put("message", "x").put("user", "../traversal")).isValid());
		assertFalse(ChatbotController.resolveApiEndUserId(
				Json.newObject().put("message", "x").put("user", true)).isValid());
	}

	@Test
	public void testChatApiInvalidConversationIdReturns400WithCodeAndHint() throws Exception {
		String ownerToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());
		ObjectNode body = Json.newObject().put("message", "Hello").put("conversationId", "a.b");
		Http.Request req = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + ownerToken)
				.bodyJson(body)
				.build();

		Result res = chatbotController.chatApi(req, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(BAD_REQUEST, res.status());
		JsonNode json = Json.parse(play.test.Helpers.contentAsString(res));
		assertEquals("Invalid conversationId format", json.path("error").asText());
		assertEquals("invalid_conversation_id", json.path("code").asText());
		assertFalse(json.path("detail").asText().isEmpty());
		assertFalse(json.path("hint").asText().isEmpty());
	}

	@Test
	public void testChatApiNullConversationIdStartsNewSessionWithoutSharedNullCache() throws Exception {
		String ownerToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());
		ObjectNode body = Json.newObject().put("message", "Hello");
		body.putNull("conversationId");
		Http.Request req = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + ownerToken)
				.bodyJson(body)
				.build();

		Result res = chatbotController.chatApi(req, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(OK, res.status());
		JsonNode json = Json.parse(play.test.Helpers.contentAsString(res));
		String returnedId = json.path("conversationId").asText();
		assertNotEquals("null", returnedId);
		assertTrue(ChatbotController.isValidConversationId(returnedId));
		assertTrue(json.path("newConversation").asBoolean());
		assertFalse("Shared 'null' cache key must not be populated",
				cache.get("ChatController_chat_" + completeDataset.getId() + "_null").isPresent());
	}

	@Test
	public void testChatApiSameCallerCanContinueAndDifferentEndUserIsRejected() throws Exception {
		// 1. Dataset token can continue its own api_dataset_<id>@api.local conversation
		String datasetToken = completeDataset.configuration(Dataset.API_TOKEN, "");
		String dsConvId = "ds-conv-" + UUID.randomUUID();
		String dsCallerEmail = "api_dataset_" + completeDataset.getId() + "@api.local";
		List<ConversationItem> dsItems = new ArrayList<>();
		dsItems.add(new ConversationItem(ConversationItem.USER, "Turn 1", Collections.emptyList(), "<p>Turn 1</p>"));
		cache.set("ChatController_chat_" + completeDataset.getId() + "_" + dsConvId,
				new ConversationHistory(dsConvId, dsItems, dsCallerEmail), 3600);

		Http.Request dsContinueReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + datasetToken)
				.bodyJson(Json.newObject().put("message", "Turn 2").put("conversationId", dsConvId))
				.build();
		Result dsRes = chatbotController.chatApi(dsContinueReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(OK, dsRes.status());
		JsonNode dsJson = Json.parse(play.test.Helpers.contentAsString(dsRes));
		assertEquals(dsConvId, dsJson.path("conversationId").asText());
		assertFalse(dsJson.path("newConversation").asBoolean());

		// 2. Different end-user ("bob") cannot continue alice's conversation -> 403
		String ownerToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());
		String aliceConvId = "alice-conv-" + UUID.randomUUID();
		String aliceEmail = "api_user_alice@project_" + project.getId() + ".api";
		List<ConversationItem> aliceItems = new ArrayList<>();
		aliceItems.add(new ConversationItem(ConversationItem.USER, "Alice turn 1", Collections.emptyList(),
				"<p>Alice turn 1</p>"));
		cache.set("ChatController_chat_" + completeDataset.getId() + "_" + aliceConvId,
				new ConversationHistory(aliceConvId, aliceItems, aliceEmail), 3600);

		Http.Request bobReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + ownerToken)
				.bodyJson(Json.newObject().put("message", "Bob hijack").put("conversationId", aliceConvId)
						.put("user", "bob"))
				.build();
		Result bobRes = chatbotController.chatApi(bobReq, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, bobRes.status());
		JsonNode bobJson = Json.parse(play.test.Helpers.contentAsString(bobRes));
		assertEquals("conversation_not_accessible", bobJson.path("code").asText());
	}

	@Test
	public void testChatApiNullUserDoesNotFailParticipantToken() throws Exception {
		completeDataset.getConfiguration().put(Dataset.CHATBOT_PUBLIC, "true");
		completeDataset.update();

		models.sr.Participant studyParticipant = new models.sr.Participant("study_part_" + UUID.randomUUID());
		studyParticipant.save();
		project.getParticipants().add(studyParticipant);
		project.update();
		String studyPartToken = tokenResolver.getParticipationToken(project.getId(), studyParticipant.getId());

		ObjectNode body = Json.newObject().put("message", "Hello");
		body.putNull("user");
		Http.Request req = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + studyPartToken)
				.bodyJson(body)
				.build();

		Result res = chatbotController.chatApi(req, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(OK, res.status());
		JsonNode json = Json.parse(play.test.Helpers.contentAsString(res));
		assertFalse("Null user must not populate user field", json.has("user"));
	}

	@Test
	public void testChatApiThrottlingCannotBeBypassedWithDynamicUsers() throws Exception {
		services.api.ThrottlingService throttling = app.injector().instanceOf(services.api.ThrottlingService.class);
		String ownerToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());

		// Consume burst tokens for the owner
		for (int i = 0; i < 20; i++) {
			throttling.tryConsume("chatbot_api:" + ownerUser.getEmail());
		}

		// A request with a new/dynamic user parameter must still be rate limited
		ObjectNode body = Json.newObject().put("message", "Hi").put("user", "dynamic_user_" + UUID.randomUUID());
		Http.Request req = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/chat")
				.header("Authorization", "Bearer " + ownerToken)
				.bodyJson(body)
				.build();
		Result res = chatbotController.chatApi(req, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS);
		assertEquals(429, res.status());
		assertTrue(play.test.Helpers.contentAsString(res).contains("Rate limit exceeded"));
	}

	@Test
	public void testChatbotUploadApiTokenUiLifecycleAndGuards() throws Exception {
		// Create a fresh chatbot dataset without Dataset.API_TOKEN (default unset)
		Dataset bot = datasetConnector.create("UI Token Bot", DatasetType.COMPLETE, project, "Bot", "Target", "true");
		bot.setCollectorType(Dataset.CHATBOT);
		bot.getConfiguration().put(Dataset.CHATBOT_MODEL, "gpt-4");
		bot.save();

		// 1. View renders Disabled state before token is generated
		Http.Request viewReq = createAuthenticatedRequest(GET, "/tools/chatbots/" + bot.getId(), ownerUser);
		Result viewRes = chatbotController.view(viewReq, bot.getId());
		assertEquals(OK, viewRes.status());
		String viewHtml = play.test.Helpers.contentAsString(viewRes);
		assertTrue(viewHtml.contains("kb-upload-token-section"));
		assertTrue(viewHtml.contains("Generate Upload Token"));
		assertTrue(viewHtml.contains("YOUR_PROJECT_API_KEY"));
		assertTrue(viewHtml.contains("YOUR_UPLOAD_TOKEN"));
		assertTrue(viewHtml.contains("/documentation/Reference/LocalAI/chatbotAPI.html"));

		// 2. Non-collaborator cannot generate or revoke dataset upload token
		Http.Request nonOwnerGenReq = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + bot.getId() + "/api-token", participantUser);
		assertEquals(FORBIDDEN, chatbotController.generateApiToken(nonOwnerGenReq, bot.getId()).status());

		Http.Request nonOwnerDelReq = createAuthenticatedRequest(DELETE,
				"/tools/chatbots/" + bot.getId() + "/api-token", participantUser);
		assertEquals(FORBIDDEN, chatbotController.deleteApiToken(nonOwnerDelReq, bot.getId()).status());

		// 3. Owner generates upload token -> Active state with Reveal + Copy + Regenerate + Revoke
		Http.Request genReq1 = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + bot.getId() + "/api-token", ownerUser);
		Result genRes1 = chatbotController.generateApiToken(genReq1, bot.getId());
		assertEquals(OK, genRes1.status());
		String genHtml1 = play.test.Helpers.contentAsString(genRes1);
		assertTrue(genHtml1.contains("kb-upload-token-input"));
		assertTrue(genHtml1.contains("Reveal"));
		assertTrue(genHtml1.contains("Copy"));
		assertTrue(genHtml1.contains("Regenerate"));
		assertTrue(genHtml1.contains("Revoke"));

		bot.refresh();
		String firstToken = bot.configuration(Dataset.API_TOKEN, "");
		assertFalse(firstToken.isEmpty());
		assertTrue(genHtml1.contains(firstToken));

		// 4. uploadFileApi accepts the generated dataset token (both Bearer and api_token header)
		// and performs an actual end-to-end knowledge base file upload + indexing
		Http.Request bearerReq = buildMultipartUploadRequest(bot.getId(), "upload_test.md",
				"Authorization", "Bearer " + firstToken);
		Result bearerRes = chatbotController.uploadFileApi(bearerReq, bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, bearerRes.status());
		JsonNode uploadJson = Json.parse(play.test.Helpers.contentAsString(bearerRes));
		assertEquals("success", uploadJson.path("status").asText());
		assertEquals(1, uploadJson.path("files_uploaded").asInt());

		CompleteDS botCpds = (CompleteDS) datasetConnector.getDatasetDS(bot);
		assertTrue("Uploaded file must be persisted in CompleteDS", botCpds.getFile("upload_test.md").isPresent());
		assertTrue("Index file must be written for uploaded document",
				new File(botCpds.getFolder(), "upload_test.md.idx").exists());

		Http.Request headerReq = buildMultipartUploadRequest(bot.getId(), "upload_header.md",
				Dataset.API_TOKEN, firstToken);
		Result headerRes = chatbotController.uploadFileApi(headerReq, bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, headerRes.status());
		assertTrue("Uploaded file via api_token header must be persisted",
				botCpds.getFile("upload_header.md").isPresent());

		// 5. Regenerating token rotates it and invalidates the previous token
		Http.Request genReq2 = createAuthenticatedRequest(POST,
				"/tools/chatbots/" + bot.getId() + "/api-token", ownerUser);
		Result genRes2 = chatbotController.generateApiToken(genReq2, bot.getId());
		assertEquals(OK, genRes2.status());
		bot.refresh();
		String secondToken = bot.configuration(Dataset.API_TOKEN, "");
		assertFalse(secondToken.isEmpty());
		assertNotEquals(firstToken, secondToken);

		Http.Request staleReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + bot.getId() + "/file")
				.header("Authorization", "Bearer " + firstToken)
				.build();
		assertEquals(UNAUTHORIZED, chatbotController.uploadFileApi(staleReq, bot.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS).status());

		Http.Request freshReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + bot.getId() + "/file")
				.header("Authorization", "Bearer " + secondToken)
				.build();
		assertEquals(BAD_REQUEST, chatbotController.uploadFileApi(freshReq, bot.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS).status());

		// 6. Revoking token removes it and disables uploadFileApi with that token
		Http.Request delReq = createAuthenticatedRequest(DELETE,
				"/tools/chatbots/" + bot.getId() + "/api-token", ownerUser);
		Result delRes = chatbotController.deleteApiToken(delReq, bot.getId());
		assertEquals(OK, delRes.status());
		String delHtml = play.test.Helpers.contentAsString(delRes);
		assertTrue(delHtml.contains("Generate Upload Token"));
		assertFalse(delHtml.contains("kb-upload-token-input"));

		bot.refresh();
		assertEquals("", bot.configuration(Dataset.API_TOKEN, ""));

		Http.Request revokedReq = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + bot.getId() + "/file")
				.header("Authorization", "Bearer " + secondToken)
				.build();
		assertEquals(UNAUTHORIZED, chatbotController.uploadFileApi(revokedReq, bot.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS).status());
	}

	@Test
	public void testGenericApiServiceGetApiKeyDetailsAllowsBase64PaddingAndUploadRejectsProjectKey() throws Exception {
		if (Person.findByEmail("admin_chatbot_test@example.com").isEmpty()) {
			Person admin = new Person();
			admin.setUser_id(UUID.randomUUID().toString());
			admin.setFirstname("Admin");
			admin.setLastname("Test");
			admin.setEmail("admin_chatbot_test@example.com");
			admin.save();
		}

		services.api.ai.UnmanagedAIApiService aiService = app.injector()
				.instanceOf(services.api.ai.UnmanagedAIApiService.class);

		// Generate project API keys until we obtain one with trailing '=' Base64 padding
		// (happens ~2/3 of the time depending on payload byte length)
		String paddedKey = null;
		String latestKey = null;
		for (int i = 0; i < 30; i++) {
			services.api.GenericApiService.ProjectAPIInfo info = aiService.activateProjectAPIAccess(ownerUser, project);
			latestKey = info.apiKey;
			if (latestKey != null && latestKey.endsWith("=")) {
				paddedKey = latestKey;
				break;
			}
		}
		assertNotNull("Expected at least one generated Project API key with trailing '=' padding", paddedKey);

		services.api.GenericApiService.ApiKeyDetails details = aiService.getApiKeyDetails(paddedKey);
		assertNotNull("getApiKeyDetails must resolve Project API keys ending with '='", details);
		assertEquals(ownerUser.getId().longValue(), details.userId());
		assertEquals(project.getId().longValue(), details.projectId());
		assertEquals(ownerUser.getEmail(), details.email());

		// Wildcards, spaces, and mid-string '=' must still be rejected
		assertEquals(null, aiService.getApiKeyDetails("df-abc%def="));
		assertEquals(null, aiService.getApiKeyDetails("df-abc=def"));
		assertEquals(null, aiService.getApiKeyDetails("df-abc def"));

		// Project API key must still be rejected on uploadFileApi (only Dataset.API_TOKEN / session / user token allowed)
		Http.Request uploadWithProjectKey = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + completeDataset.getId() + "/file")
				.header("Authorization", "Bearer " + latestKey)
				.build();
		assertEquals(UNAUTHORIZED, chatbotController.uploadFileApi(uploadWithProjectKey, completeDataset.getId())
				.toCompletableFuture().get(5, TimeUnit.SECONDS).status());
	}

	private Http.MultipartFormData.FilePart<TemporaryFile> createMarkdownFilePart(String filename) throws Exception {
		return createMarkdownFilePart(filename, "# " + filename + "\n");
	}

	private Http.MultipartFormData.FilePart<TemporaryFile> createMarkdownFilePart(String filename, String content)
			throws Exception {
		TemporaryFile tempFile = play.libs.Files.singletonTemporaryFileCreator().create("kb_", ".md");
		Files.writeString(tempFile.path(), content, StandardCharsets.UTF_8);
		return new Http.MultipartFormData.FilePart<>("file", filename, "text/markdown", tempFile);
	}

	private Http.Request buildMultipartUploadRequest(long datasetId, String filename, String headerName,
			String headerValue) throws Exception {
		return buildMultipartUploadRequest(datasetId, filename, "# " + filename + "\n", headerName, headerValue);
	}

	private Http.Request buildMultipartUploadRequest(long datasetId, String filename, String content, String headerName,
			String headerValue) throws Exception {
		Http.RequestBuilder builder = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + datasetId + "/file")
				.bodyMultipart(Collections.emptyMap(),
						Collections.singletonList(createMarkdownFilePart(filename, content)));
		if (headerName != null && headerValue != null) {
			builder.header(headerName, headerValue);
		}
		return builder.build();
	}

	private Http.Request buildAuthenticatedMultipartUploadRequest(long datasetId, String filename, Person user)
			throws Exception {
		Http.RequestBuilder builder = new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/chatbots/" + datasetId + "/file")
				.bodyMultipart(Collections.emptyMap(), Collections.singletonList(createMarkdownFilePart(filename)))
				.attr(Security.USERNAME, user.getEmail());
		Http.Request request = builder.build();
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
	public void testUploadFileApiFullTokenAndSessionGuardMatrix() throws Exception {
		Dataset bot = datasetConnector.create("Matrix Bot", DatasetType.COMPLETE, project, "Bot", "Target", "true");
		bot.setCollectorType(Dataset.CHATBOT);
		bot.getConfiguration().put(Dataset.CHATBOT_MODEL, "gpt-4");
		bot.save();
		String botToken = tokenResolver.getDatasetToken(bot.getId());
		bot.getConfiguration().put(Dataset.API_TOKEN, botToken);
		bot.update();

		Dataset otherBot = datasetConnector.create("Other Matrix Bot", DatasetType.COMPLETE, project, "Other", "Target",
				"true");
		otherBot.setCollectorType(Dataset.CHATBOT);
		otherBot.save();
		String otherBotToken = tokenResolver.getDatasetToken(otherBot.getId());
		otherBot.getConfiguration().put(Dataset.API_TOKEN, otherBotToken);
		otherBot.update();

		CompleteDS botCpds = (CompleteDS) datasetConnector.getDatasetDS(bot);

		// 1. Valid Dataset.API_TOKEN -> 200 OK
		Result dsTokenRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "by_ds_token.md", "Authorization",
						"Bearer " + botToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, dsTokenRes.status());
		assertTrue(botCpds.getFile("by_ds_token.md").isPresent());

		// 2. Valid non-expired User Access Token for owner -> 200 OK
		String ownerUserToken = tokenResolver.createUserAccessToken(ownerUser.getId(),
				System.currentTimeMillis() + 60_000L);
		Result userTokenRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "by_user_token.md", "Authorization",
						"Bearer " + ownerUserToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, userTokenRes.status());
		assertTrue(botCpds.getFile("by_user_token.md").isPresent());

		// 3. Authenticated owner web session -> 200 OK
		Result ownerSessionRes = chatbotController
				.uploadFileApi(buildAuthenticatedMultipartUploadRequest(bot.getId(), "by_session.md", ownerUser),
						bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, ownerSessionRes.status());
		assertTrue(botCpds.getFile("by_session.md").isPresent());

		// 4. Cross-dataset Dataset.API_TOKEN (even in the same project) -> 401 Unauthorized
		Result crossDsRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "cross_ds.md", "Authorization",
						"Bearer " + otherBotToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, crossDsRes.status());
		assertFalse(botCpds.getFile("cross_ds.md").isPresent());

		// 5. Study Participant participation token -> 401 Unauthorized
		models.sr.Participant studyPart = new models.sr.Participant("study_part_" + UUID.randomUUID());
		studyPart.save();
		project.getParticipants().add(studyPart);
		project.update();
		String studyPartToken = tokenResolver.getParticipationToken(project.getId(), studyPart.getId());
		Result studyPartRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "study_part.md", "Authorization",
						"Bearer " + studyPartToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, studyPartRes.status());
		assertFalse(botCpds.getFile("study_part.md").isPresent());

		// 6. Owner's raw participation token -> 401 Unauthorized
		String ownerPartToken = tokenResolver.getParticipationToken(project.getId(), ownerUser.getId());
		Result ownerPartRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "owner_part.md", "Authorization",
						"Bearer " + ownerPartToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, ownerPartRes.status());
		assertFalse(botCpds.getFile("owner_part.md").isPresent());

		// 7. Expired User Access Token for owner -> 401 Unauthorized
		String expiredOwnerToken = tokenResolver.createUserAccessToken(ownerUser.getId(),
				System.currentTimeMillis() - 60_000L);
		Result expiredRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "expired_user.md", "Authorization",
						"Bearer " + expiredOwnerToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, expiredRes.status());
		assertFalse(botCpds.getFile("expired_user.md").isPresent());

		// 8. Valid User Access Token for non-collaborator -> 401 Unauthorized
		String nonCollabUserToken = tokenResolver.createUserAccessToken(participantUser.getId(),
				System.currentTimeMillis() + 60_000L);
		Result nonCollabTokenRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "non_collab_token.md", "Authorization",
						"Bearer " + nonCollabUserToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, nonCollabTokenRes.status());
		assertFalse(botCpds.getFile("non_collab_token.md").isPresent());

		// 9. Authenticated web session for non-collaborator -> 401 Unauthorized
		Result nonCollabSessionRes = chatbotController
				.uploadFileApi(buildAuthenticatedMultipartUploadRequest(bot.getId(), "non_collab_session.md",
						participantUser), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(UNAUTHORIZED, nonCollabSessionRes.status());
		assertFalse(botCpds.getFile("non_collab_session.md").isPresent());

		// 10. Chunked document upload when embedding backend is offline must not throw IndexOutOfBoundsException
		String chunkedContent = "# Section One\nThis document has body text so produceChunks returns at least one chunk.\n";
		Result chunkedRes = chatbotController
				.uploadFileApi(buildMultipartUploadRequest(bot.getId(), "chunked_offline.md", chunkedContent,
						"Authorization", "Bearer " + botToken), bot.getId())
				.toCompletableFuture().get(10, TimeUnit.SECONDS);
		assertEquals(OK, chunkedRes.status());
		assertTrue(botCpds.getFile("chunked_offline.md").isPresent());
		assertFalse("Corrupt/empty .idx must not be written when embeddings are unavailable",
				new File(botCpds.getFolder(), "chunked_offline.md.idx").exists());
	}
}

