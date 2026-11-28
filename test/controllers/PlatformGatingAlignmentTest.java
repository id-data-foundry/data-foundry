package controllers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.Before;
import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import controllers.tools.ActorController;
import controllers.tools.ChatbotController;
import datasets.DatasetConnector;
import models.Collaboration;
import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import models.Subscription;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import play.test.WithApplication;

public class PlatformGatingAlignmentTest extends WithApplication {

	private ProjectsController projectsController;
	private DatasetsController datasetsController;
	private ActorController actorController;
	private ChatbotController chatbotController;
	private DatasetConnector datasetConnector;
	private SessionStore sessionStore;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.build();
	}

	@Before
	public void setUp() {
		projectsController = app.injector().instanceOf(ProjectsController.class);
		datasetsController = app.injector().instanceOf(DatasetsController.class);
		actorController = app.injector().instanceOf(ActorController.class);
		chatbotController = app.injector().instanceOf(ChatbotController.class);
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		sessionStore = app.injector().instanceOf(SessionStore.class);
	}

	private Person createPerson(String email) {
		Person person = new Person();
		person.setUser_id(UUID.randomUUID().toString());
		person.setFirstname("Test");
		person.setLastname("User");
		person.setEmail(email);
		person.save();
		return person;
	}

	private Http.Request authenticateRequest(Http.Request request, Person person) {
		PlayWebContext context = new PlayWebContext(request);
		ProfileManager manager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(person.getEmail());
		profile.addAttribute(Person.USER_NAME, person.getEmail());
		profile.addAttribute(Person.USER_ID, person.getId());
		manager.save(true, profile, false);
		return context.supplementRequest(request);
	}

	@Test
	public void testCollaboratorCanDeleteCollaborativeExport() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Collab Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Dataset exportDs = datasetConnector.create("Saved Export", DatasetType.COMPLETE, project, "desc", "", "", "MIT");
		exportDs.setCollectorType(Dataset.SAVED_EXPORT);
		exportDs.save();

		project.getDatasets().add(exportDs);
		project.update();

		assertNotNull(Dataset.find.byId(exportDs.getId()));

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("GET", "/datasets/" + exportDs.getId() + "/delete");
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = datasetsController.delete(request, exportDs.getId());
		assertEquals(Helpers.SEE_OTHER, result.status());
		assertEquals("Saved export deleted.", result.session().get("message").orElse(""));
		assertNull(Dataset.find.byId(exportDs.getId()));
	}

	@Test
	public void testCollaboratorCanResetDataset() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Reset Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Dataset ds = datasetConnector.create("IoT Dataset", DatasetType.IOT, project, "desc", "", "", "MIT");
		ds.save();
		project.getDatasets().add(ds);
		project.update();

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("POST", "/datasets/" + ds.getId() + "/reset");
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = datasetsController.resetDataset(request, ds.getId());
		assertEquals(Helpers.SEE_OTHER, result.status());
		assertEquals("/datasets/" + ds.getId(), result.redirectLocation().orElse(""));
		assertEquals("Dataset was reset.", result.session().get("message").orElse(""));
	}

	@Test
	public void testCollaboratorCanAddActor() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Actor Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Map<String, String> formMap = new HashMap<>();
		formMap.put("name", "Test Actor");
		formMap.put("description", "An actor created by collaborator");

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("POST", "/tools/actor/" + project.getId() + "/add")
				.bodyForm(formMap);
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = actorController.add(request, project.getId());
		assertEquals(Helpers.SEE_OTHER, result.status());

		Project reloaded = Project.find.byId(project.getId());
		boolean hasActor = reloaded.getDatasets().stream().anyMatch(d -> "Test Actor".equals(d.getName()));
		assertTrue(hasActor);
	}

	@Test
	public void testCollaboratorCanAddChatbot() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Chatbot Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Map<String, String> formMap = new HashMap<>();
		formMap.put("name", "Test Chatbot");
		formMap.put("license", "MIT");

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("POST", "/tools/chatbots/" + project.getId() + "/add")
				.bodyForm(formMap);
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = chatbotController.add(request, project.getId());
		assertEquals(Helpers.SEE_OTHER, result.status());

		Project reloaded = Project.find.byId(project.getId());
		boolean hasBot = reloaded.getDatasets().stream().anyMatch(d -> "Test Chatbot".equals(d.getName()));
		assertTrue(hasBot);
	}

	@Test
	public void testCollaboratorCanRemoveSubscription() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Sub Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Person subscriber = createPerson("sub_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Subscription subscription = new Subscription(subscriber, project);
		subscription.save();
		project.getSubscribers().add(subscription);
		project.update();

		assertEquals(1, project.getSubscribers().size());

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("GET",
				"/projects/" + project.getId() + "/subscribers/" + subscriber.getId() + "/remove");
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = projectsController.removeSubscription(request, project.getId(), subscriber.getId());
		assertEquals(Helpers.SEE_OTHER, result.status());
		assertEquals("/projects/" + project.getId(), result.redirectLocation().orElse(""));
		assertEquals("Subscription removed.", result.session().get("message").orElse(""));

		Project reloaded = Project.find.byId(project.getId());
		assertTrue(reloaded.getSubscribers().isEmpty());
	}

	@Test
	public void testCollaboratorProjectApiAccess() {
		Person owner = createPerson("owner_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("API Project", owner, "Intro", false, false);
		project.save();

		Person collaborator = createPerson("collab_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Collaboration collaboration = new Collaboration(collaborator, project);
		collaboration.save();

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("GET",
				"/projects/" + project.getId() + "/api/access");
		Http.Request request = authenticateRequest(requestBuilder.build(), collaborator);

		Result result = projectsController.projectApiAccess(request, project.getId());
		assertEquals(Helpers.OK, result.status());
	}
}
