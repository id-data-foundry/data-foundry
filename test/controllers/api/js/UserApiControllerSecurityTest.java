package controllers.api.js;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.GONE;
import static play.test.Helpers.GET;
import static play.test.Helpers.POST;
import static play.test.Helpers.contentAsString;
import static play.test.Helpers.route;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.junit.Before;
import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import datasets.DatasetConnector;
import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import models.ds.EntityDS;
import models.sr.Participant;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.mvc.Result;
import play.mvc.Security;
import play.test.WithApplication;
import utils.auth.TokenResolverUtil;

public class UserApiControllerSecurityTest extends WithApplication {

	private UserApiController userApiController;
	private ResearcherApiController researcherApiController;
	private DatasetConnector datasetConnector;
	private TokenResolverUtil tokenResolver;
	private SessionStore sessionStore;

	private Person ownerUser;
	private Person participantUser;
	private Person strangerUser;
	private Project publicProject;
	private Dataset entityDataset;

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
		userApiController = app.injector().instanceOf(UserApiController.class);
		researcherApiController = app.injector().instanceOf(ResearcherApiController.class);
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		tokenResolver = app.injector().instanceOf(TokenResolverUtil.class);
		sessionStore = app.injector().instanceOf(SessionStore.class);

		ownerUser = createPerson("owner");
		participantUser = createPerson("participant");
		strangerUser = createPerson("stranger");

		publicProject = Project.create("Public Security Project " + UUID.randomUUID(), ownerUser, "Public Description", false, false);
		publicProject.setPublicProject(true);
		publicProject.save();

		Participant p = Participant.createInstance("Enrolled", "Participant", participantUser.getEmail(), publicProject);
		publicProject.getParticipants().add(p);
		publicProject.update();

		entityDataset = datasetConnector.create("User Profile DS", DatasetType.ENTITY, publicProject, "Entity DS", "Target", "true");
		entityDataset.save();
	}

	private Http.Request createAuthenticatedPostRequest(String uri, Person user, Map<String, String> formFields) {
		Http.RequestBuilder requestBuilder = new Http.RequestBuilder()
				.method(POST)
				.uri(uri)
				.bodyForm(formFields);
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
	public void testRetiredUserApiReturns410GoneAndNeverMutatesProfileOrLeaksTokens() {
		String ownerToken = tokenResolver.getParticipationToken(publicProject.getId(), ownerUser.getId());
		String strangerToken = tokenResolver.getParticipationToken(publicProject.getId(), strangerUser.getId());
		String ownerStableEntityId = tokenResolver.getStableParticipationToken(publicProject.getId(), ownerUser.getId());

		// 1. /api/v1/:id/user.js returns 410 Gone with console.error guidance, no-store caching, and nosniff
		Result jsRes = route(app, new Http.RequestBuilder().method(GET).uri("/api/v1/" + publicProject.getId() + "/user.js"));
		assertEquals(GONE, jsRes.status());
		assertEquals("no-store, private", jsRes.header("Cache-Control").orElse(""));
		assertEquals("nosniff", jsRes.header("X-Content-Type-Options").orElse(""));
		assertTrue(contentAsString(jsRes).contains("console.error"));
		assertFalse(contentAsString(jsRes).contains(ownerToken));

		// 2. Profile write returns 410 Gone for both stranger and owner and writes nothing to EntityDS
		Map<String, String> form = new HashMap<>();
		form.put("key", "secret_preference");
		form.put("value", "malicious_override");

		Result strangerSetRes = userApiController.setItem(
				createAuthenticatedPostRequest("/api/v1/" + publicProject.getId() + "/user/profile/" + strangerToken, strangerUser, form),
				publicProject.getId(), strangerToken);
		assertEquals(GONE, strangerSetRes.status());

		Result ownerSetRes = userApiController.setItem(
				createAuthenticatedPostRequest("/api/v1/" + publicProject.getId() + "/user/profile/" + ownerToken, ownerUser, form),
				publicProject.getId(), ownerToken);
		assertEquals(GONE, ownerSetRes.status());

		EntityDS entityDS = (EntityDS) datasetConnector.getDatasetDS(entityDataset);
		assertTrue(entityDS.getItem(ownerStableEntityId, Optional.empty()).isEmpty());

		// 3. File upload returns 410 Gone
		Result uploadRes = userApiController.uploadFile(
				createAuthenticatedPostRequest("/api/v1/" + publicProject.getId() + "/user/upload/" + ownerToken, ownerUser, Collections.emptyMap()),
				publicProject.getId(), ownerToken);
		assertEquals(GONE, uploadRes.status());
		assertEquals("no-store, private", uploadRes.header("Cache-Control").orElse(""));
	}

	@Test
	public void testRetiredResearcherApiReturns410GoneAcrossAllRoutes() throws Exception {
		Result jsRes = route(app, new Http.RequestBuilder().method(GET).uri("/api/v1/researcher.js"));
		assertEquals(GONE, jsRes.status());
		assertEquals("no-store, private", jsRes.header("Cache-Control").orElse(""));
		assertEquals("nosniff", jsRes.header("X-Content-Type-Options").orElse(""));
		assertTrue(contentAsString(jsRes).contains("console.error"));

		Result csvRes = researcherApiController.getDataCSV(
				new Http.RequestBuilder().method(GET).uri("/api/v1/researcher/getData/" + entityDataset.getId() + ".csv").build(),
				entityDataset.getId(), "", -1L, -1L, -1L).toCompletableFuture().get();
		assertEquals(GONE, csvRes.status());
		assertEquals("no-store, private", csvRes.header("Cache-Control").orElse(""));

		Result jsonRes = researcherApiController.getDataJson(
				new Http.RequestBuilder().method(GET).uri("/api/v1/researcher/getData/" + entityDataset.getId() + ".json").build(),
				entityDataset.getId(), "", -1L, -1L, -1L).toCompletableFuture().get();
		assertEquals(GONE, jsonRes.status());
		assertEquals("no-store, private", jsonRes.header("Cache-Control").orElse(""));
	}
}
