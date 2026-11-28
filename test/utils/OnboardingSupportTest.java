package utils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.NO_CONTENT;
import static play.mvc.Http.Status.OK;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.ConfigFactory;

import controllers.ProjectsController;
import controllers.UsersController;
import models.OnboardingState;
import models.Person;
import models.Project;
import play.Application;
import play.Environment;
import play.Mode;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import utils.components.OnboardingMessage;
import utils.components.OnboardingSupport;
import utils.conf.ConfigurationUtils;
import utils.conf.Configurator;

public class OnboardingSupportTest {

	private Application buildApp(Map<String, Object> extraConfig) {
		GuiceApplicationBuilder builder = new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true);
		for (Map.Entry<String, Object> entry : extraConfig.entrySet()) {
			builder = builder.configure(entry.getKey(), entry.getValue());
		}
		return builder.build();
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

	private Http.Request authenticateRequest(Http.Request request, Person person, SessionStore sessionStore) {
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
	public void testConfiguratorDefaultsToFalseWhenKeyOmitted() {
		Configurator configurator = new Configurator(new Environment(Mode.TEST), ConfigFactory.empty());
		assertFalse("Onboarding should default to false when df.features.onboarding is omitted",
				configurator.isOnboardingEnabled());

		Configurator explicitTrue = new Configurator(new Environment(Mode.TEST),
				ConfigFactory.parseMap(Map.of(ConfigurationUtils.DF_FEATURES_ONBOARDING, true)));
		assertTrue("Onboarding should be enabled when df.features.onboarding is true",
				explicitTrue.isOnboardingEnabled());
	}

	@Test
	public void testOnboardingHiddenByDefaultAcrossServiceAndUI() {
		Application app = buildApp(Map.of());
		Helpers.running(app, () -> {
			Configurator configurator = app.injector().instanceOf(Configurator.class);
			OnboardingSupport onboardingSupport = app.injector().instanceOf(OnboardingSupport.class);
			ProjectsController projectsController = app.injector().instanceOf(ProjectsController.class);
			UsersController usersController = app.injector().instanceOf(UsersController.class);
			SessionStore sessionStore = app.injector().instanceOf(SessionStore.class);

			assertFalse(configurator.isOnboardingEnabled());
			assertFalse(onboardingSupport.isEnabled());

			Person user = createPerson("onboard_off_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
			assertEquals(OnboardingState.ACTIVE.ordinal(), user.getIdentity().get("main").asInt());

			// Service checks return disabled / empty
			assertFalse(onboardingSupport.isActive(user));
			assertEquals(Optional.empty(), onboardingSupport.getStateForPage(user, "home"));
			assertEquals(Optional.empty(), onboardingSupport.getStateForPage(user, "project_view"));

			Project p = Project.create("Empty Project", user, "Intro", false, false);
			p.save();
			assertEquals(Optional.empty(), onboardingSupport.setFlashMsg(p, user.getEmail(), "fitbit_ds"));

			// NEXTDAY user should not be mutated to ACTIVE when feature is disabled
			ObjectNode identity = user.getIdentity();
			identity.put("main", OnboardingState.NEXTDAY.ordinal());
			identity.put("available_after", Long.toString(System.currentTimeMillis() - 60_000L));
			user.setIdentity(identity);
			assertFalse(onboardingSupport.isActive(user));
			assertEquals(OnboardingState.NEXTDAY.ordinal(), user.getIdentity().get("main").asInt());

			// /projects does not render #modal_onboarding
			Http.Request projectsReq = authenticateRequest(Helpers.fakeRequest("GET", "/projects").build(), user,
					sessionStore);
			Result projectsResult = projectsController.index(projectsReq);
			assertEquals(OK, projectsResult.status());
			assertFalse("Projects page must not render onboarding modal when disabled",
					Helpers.contentAsString(projectsResult).contains("modal_onboarding"));

			// /user/edit hides the User onboarding switch
			Http.Request editReq = authenticateRequest(Helpers.fakeRequest("GET", "/user/edit").build(), user,
					sessionStore);
			Result editResult = usersController.edit(editReq);
			assertEquals(OK, editResult.status());
			String editHtml = Helpers.contentAsString(editResult);
			assertFalse("User edit page must hide User onboarding heading when disabled",
					editHtml.contains("User onboarding"));
			assertFalse("User edit page must hide switch_main when disabled",
					editHtml.contains("switch_main"));

			// setState is a no-op returning 204 when disabled
			Http.Request setStateReq = authenticateRequest(
					Helpers.fakeRequest("POST", "/user/state")
							.bodyForm(Map.of("catalog", "main", "state", "active"))
							.build(),
					user, sessionStore);
			Result setStateResult = usersController.setState(setStateReq);
			assertEquals(NO_CONTENT, setStateResult.status());
			Person reloaded = Person.find.byId(user.getId());
			assertEquals(OnboardingState.NEXTDAY.ordinal(), reloaded.getIdentity().get("main").asInt());
		});
	}

	@Test
	public void testOnboardingWorksWhenExplicitlyEnabled() {
		Application app = buildApp(Map.of(ConfigurationUtils.DF_FEATURES_ONBOARDING, true));
		Helpers.running(app, () -> {
			Configurator configurator = app.injector().instanceOf(Configurator.class);
			OnboardingSupport onboardingSupport = app.injector().instanceOf(OnboardingSupport.class);
			ProjectsController projectsController = app.injector().instanceOf(ProjectsController.class);
			UsersController usersController = app.injector().instanceOf(UsersController.class);
			SessionStore sessionStore = app.injector().instanceOf(SessionStore.class);

			assertTrue(configurator.isOnboardingEnabled());
			assertTrue(onboardingSupport.isEnabled());

			Person user = createPerson("onboard_on_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
			assertTrue(onboardingSupport.isActive(user));

			Optional<OnboardingMessage> homeMsg = onboardingSupport.getStateForPage(user, "home");
			assertTrue(homeMsg.isPresent());
			assertEquals("new_project", homeMsg.get().onboardingMessage);

			// /projects renders #modal_onboarding for user with 0 projects
			Http.Request projectsReq = authenticateRequest(Helpers.fakeRequest("GET", "/projects").build(), user,
					sessionStore);
			Result projectsResult = projectsController.index(projectsReq);
			assertEquals(OK, projectsResult.status());
			assertTrue("Projects page should render onboarding modal when enabled",
					Helpers.contentAsString(projectsResult).contains("modal_onboarding"));

			// /user/edit shows the User onboarding switch
			Http.Request editReq = authenticateRequest(Helpers.fakeRequest("GET", "/user/edit").build(), user,
					sessionStore);
			Result editResult = usersController.edit(editReq);
			assertEquals(OK, editResult.status());
			String editHtml = Helpers.contentAsString(editResult);
			assertTrue("User edit page should show User onboarding heading when enabled",
					editHtml.contains("User onboarding"));
			assertTrue("User edit page should show switch_main when enabled",
					editHtml.contains("switch_main"));

			// setState updates user state when enabled
			Http.Request setStateReq = authenticateRequest(
					Helpers.fakeRequest("POST", "/user/state")
							.bodyForm(Map.of("catalog", "main", "state", "never"))
							.build(),
					user, sessionStore);
			Result setStateResult = usersController.setState(setStateReq);
			assertEquals(OK, setStateResult.status());
			Person reloaded = Person.find.byId(user.getId());
			assertEquals(OnboardingState.NEVER.ordinal(), reloaded.getIdentity().get("main").asInt());
		});
	}
}
