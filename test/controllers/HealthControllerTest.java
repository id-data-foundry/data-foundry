package controllers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.FORBIDDEN;
import static play.mvc.Http.Status.OK;
import static play.mvc.Http.Status.SEE_OTHER;
import static play.mvc.Http.Status.SERVICE_UNAVAILABLE;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.profile.CommonProfile;
import org.pac4j.core.profile.ProfileManager;
import org.pac4j.play.PlayWebContext;

import com.fasterxml.jackson.databind.JsonNode;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import models.Person;
import play.Application;
import play.api.db.evolutions.ApplicationEvolutions;
import play.inject.ApplicationLifecycle;
import play.inject.guice.GuiceApplicationBuilder;
import play.libs.Json;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import play.test.WithApplication;
import services.maintenance.HealthCheckService;
import services.maintenance.HealthCheckService.ReadinessStatus;
import utils.concurrent.DatabaseExecutionContext;

public class HealthControllerTest extends WithApplication {

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:health_test;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.configure("df.users.admins", Collections.singletonList("admin@research.org"))
				.build();
	}

	private Http.Request buildAuthenticatedRequest(String method, String uri, Person person) {
		Http.Request request = new Http.RequestBuilder().method(method).uri(uri).build();
		SessionStore sessionStore = app.injector().instanceOf(SessionStore.class);
		PlayWebContext context = new PlayWebContext(request);
		ProfileManager profileManager = new ProfileManager(context, sessionStore);
		CommonProfile profile = new CommonProfile();
		profile.setId(person.getEmail());
		profile.addAttribute("id", person.getId());
		profile.addAttribute(Person.USER_NAME, person.getEmail());
		profile.addAttribute(Person.USER_ID, person.getId());
		profile.addAttribute("email", person.getEmail());
		profileManager.save(true, profile, false);
		return context.supplementRequest(request);
	}

	private Person ensurePerson(String email) {
		return Person.findByEmail(email).orElseGet(() -> {
			Person p = new Person();
			p.setFirstname("Test");
			p.setLastname("User");
			p.setEmail(email);
			p.setUser_id(UUID.randomUUID().toString());
			p.save();
			return p;
		});
	}

	@Test
	public void testHealthzReturnsMinimalOkWithoutSession() {
		Http.RequestBuilder req = Helpers.fakeRequest("GET", "/healthz")
				.remoteAddress("203.0.113.10");
		Result result = Helpers.route(app, req);

		assertNotNull(result);
		assertEquals(OK, result.status());
		assertEquals("no-store", result.header("Cache-Control").orElse(""));
		assertFalse("Health probe must not set session cookies", result.header("Set-Cookie").isPresent());

		JsonNode body = Json.parse(Helpers.contentAsString(result));
		assertEquals("ok", body.get("status").asText());
		assertEquals(1, body.size());
	}

	@Test
	public void testHealthzRateLimitsNonLoopbackAndExemptsLoopback() {
		String attackerIp = "198.51.100.77";
		boolean rateLimited = false;
		for (int i = 0; i < 40; i++) {
			Result res = Helpers.route(app, Helpers.fakeRequest("GET", "/healthz")
					.remoteAddress(attackerIp)
					.header("X-Forwarded-For", "127.0.0.1"));
			if (res.status() == 429) {
				rateLimited = true;
				assertEquals("1", res.header("Retry-After").orElse(""));
				assertEquals("no-store", res.header("Cache-Control").orElse(""));
				JsonNode body = Json.parse(Helpers.contentAsString(res));
				assertEquals("rate_limited", body.get("status").asText());
				break;
			}
		}
		assertTrue("Non-loopback burst should be rate-limited even with spoofed X-Forwarded-For", rateLimited);

		for (int i = 0; i < 45; i++) {
			Result loopbackRes = Helpers.route(app, Helpers.fakeRequest("GET", "/healthz")
					.remoteAddress("127.0.0.1"));
			assertEquals("Loopback probes must never be rate-limited", OK, loopbackRes.status());
		}
	}

	@Test
	public void testReadyzAllowsLoopbackAndRejectsNonLoopback() {
		Result external = Helpers.route(app, Helpers.fakeRequest("GET", "/readyz")
				.remoteAddress("203.0.113.10")
				.header("X-Forwarded-For", "127.0.0.1"));
		assertEquals("Non-loopback caller must be rejected with 403, not redirected", FORBIDDEN, external.status());
		assertEquals("no-store", external.header("Cache-Control").orElse(""));
		assertEquals("forbidden", Json.parse(Helpers.contentAsString(external)).get("status").asText());

		Result ipv4Loopback = Helpers.route(app, Helpers.fakeRequest("GET", "/readyz")
				.remoteAddress("127.0.0.1"));
		assertEquals(OK, ipv4Loopback.status());
		assertEquals("no-store", ipv4Loopback.header("Cache-Control").orElse(""));
		assertEquals("ok", Json.parse(Helpers.contentAsString(ipv4Loopback)).get("status").asText());

		Result ipv6Loopback = Helpers.route(app, Helpers.fakeRequest("GET", "/readyz")
				.remoteAddress("::1"));
		assertEquals(OK, ipv6Loopback.status());
		assertEquals("ok", Json.parse(Helpers.contentAsString(ipv6Loopback)).get("status").asText());
	}

	@Test
	public void testReadyzReturns503OnShutdownWhileHealthzStays200() throws Exception {
		List<java.util.concurrent.Callable<java.util.concurrent.CompletionStage<?>>> stopHooks = new ArrayList<>();
		ApplicationLifecycle lifecycle = new ApplicationLifecycle() {
			@Override
			public void addStopHook(java.util.concurrent.Callable<? extends java.util.concurrent.CompletionStage<?>> hook) {
				stopHooks.add(() -> hook.call());
			}

			@Override
			public play.api.inject.ApplicationLifecycle asScala() {
				return null;
			}
		};
		HealthCheckService svc = new HealthCheckService(
				app.injector().instanceOf(Config.class),
				() -> app.injector().instanceOf(ApplicationEvolutions.class),
				lifecycle,
				app.injector().instanceOf(DatabaseExecutionContext.class),
				null, null, null, null);
		HealthController controller = new HealthController(svc);

		assertEquals(1, stopHooks.size());
		Result readyBefore = controller.readyz(Helpers.fakeRequest("GET", "/readyz").remoteAddress("127.0.0.1").build())
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(OK, readyBefore.status());

		// Trigger registered Play ApplicationLifecycle stop hook (simulates SIGTERM graceful shutdown)
		stopHooks.get(0).call().toCompletableFuture().get(3, TimeUnit.SECONDS);

		Result readyAfterShutdown = controller.readyz(Helpers.fakeRequest("GET", "/readyz").remoteAddress("127.0.0.1").build())
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(SERVICE_UNAVAILABLE, readyAfterShutdown.status());
		assertEquals("unavailable", Json.parse(Helpers.contentAsString(readyAfterShutdown)).get("status").asText());

		Result healthAfterShutdown = controller.healthz(Helpers.fakeRequest("GET", "/healthz").remoteAddress("127.0.0.1").build());
		assertEquals(OK, healthAfterShutdown.status());
	}

	@Test
	public void testSingleFlightCachingAndFailurePaths() throws Exception {
		DatabaseExecutionContext dbExec = app.injector().instanceOf(DatabaseExecutionContext.class);
		Path tempDir = Files.createTempDirectory("df-health-test");
		Path regularFile = Files.createTempFile("df-health-not-a-dir", ".tmp");
		try {
			Config validCfg = ConfigFactory.parseString("df.upload_directory = \"" + tempDir.toString().replace("\\", "\\\\") + "\"");
			AtomicInteger dbProbeCount = new AtomicInteger(0);
			AtomicInteger dbShouldSucceed = new AtomicInteger(1);

			HealthCheckService svc = new HealthCheckService(
					validCfg, null, null, dbExec, null, null, null, null) {
				@Override
				protected boolean isEvolutionsUpToDate() {
					return true;
				}

				@Override
				protected DbProbeResult probeDatabase() {
					dbProbeCount.incrementAndGet();
					try {
						Thread.sleep(40);
					} catch (InterruptedException ignored) {
						Thread.currentThread().interrupt();
					}
					return new DbProbeResult(dbShouldSucceed.get() == 1, 5L);
				}
			};

			List<CompletableFuture<ReadinessStatus>> concurrentCalls = new ArrayList<>();
			for (int i = 0; i < 10; i++) {
				concurrentCalls.add(svc.checkReadiness());
			}
			for (CompletableFuture<ReadinessStatus> f : concurrentCalls) {
				ReadinessStatus status = f.get(3, TimeUnit.SECONDS);
				assertTrue(status.ready());
			}
			assertEquals("Single-flight cache must coalesce concurrent probes into 1 DB check", 1, dbProbeCount.get());

			// Verify cached hit does not trigger another DB probe
			assertTrue(svc.checkReadiness().get(3, TimeUnit.SECONDS).ready());
			assertEquals(1, dbProbeCount.get());

			// Verify failure returns 503 via controller without 303 redirect
			Config badDirCfg = ConfigFactory.parseString("df.upload_directory = \"" + regularFile.toString().replace("\\", "\\\\") + "\"");
			HealthCheckService failingSvc = new HealthCheckService(
					badDirCfg, null, null, dbExec, null, null, null, null) {
				@Override
				protected boolean isEvolutionsUpToDate() {
					return true;
				}

				@Override
				protected DbProbeResult probeDatabase() {
					return new DbProbeResult(false, 1L);
				}
			};
			HealthController controller = new HealthController(failingSvc);
			Result failedResult = controller.readyz(Helpers.fakeRequest("GET", "/readyz").remoteAddress("127.0.0.1").build())
					.toCompletableFuture().get(3, TimeUnit.SECONDS);
			assertEquals(SERVICE_UNAVAILABLE, failedResult.status());
			assertEquals("unavailable", Json.parse(Helpers.contentAsString(failedResult)).get("status").asText());
		} finally {
			Files.deleteIfExists(regularFile);
			File dir = tempDir.toFile();
			if (dir.exists()) {
				dir.delete();
			}
		}
	}

	@Test
	public void testAdminHealthRequiresAdminAndReturnsDiagnostics() throws Exception {
		Result unauthPage = Helpers.route(app, Helpers.fakeRequest("GET", "/admin/health"));
		assertEquals(SEE_OTHER, unauthPage.status());

		Result unauthJson = Helpers.route(app, Helpers.fakeRequest("GET", "/admin/health/data"));
		assertEquals(SEE_OTHER, unauthJson.status());

		AdminController adminController = app.injector().instanceOf(AdminController.class);

		Person nonAdmin = ensurePerson("regular_" + UUID.randomUUID() + "@example.com");
		Result nonAdminPage = adminController.health(buildAuthenticatedRequest("GET", "/admin/health", nonAdmin))
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(SEE_OTHER, nonAdminPage.status());

		Result nonAdminJson = adminController.healthData(buildAuthenticatedRequest("GET", "/admin/health/data", nonAdmin))
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(FORBIDDEN, nonAdminJson.status());

		Person admin = ensurePerson("admin@research.org");
		Result adminPage = adminController.health(buildAuthenticatedRequest("GET", "/admin/health", admin))
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(OK, adminPage.status());
		String html = Helpers.contentAsString(adminPage);
		assertTrue(html.contains("System Health"));
		assertTrue(html.contains("/admin/health/data"));
		assertTrue(html.contains("Recent System Notifications"));

		Result adminJson = adminController.healthData(buildAuthenticatedRequest("GET", "/admin/health/data", admin))
				.toCompletableFuture().get(3, TimeUnit.SECONDS);
		assertEquals(OK, adminJson.status());
		assertEquals("no-store", adminJson.header("Cache-Control").orElse(""));
		JsonNode json = Json.parse(Helpers.contentAsString(adminJson));
		assertEquals("ok", json.get("status").asText());
		assertTrue(json.get("readiness").get("databaseUp").asBoolean());
		assertTrue(json.has("ai"));
		assertFalse("AI must not report online before a probe succeeds", json.get("ai").get("online").asBoolean());
		assertEquals("probing", json.get("ai").get("status").asText());
		assertTrue(json.has("oocsi"));
		assertTrue(json.has("jvm"));
		assertTrue(json.has("notifications"));
		assertTrue(json.get("notifications").isArray());

		utils.conf.Configurator cfgForView = new utils.conf.Configurator(
				app.injector().instanceOf(play.Environment.class),
				ConfigFactory.parseString("df.processing.ai.baseurl = \"http://localhost:9191/v1\""));
		String configHtml = views.html.admin.configuration.render(cfgForView).body();
		assertTrue(configHtml.contains("AI Gateway: Configured"));
		assertFalse(configHtml.contains("AI Gateway: Online"));
		assertTrue(configHtml.contains("Dual STT Active"));
		assertTrue(configHtml.contains(".card.config-card .card-content .card-title"));
		assertTrue(configHtml.contains("/admin/health"));
		assertFalse("Notifications table should be moved to System Health",
				configHtml.contains("Recent System Notifications & Alerts"));
	}

	@Test
	public void testIsLoopbackAddressParsing() {
		assertTrue(HealthController.isLoopbackAddress("127.0.0.1"));
		assertTrue(HealthController.isLoopbackAddress("127.0.1.1"));
		assertTrue(HealthController.isLoopbackAddress("127.0.0.1:54321"));
		assertTrue(HealthController.isLoopbackAddress("::1"));
		assertTrue(HealthController.isLoopbackAddress("0:0:0:0:0:0:0:1"));
		assertTrue(HealthController.isLoopbackAddress("[::1]:8080"));
		assertFalse(HealthController.isLoopbackAddress("203.0.113.5"));
		assertFalse(HealthController.isLoopbackAddress("localhost"));
		assertFalse(HealthController.isLoopbackAddress(""));
		assertFalse(HealthController.isLoopbackAddress(null));
	}
}
