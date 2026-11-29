package controllers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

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
import play.Application;
import play.cache.SyncCacheApi;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import play.test.WithApplication;
import services.maintenance.ProjectLifecycleService;
import utils.DateUtils;
import utils.StringUtils;

public class ProjectExportTest extends WithApplication {

	private ProjectsController projectsController;
	private DatasetsController datasetsController;
	private DatasetConnector datasetConnector;
	private ProjectLifecycleService lifecycleService;
	private SessionStore sessionStore;
	private SyncCacheApi cache;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.configure("df.baseurl", "localhost:9000")
				.build();
	}

	@Before
	public void setUp() {
		projectsController = app.injector().instanceOf(ProjectsController.class);
		datasetsController = app.injector().instanceOf(DatasetsController.class);
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		lifecycleService = app.injector().instanceOf(ProjectLifecycleService.class);
		sessionStore = app.injector().instanceOf(SessionStore.class);
		cache = app.injector().instanceOf(SyncCacheApi.class);
	}

	private Person createPerson(String email) {
		Person person = new Person();
		person.setUser_id(UUID.randomUUID().toString());
		person.setFirstname("Export");
		person.setLastname("Tester");
		person.setEmail(email);
		person.save();
		return person;
	}

	private Http.Request authenticateRequest(Http.RequestBuilder requestBuilder, Person person) {
		Http.Request request = requestBuilder.build();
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
	public void testProjectExportZipSuccess() throws Exception {
		Person owner = createPerson("exporter_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Test Export Project", owner, "Intro for export", false, false);
		project.save();

		Dataset entityDs = datasetConnector.create("My Entity Dataset", DatasetType.ENTITY, project, "Entity test description", "", "", "MIT");
		entityDs.save();

		project.getDatasets().add(entityDs);
		project.update();

		Map<String, String> formMap = new HashMap<>();
		formMap.put("exportOption", "export");
		formMap.put("exportDataset" + entityDs.getId(), entityDs.getId().toString());
		formMap.put("intro", "Project introduction text");
		formMap.put("license", "MIT");

		Http.RequestBuilder requestBuilder = Helpers.fakeRequest("POST", "/projects/" + project.getId() + "/publish")
				.bodyForm(formMap);
		Http.Request request = authenticateRequest(requestBuilder, owner);

		Result publishResult = projectsController.publishProject(request, project.getId()).toCompletableFuture().get();
		assertEquals(Helpers.OK, publishResult.status());

		String body = Helpers.contentAsString(publishResult);
		assertTrue(body.contains("All clear, download should be starting"));
		assertTrue(body.contains("click here to download"));

		// Extract token from download URL in the response
		Pattern pattern = Pattern.compile("/download/([a-f0-9\\-]+)");
		Matcher matcher = pattern.matcher(body);
		assertTrue("Response body must contain /download/{token}", matcher.find());
		String token = matcher.group(1);
		assertNotNull(token);

		// Authenticated request to download the exported zip
		Http.RequestBuilder downloadBuilder = Helpers.fakeRequest("GET", "/download/" + token);
		Http.Request downloadRequest = authenticateRequest(downloadBuilder, owner);

		Result downloadResult = datasetsController.downloadTemporaryFile(downloadRequest, token);
		assertEquals(Helpers.OK, downloadResult.status());
		assertEquals("application/zip", downloadResult.contentType().orElse(""));

		String contentDisposition = downloadResult.header(Http.HeaderNames.CONTENT_DISPOSITION)
				.orElse(downloadResult.header("Content-Disposition").orElse(""));
		assertTrue("Content-Disposition should contain attachment: " + contentDisposition, contentDisposition.contains("attachment"));
		assertTrue(contentDisposition.contains(".zip"));

		// Verify zip content
		org.apache.pekko.stream.Materializer mat = app.injector().instanceOf(org.apache.pekko.stream.Materializer.class);
		byte[] zipBytes = Helpers.contentAsBytes(downloadResult, mat).toArray();
		assertTrue("Zip file must not be empty", zipBytes.length > 0);

		Set<String> entries = new HashSet<>();
		try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zipBytes))) {
			ZipEntry entry;
			while ((entry = zis.getNextEntry()) != null) {
				entries.add(entry.getName());
				zis.closeEntry();
			}
		}

		boolean hasMetadata = entries.stream().anyMatch(e -> e.endsWith("metadata.json"));
		boolean hasLicense = entries.stream().anyMatch(e -> e.endsWith("LICENSE"));
		boolean hasReadme = entries.stream().anyMatch(e -> e.endsWith("README.md"));
		boolean hasLogbook = entries.stream().anyMatch(e -> e.endsWith("logbook.csv"));
		boolean hasDatasetJson = entries.stream().anyMatch(e -> e.endsWith(".json") && !e.endsWith("metadata.json"));
		boolean hasDatasetCsv = entries.stream().anyMatch(e -> e.endsWith(".csv") && !e.endsWith("logbook.csv"));

		assertTrue("Archive must contain metadata.json", hasMetadata);
		assertTrue("Archive must contain LICENSE", hasLicense);
		assertTrue("Archive must contain README.md", hasReadme);
		assertTrue("Archive must contain logbook.csv", hasLogbook);
		assertTrue("Archive must contain dataset json export", hasDatasetJson);
		assertTrue("Archive must contain dataset csv export", hasDatasetCsv);
	}

	@Test
	public void testDownloadTemporaryFileUnknownTokenReturnsNotFound() {
		Person user = createPerson("user_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Http.RequestBuilder downloadBuilder = Helpers.fakeRequest("GET", "/download/non-existent-token");
		Http.Request downloadRequest = authenticateRequest(downloadBuilder, user);

		Result downloadResult = datasetsController.downloadTemporaryFile(downloadRequest, "non-existent-token");
		assertEquals(Helpers.NOT_FOUND, downloadResult.status());
	}

	@Test
	public void testDownloadTemporaryFileMissingPhysicalFileReturnsNotFound() {
		Person user = createPerson("user_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		String token = UUID.randomUUID().toString();
		cache.set("cachedTemporaryFile_" + token, "/tmp/definitely_not_existing_" + token + ".zip", 60);

		Http.RequestBuilder downloadBuilder = Helpers.fakeRequest("GET", "/download/" + token);
		Http.Request downloadRequest = authenticateRequest(downloadBuilder, user);

		Result downloadResult = datasetsController.downloadTemporaryFile(downloadRequest, token);
		assertEquals(Helpers.NOT_FOUND, downloadResult.status());
	}

	@Test
	public void testSafeFileNameSanitizationAndBounding() {
		String htmlName = "--><a style=\"border-radius:4px;display:inline-block;font-weight:bold;padding:12px 24px;"
				+ "text-decoration:none;color:#ffffff;background-color:#80bf2e;font-family:sans-serif;\""
				+ "href=\"https://df-staging.id.tue.nl/datasets/web/801\">PROCEED</a><!--";
		String safe = StringUtils.safeFileName(htmlName, 80, "project_414");
		assertFalse(safe.isEmpty());
		assertTrue("Sanitized name must be bounded to <= 80 chars, got " + safe.length(), safe.length() <= 80);
		assertFalse(safe.startsWith("_"));
		assertFalse(safe.endsWith("_"));

		assertEquals("project_99", StringUtils.safeFileName("!!!///", 80, "project_99"));
		assertEquals("project_99", StringUtils.safeFileName(null, 80, "project_99"));
	}

	@Test
	public void testExportProjectWithLongHtmlNameAndLifecycleRefreshResilience() {
		Person owner = createPerson("longname_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		String htmlName = "--><a style=\"border-radius:4px;display:inline-block;font-weight:bold;padding:12px 24px;"
				+ "text-decoration:none;color:#ffffff;background-color:#80bf2e;font-family:sans-serif;\""
				+ "href=\"https://df-staging.id.tue.nl/datasets/web/801\">PROCEED</a><!--";
		Project project = Project.create(htmlName, owner, "Intro", false, false);
		project.setStart(DateUtils.moveMonths(new Date(), -30));
		project.setEnd(DateUtils.moveMonths(new Date(), -25));
		project.save();

		Dataset entityDs = datasetConnector.create("Long Name Entity DS", DatasetType.ENTITY, project, "Desc", "", "", "MIT");
		entityDs.setStart(DateUtils.moveMonths(new Date(), -30));
		entityDs.setEnd(DateUtils.moveMonths(new Date(), -25));
		entityDs.save();
		project.getDatasets().add(entityDs);
		project.setEnd(DateUtils.moveMonths(new Date(), -25));
		project.update();
		project.update();

		play.libs.Files.TemporaryFile tf = lifecycleService.exportProject(Optional.empty(), project);
		assertNotNull(tf);
		File zipFile = tf.path().toFile();
		assertTrue("Exported zip must exist", zipFile.exists());
		assertTrue("Exported zip must not be empty", zipFile.length() > 0);
		assertTrue("Temp zip filename must stay safely under 255 bytes", zipFile.getName().length() < 200);
		zipFile.delete();

		// Lifecycle refresh must freeze the outdated long-named project without throwing FileSystemException
		lifecycleService.refresh();
		project.refresh();
		assertTrue("Outdated project with long HTML name should be frozen", project.isFrozen());
	}
}
