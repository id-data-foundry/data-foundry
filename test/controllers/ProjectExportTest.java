package controllers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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
import models.LabNotesEntry;
import models.Person;
import models.Project;
import models.ds.DiaryDS;
import models.ds.EntityDS;
import models.ds.FitbitDS;
import models.ds.TimeseriesDS;
import models.sr.Cluster;
import models.sr.Device;
import models.sr.Participant;
import models.sr.ParticipationStatus;
import models.sr.Wearable;
import play.Application;
import play.cache.SyncCacheApi;
import play.inject.guice.GuiceApplicationBuilder;
import play.libs.Json;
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

	@Test
	public void testExportAndFreezeProjectWithActiveAndDeclinedParticipants() throws Exception {
		Person owner = createPerson("lifecycle_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com");
		Project project = Project.create("Lifecycle Participants Project", owner, "Intro", false, false);
		project.setStart(DateUtils.moveMonths(new Date(), -30));
		project.setEnd(DateUtils.moveMonths(new Date(), -25));
		project.save();

		Participant activeParticipant = Participant.createInstance("Active", "User",
				"active_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com", project);
		activeParticipant.setStatus(ParticipationStatus.ACCEPT);
		activeParticipant.save();
		project.getParticipants().add(activeParticipant);

		Participant declinedParticipant = Participant.createInstance("Declined", "User",
				"declined_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com", project);
		declinedParticipant.setStatus(ParticipationStatus.DECLINE);
		declinedParticipant.save();
		project.getParticipants().add(declinedParticipant);

		Device activeDevice = new Device();
		activeDevice.setName("ActiveDevice");
		activeDevice.setProject(project);
		activeDevice.create();
		activeDevice.save();
		project.getDevices().add(activeDevice);

		Device declinedDevice = new Device();
		declinedDevice.setName("DeclinedDevice");
		declinedDevice.setProject(project);
		declinedDevice.create();
		declinedDevice.save();
		project.getDevices().add(declinedDevice);

		Wearable activeWearable = new Wearable();
		activeWearable.setName("ActiveFitbit");
		activeWearable.setBrand(Wearable.FITBIT);
		activeWearable.setUserId("1001");
		activeWearable.setProject(project);
		activeWearable.create();
		activeWearable.save();
		project.getWearables().add(activeWearable);

		Wearable declinedWearable = new Wearable();
		declinedWearable.setName("DeclinedFitbit");
		declinedWearable.setBrand(Wearable.FITBIT);
		declinedWearable.setUserId("1002");
		declinedWearable.setProject(project);
		declinedWearable.create();
		declinedWearable.save();
		project.getWearables().add(declinedWearable);

		Cluster declinedCluster = new Cluster("DeclinedCluster");
		declinedCluster.create();
		declinedCluster.setProject(project);
		declinedCluster.getParticipants().add(declinedParticipant);
		declinedCluster.getDevices().add(declinedDevice);
		declinedCluster.getWearables().add(declinedWearable);
		declinedCluster.save();
		project.getClusters().add(declinedCluster);

		Date pastStart = DateUtils.moveMonths(new Date(), -30);
		Date pastEnd = DateUtils.moveMonths(new Date(), -25);

		Dataset diaryDs = datasetConnector.create("Diary DS", DatasetType.DIARY, project, "Diary", "", "", "MIT");
		diaryDs.setStart(pastStart);
		diaryDs.setEnd(pastEnd);
		diaryDs.save();
		project.getDatasets().add(diaryDs);

		Dataset tsDs = datasetConnector.create("Timeseries DS", DatasetType.IOT, project, "TS", "", "", "MIT");
		tsDs.setStart(pastStart);
		tsDs.setEnd(pastEnd);
		tsDs.save();
		project.getDatasets().add(tsDs);

		Dataset fitbitDs = datasetConnector.create("Fitbit DS", DatasetType.FITBIT, project, "Fitbit", "", "", "MIT");
		fitbitDs.setStart(pastStart);
		fitbitDs.setEnd(pastEnd);
		fitbitDs.save();
		project.getDatasets().add(fitbitDs);

		Dataset entityDs = datasetConnector.create("Entity DS", DatasetType.ENTITY, project, "Entity", "", "", "MIT");
		entityDs.setStart(pastStart);
		entityDs.setEnd(pastEnd);
		entityDs.save();
		project.getDatasets().add(entityDs);

		project.setStart(pastStart);
		project.setEnd(pastEnd);
		project.update();

		DiaryDS dds = datasetConnector.getTypedDatasetDS(diaryDs);
		dds.addRecord(activeParticipant, new Date(), "ActiveDiaryTitle", "active diary text");
		dds.addRecord(declinedParticipant, new Date(), "DeclinedDiaryTitle", "declined diary text");

		TimeseriesDS tds = datasetConnector.getTypedDatasetDS(tsDs);
		tds.internalAddRecord(activeDevice, new Date(), "reading", "{\"marker\":\"active_ts\"}");
		tds.internalAddRecord(declinedDevice, new Date(), "reading", "{\"marker\":\"declined_ts\"}");
		TimeseriesDS.flushQueue();

		FitbitDS fds = datasetConnector.getTypedDatasetDS(fitbitDs);
		fds.addRecord(activeWearable, "steps", Json.parse("{\"value\":4321}"), System.currentTimeMillis());
		fds.addRecord(declinedWearable, "steps", Json.parse("{\"value\":9999}"), System.currentTimeMillis());

		EntityDS eds = datasetConnector.getTypedDatasetDS(entityDs);
		eds.addItem(activeParticipant.getRefId(), Optional.empty(), "{\"marker\":\"active_entity\"}");
		eds.addItem(declinedParticipant.getRefId(), Optional.empty(), "{\"marker\":\"declined_entity\"}");

		project.refresh();
		int clusterCountBefore = project.getClusters().size();

		play.libs.Files.TemporaryFile tf = lifecycleService.exportProject(Optional.empty(), project);
		assertNotNull(tf);
		File zipFile = tf.path().toFile();
		assertTrue("Exported zip must exist", zipFile.exists());
		assertTrue("Exported zip must not be empty", zipFile.length() > 0);

		Map<String, String> zipContents = new HashMap<>();
		try (ZipInputStream zis = new ZipInputStream(new FileInputStream(zipFile))) {
			ZipEntry entry;
			byte[] buffer = new byte[4096];
			while ((entry = zis.getNextEntry()) != null) {
				ByteArrayOutputStream baos = new ByteArrayOutputStream();
				int len;
				while ((len = zis.read(buffer)) > 0) {
					baos.write(buffer, 0, len);
				}
				zipContents.put(entry.getName(), baos.toString(StandardCharsets.UTF_8));
				zis.closeEntry();
			}
		} finally {
			zipFile.delete();
		}

		// Verify export did not persist transient clusters or log cluster mutation lab notes
		project.refresh();
		assertEquals("Export must not create persisted clusters", clusterCountBefore, project.getClusters().size());
		List<LabNotesEntry> notes = LabNotesEntry.findByProject(project.getId());
		assertFalse("Export must not log cluster mutation lab notes",
				notes.stream().anyMatch(n -> n.toString().contains("added to cluster data")));

		String diaryJson = findEntryContent(zipContents, "Diary_DS.json");
		String diaryCsv = findEntryContent(zipContents, "Diary_DS.csv");
		assertTrue(diaryJson.contains("ActiveDiaryTitle"));
		assertFalse(diaryJson.contains("DeclinedDiaryTitle"));
		assertTrue(diaryCsv.contains("ActiveDiaryTitle"));
		assertFalse(diaryCsv.contains("DeclinedDiaryTitle"));

		String tsJson = findEntryContent(zipContents, "Timeseries_DS.json");
		String tsCsv = findEntryContent(zipContents, "Timeseries_DS.csv");
		assertTrue("Timeseries JSON must preserve active device data", tsJson.contains("active_ts"));
		assertFalse("Timeseries JSON must exclude declined device data", tsJson.contains("declined_ts"));
		assertTrue("Timeseries CSV must preserve active device data", tsCsv.contains("active_ts"));
		assertFalse("Timeseries CSV must exclude declined device data", tsCsv.contains("declined_ts"));

		String fitbitJson = findEntryContent(zipContents, "Fitbit_DS.json");
		String fitbitCsv = findEntryContent(zipContents, "Fitbit_DS.csv");
		assertTrue("Fitbit JSON must preserve active wearable data", fitbitJson.contains("4321"));
		assertFalse("Fitbit JSON must exclude declined wearable data", fitbitJson.contains("9999"));
		assertTrue("Fitbit CSV must preserve active wearable data", fitbitCsv.contains("4321"));
		assertFalse("Fitbit CSV must exclude declined wearable data", fitbitCsv.contains("9999"));

		String entityJson = findEntryContent(zipContents, "Entity_DS.json");
		String entityCsv = findEntryContent(zipContents, "Entity_DS.csv");
		assertTrue(entityJson.contains("active_entity"));
		assertFalse(entityJson.contains("declined_entity"));
		assertTrue(entityCsv.contains("active_entity"));
		assertFalse(entityCsv.contains("declined_entity"));

		// Verify lifecycle refresh freezes the project without EntityNotFoundException
		lifecycleService.refresh();
		project.refresh();
		assertTrue("Outdated project with participants must be frozen by lifecycle refresh", project.isFrozen());
	}

	private String findEntryContent(Map<String, String> zipContents, String suffix) {
		return zipContents.entrySet().stream()
				.filter(e -> e.getKey().endsWith(suffix))
				.map(Map.Entry::getValue)
				.findFirst()
				.orElseThrow(() -> new AssertionError("Missing zip entry ending with " + suffix + " in " + zipContents.keySet()));
	}
}
