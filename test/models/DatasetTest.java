package models;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.pekko.Done;
import org.apache.pekko.stream.QueueOfferResult;
import org.apache.pekko.stream.javadsl.SourceQueueWithComplete;
import org.apache.pekko.util.ByteString;

import org.junit.Before;
import org.junit.Test;

import datasets.DatasetConnector;
import io.ebean.DB;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.test.WithApplication;
import models.ds.CompleteDS;
import models.ds.EntityDS;
import models.ds.MediaDS;
import models.ds.TimeseriesDS;

public class DatasetTest extends WithApplication {

	private DatasetConnector datasetConnector;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder().configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true).build();
	}

	@Before
	public void setUp() {
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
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

	@Test
	public void testGetItemCount() {
		Person user = createPerson("Count");
		Project project = Project.create("Test Project", user, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Test DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();

		assertEquals(0, ds.getItemCount());

		// Add some records
		TimeseriesDS tsds = (TimeseriesDS) datasetConnector.getDatasetDS(ds);
		tsds.internalAddRecord("device1", "pp1", "pp2", "pp3", new Date(), "activity1", play.libs.Json.newObject());
		tsds.internalAddRecord("device1", "pp1", "pp2", "pp3", new Date(), "activity2", play.libs.Json.newObject());

		// flush queues
		TimeseriesDS.flushQueue();

		assertEquals(2, ds.getItemCount());
	}

	@Test
	public void testDatasetPermissions() {
		Person owner = createPerson("Owner");
		Person collaborator = createPerson("Collab");
		Person subscriber = createPerson("Sub");
		Person other = createPerson("Other");

		Project project = Project.create("Private Project", owner, "Intro", false, false);
		project.save();

		Collaboration collab = new Collaboration(collaborator, project);
		collab.save();
		project.getCollaborators().add(collab);

		Subscription sub = new Subscription(subscriber, project);
		sub.save();
		project.getSubscribers().add(sub);
		project.update();

		Dataset ds = datasetConnector.create("Perm DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();

		// belongsTo tests
		assertTrue(ds.belongsTo(owner.getEmail()));
		assertFalse(ds.belongsTo(collaborator.getEmail()));
		assertFalse(ds.belongsTo(other.getEmail()));
		assertFalse(ds.belongsTo(null));

		// collaboratesWith tests
		assertTrue(ds.collaboratesWith(collaborator.getEmail()));
		assertFalse(ds.collaboratesWith(other.getEmail()));
		assertFalse(ds.collaboratesWith(null));

		// subscribedBy tests
		assertTrue(ds.subscribedBy(subscriber.getEmail()));
		assertFalse(ds.subscribedBy(other.getEmail()));
		assertFalse(ds.subscribedBy(null));

		// visibleFor tests (String username)
		assertTrue(ds.visibleFor(owner.getEmail()));
		assertTrue(ds.visibleFor(collaborator.getEmail()));
		assertTrue(ds.visibleFor(subscriber.getEmail()));
		assertFalse(ds.visibleFor(other.getEmail()));
		assertFalse(ds.visibleFor((String) null));

		// visibleFor tests (Person user)
		assertTrue(ds.visibleFor(owner));
		assertTrue(ds.visibleFor(collaborator));
		assertTrue(ds.visibleFor(subscriber));
		assertFalse(ds.visibleFor(other));
		assertFalse(ds.visibleFor((Person) null));

		// editableBy tests (String username)
		assertTrue(ds.editableBy(owner.getEmail()));
		assertTrue(ds.editableBy(collaborator.getEmail()));
		assertFalse(ds.editableBy(subscriber.getEmail()));
		assertFalse(ds.editableBy(other.getEmail()));
		assertFalse(ds.editableBy((String) null));

		// editableBy tests (Person user)
		assertTrue(ds.editableBy(owner));
		assertTrue(ds.editableBy(collaborator));
		assertFalse(ds.editableBy(subscriber));
		assertFalse(ds.editableBy(other));
		assertFalse(ds.editableBy((Person) null));

		// Null project safety
		Dataset detachedDs = new Dataset();
		assertFalse(detachedDs.belongsTo(owner.getEmail()));
		assertFalse(detachedDs.collaboratesWith(collaborator.getEmail()));
		assertFalse(detachedDs.subscribedBy(subscriber.getEmail()));
		assertFalse(detachedDs.visibleFor(owner.getEmail()));
		assertFalse(detachedDs.visibleFor(owner));
		assertFalse(detachedDs.editableBy(owner.getEmail()));
		assertFalse(detachedDs.editableBy(owner));
	}

	@Test
	public void testProjectIsActiveWithNullDatasetStart() {
		Person owner = createPerson("ActiveOwner");
		Project project = Project.create("Active Project", owner, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Active DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.setStart(null); // start is explicitly null
		ds.setEnd(null);
		ds.save();

		project.getDatasets().add(ds);
		project.update();

		// Should not throw or crash, and ds.isActive() is true when start & end are null
		assertTrue(project.isActive());
	}

	@Test
	public void testTimeseriesQueueTracking() {
		Person owner = createPerson("TsQueueOwner");
		Project project = Project.create("TsQueue Project", owner, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("TsQueue DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();

		TimeseriesDS tsds = (TimeseriesDS) datasetConnector.getDatasetDS(ds);

		// ensure clean start
		TimeseriesDS.flushQueue();
		assertEquals(0, TimeseriesDS.getQueueSize());

		// add one record
		tsds.internalAddRecord("device1", "pp1", "pp2", "pp3", new Date(), "activity1", play.libs.Json.newObject());
		assertEquals(1, TimeseriesDS.getQueueSize());

		// add another record
		tsds.internalAddRecord("device1", "pp1", "pp2", "pp3", new Date(), "activity2", play.libs.Json.newObject());
		assertEquals(2, TimeseriesDS.getQueueSize());

		// flush and check size resets to 0
		TimeseriesDS.flushQueue();
		assertEquals(0, TimeseriesDS.getQueueSize());
	}

	@Test
	public void testEntityDSProjectionUpdateGuard() {
		Person owner = createPerson("EntityOwner");
		Project project = Project.create("Entity Project", owner, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Entity DS", DatasetType.ENTITY, project, "Desc", "Target", "true");
		ds.save();

		EntityDS eds = (EntityDS) datasetConnector.getDatasetDS(ds);

		// Initially, no projection
		assertFalse(ds.getConfiguration().containsKey(Dataset.DATA_PROJECTION));

		// First record: introduces fieldA and fieldB
		eds.addItem("res1", Optional.empty(), play.libs.Json.newObject().put("fieldA", 1).put("fieldB", "val1"));
		assertTrue(ds.getConfiguration().containsKey(Dataset.DATA_PROJECTION));
		String proj1 = ds.getConfiguration().get(Dataset.DATA_PROJECTION);
		assertTrue(proj1.contains("fieldA"));
		assertTrue(proj1.contains("fieldB"));

		// Second record with identical fields: should not change projection or throw
		eds.addItem("res2", Optional.empty(), play.libs.Json.newObject().put("fieldA", 2).put("fieldB", "val2"));
		assertEquals(proj1, ds.getConfiguration().get(Dataset.DATA_PROJECTION));

		// Third record introducing a new field: fieldC
		eds.addItem("res3", Optional.empty(), play.libs.Json.newObject().put("fieldA", 3).put("fieldC", true));
		String proj2 = ds.getConfiguration().get(Dataset.DATA_PROJECTION);
		assertTrue(proj2.contains("fieldA"));
		assertTrue(proj2.contains("fieldB"));
		assertTrue(proj2.contains("fieldC"));
	}

	@Test
	public void testDynamicDatasetIndexesAndMigration() throws Exception {
		Person owner = createPerson("IndexOwner");
		Project project = Project.create("Index Project", owner, "Intro", false, false);
		project.save();

		// 1. TimeseriesDS (IOT)
		Dataset tsDataset = datasetConnector.create("Idx TS", DatasetType.IOT, project, "Desc", "Target", "true");
		tsDataset.save();
		TimeseriesDS tsds = (TimeseriesDS) datasetConnector.getDatasetDS(tsDataset);
		assertTableHasIndex(tsds.getDataTableName(), "ts_idx");
		assertTableHasIndex(tsds.getDataTableName(), "dev_ts_idx");
		// Verify migration is idempotent
		tsds.migrateDatasetSchema();

		// 2. CompleteDS
		Dataset cpDataset = datasetConnector.create("Idx CP", DatasetType.COMPLETE, project, "Desc", "Target", "true");
		cpDataset.save();
		CompleteDS cpds = (CompleteDS) datasetConnector.getDatasetDS(cpDataset);
		assertTableHasIndex(cpds.getDataTableName(), "fn_idx");
		assertTableHasIndex(cpds.getDataTableName(), "ts_idx");
		cpds.migrateDatasetSchema();

		// 3. EntityDS
		Dataset enDataset = datasetConnector.create("Idx EN", DatasetType.ENTITY, project, "Desc", "Target", "true");
		enDataset.save();
		EntityDS eds = (EntityDS) datasetConnector.getDatasetDS(enDataset);
		assertTableHasIndex(eds.getDataTableName(), "resource_id");
		assertTableHasIndex(eds.getDataTableName(), "ts_idx");
		eds.migrateDatasetSchema();

		// 4. MediaDS
		Dataset mdDataset = datasetConnector.create("Idx MD", DatasetType.MEDIA, project, "Desc", "Target", "true");
		mdDataset.save();
		MediaDS mds = (MediaDS) datasetConnector.getDatasetDS(mdDataset);
		assertTableHasIndex(mds.getDataTableName(), "ts_idx");
		assertTableHasIndex(mds.getDataTableName(), "pid_ts_idx");
		mds.migrateDatasetSchema();
	}

	@Test
	public void testItemCountAndQuantityCaching() {
		Person user = createPerson("Caching");
		Project project = Project.create("Cache Test Project", user, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Cache Test DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();
		TimeseriesDS tsds = (TimeseriesDS) datasetConnector.getDatasetDS(ds);
		String tableName = tsds.getDataTableName();

		// Initially count is 0, this will populate the cache
		assertEquals(0, ds.getItemCount());
		assertTrue(DatasetConnector.getCache().get("table_count_" + tableName).isPresent());
		assertEquals(0L, (long) (Long) DatasetConnector.getCache().get("table_count_" + tableName).get());

		// Quantity for this week
		Date now = new Date();
		assertEquals(0, ds.getItemQuantity(now));
		long mondayTime = utils.DateUtils.startOfDay(utils.DateUtils.thisMonday(now)).getTime();
		assertTrue(DatasetConnector.getCache().get("table_qty_" + tableName + "_" + mondayTime).isPresent());

		// Invalidate cache explicitly
		ds.invalidateCache();
		assertFalse(DatasetConnector.getCache().get("table_count_" + tableName).isPresent());
		assertFalse(DatasetConnector.getCache().get("table_qty_" + tableName + "_" + mondayTime).isPresent());

		// Add records and flushQueue - should also invalidate cache and update count
		ds.getItemCount(); // re-populate cache with 0
		assertTrue(DatasetConnector.getCache().get("table_count_" + tableName).isPresent());

		tsds.internalAddRecord("device1", "pp1", "pp2", "pp3", now, "activity1", play.libs.Json.newObject());
		TimeseriesDS.flushQueue();

		// After flushQueue, cache for table_count should have been cleared
		assertFalse(DatasetConnector.getCache().get("table_count_" + tableName).isPresent());

		// Subsequent getItemCount fetches 1 and caches it
		assertEquals(1, ds.getItemCount());
		assertTrue(DatasetConnector.getCache().get("table_count_" + tableName).isPresent());
		assertEquals(1L, (long) (Long) DatasetConnector.getCache().get("table_count_" + tableName).get());
	}

	@Test
	public void testTimeseriesExportChunkBatching() {
		Person user = createPerson("ExportBatch");
		Project project = Project.create("Export Batch Project", user, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Export Batch DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();
		TimeseriesDS tsds = (TimeseriesDS) datasetConnector.getDatasetDS(ds);

		// Add 600 records (spanning > 2 chunks of 256)
		Date now = new Date();
		for (int i = 0; i < 600; i++) {
			tsds.internalAddRecord("device1", "p" + i, "q" + i, "r" + i, new Date(now.getTime() + i * 1000L),
					"activity_" + i, play.libs.Json.newObject());
		}
		TimeseriesDS.flushQueue();
		assertEquals(600, ds.getItemCount());

		// 1. Raw export test
		CapturingQueue queue = new CapturingQueue();
		tsds.export(queue, Collections.emptyList(), -1, -1, -1);

		// Expected chunks: 1 header chunk + ceil(600 / 256) = 3 data chunks -> total 4 chunks
		assertEquals(4, queue.chunks.size());
		assertTrue(queue.chunks.get(0).utf8String().startsWith("id,device_id,ts"));

		// Count total data lines across all chunks
		StringBuilder allExported = new StringBuilder();
		for (ByteString chunk : queue.chunks) {
			allExported.append(chunk.utf8String());
		}
		String[] lines = allExported.toString().split("\n");
		// 1 header line + 600 data lines = 601 lines
		assertEquals(601, lines.length);

		// 2. Projected export test
		ds.getConfiguration().put(Dataset.DATA_PROJECTION, "field1,field2");
		ds.save();

		CapturingQueue projQueue = new CapturingQueue();
		tsds.exportProjected(projQueue, Collections.emptyList(), -1, -1, -1);
		assertEquals(4, projQueue.chunks.size());
		assertTrue(projQueue.chunks.get(0).utf8String().startsWith("id,device_id,ts,activity,pp1,pp2,pp3,field1,field2"));

		StringBuilder allProjExported = new StringBuilder();
		for (ByteString chunk : projQueue.chunks) {
			allProjExported.append(chunk.utf8String());
		}
		String[] projLines = allProjExported.toString().split("\n");
		assertEquals(601, projLines.length);
	}

	@Test
	public void testDatasetIsActiveNullSafety() {
		Person user = createPerson("ActiveTest");
		Project project = Project.create("Active Project", user, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Active DS", DatasetType.IOT, project, "Desc", "Target", "true");
		ds.save();

		// Reference null should safely fail closed without throwing NullPointerException
		assertFalse(ds.isActive(null));

		// Expired dataset (end date in past) must be inactive
		ds.setStart(new Date(System.currentTimeMillis() - 200000000));
		ds.setEnd(new Date(System.currentTimeMillis() - 100000000));
		ds.save();
		assertFalse(ds.isActive(new Date()));
		assertFalse(ds.isActive(null));

		// Future dataset (start date in future) must be inactive
		ds.setStart(new Date(System.currentTimeMillis() + 100000000));
		ds.setEnd(new Date(System.currentTimeMillis() + 200000000));
		ds.save();
		assertFalse(ds.isActive(new Date()));
		assertFalse(ds.isActive(null));

		// Currently active dataset
		ds.setStart(new Date(System.currentTimeMillis() - 100000));
		ds.setEnd(new Date(System.currentTimeMillis() + 100000));
		ds.save();
		assertFalse(ds.isActive(null));
		assertTrue(ds.isActive(new Date()));

		// Study management datasets are always active
		Dataset smDs = datasetConnector.create("SM DS", DatasetType.COMPLETE, project, "Desc", "Target", "true");
		smDs.setCollectorType(Dataset.STUDY_MANAGEMENT);
		smDs.save();
		assertTrue(smDs.isActive(null));
		assertTrue(smDs.isActive(new Date()));
	}

	@Test
	public void testMediaDatasetExportEmptyClusterReturnsZeroDataRows() {
		Person user = createPerson("MediaExportTest");
		Project project = Project.create("Media Project", user, "Intro", false, false);
		project.save();

		Dataset ds = datasetConnector.create("Media DS", DatasetType.MEDIA, project, "Desc", "Target", "true");
		ds.save();

		MediaDS meds = (MediaDS) datasetConnector.getDatasetDS(ds);
		models.sr.Participant p = new models.sr.Participant("p1@example.com");
		p.setRefId("part-1");
		p.setProject(project);
		p.save();
		project.getParticipants().add(p);
		project.update();

		meds.importFileContents(p, "https://example.com/test.jpg", "image/jpeg", "test desc", new Date());

		// 1. Unfiltered export (null participantIds) exports header + data
		CapturingQueue unfilteredQueue = new CapturingQueue();
		meds.export(unfilteredQueue, java.util.function.Function.identity(), (List<Long>) null, -1, -1, -1);
		StringBuilder unfilteredText = new StringBuilder();
		for (ByteString chunk : unfilteredQueue.chunks) {
			unfilteredText.append(chunk.utf8String());
		}
		String[] unfilteredLines = unfilteredText.toString().trim().split("\n");
		assertEquals("Unfiltered export should include header + 1 record", 2, unfilteredLines.length);

		// 2. Empty cluster export (empty participantIds) exports header only (0 data rows)
		CapturingQueue emptyClusterQueue = new CapturingQueue();
		meds.export(emptyClusterQueue, java.util.function.Function.identity(), Collections.emptyList(), -1, -1, -1);
		StringBuilder emptyClusterText = new StringBuilder();
		for (ByteString chunk : emptyClusterQueue.chunks) {
			emptyClusterText.append(chunk.utf8String());
		}
		String[] emptyClusterLines = emptyClusterText.toString().trim().split("\n");
		assertEquals("Empty cluster export should include only the CSV header", 1, emptyClusterLines.length);

		// 3. retrieveProjected with empty cluster returns empty ArrayNode
		models.sr.Cluster emptyCluster = new models.sr.Cluster("EmptyCluster");
		emptyCluster.setProject(project);
		emptyCluster.save();
		com.fasterxml.jackson.databind.node.ArrayNode projected = meds.retrieveProjected(emptyCluster, -1, -1, -1);
		assertEquals("Projected query for empty cluster must have 0 elements", 0, projected.size());
	}

	@Test
	public void testTelegramTokenVerificationConstantTimeComparison() {
		String validToken = "ABCDEF123456";
		String candidateUpper = "ABCDEF123456";
		String candidateWrong = "ABCDEF999999";
		String emptyToken = "";

		assertTrue("Matching token must verify successfully",
				models.sr.TelegramSession.verifyTelegramProjectToken(validToken, candidateUpper));
		assertFalse("Mismatched token must fail verification",
				models.sr.TelegramSession.verifyTelegramProjectToken(validToken, candidateWrong));
		assertFalse("Empty token must not match",
				models.sr.TelegramSession.verifyTelegramProjectToken(emptyToken, candidateUpper));
		assertFalse("Candidate with different length must fail",
				models.sr.TelegramSession.verifyTelegramProjectToken(validToken, "ABC"));
	}

	private static class CapturingQueue implements SourceQueueWithComplete<ByteString> {
		final List<ByteString> chunks = new ArrayList<>();
		boolean completed = false;

		@Override
		public CompletionStage<QueueOfferResult> offer(ByteString elem) {
			chunks.add(elem);
			return CompletableFuture.completedFuture(QueueOfferResult.enqueued());
		}

		@Override
		public void complete() {
			completed = true;
		}

		@Override
		public void fail(Throwable ex) {
		}

		@Override
		public CompletionStage<Done> watchCompletion() {
			return CompletableFuture.completedFuture(Done.done());
		}
	}

	private void assertTableHasIndex(String tableName, String expectedSubstring) throws Exception {
		try (Connection connection = DB.getDefault().dataSource().getConnection()) {
			DatabaseMetaData meta = connection.getMetaData();
			try (ResultSet rs = meta.getIndexInfo(null, null, tableName.toUpperCase(), false, false)) {
				List<String> indexes = new ArrayList<>();
				while (rs.next()) {
					String indexName = rs.getString("INDEX_NAME");
					if (indexName != null) {
						indexes.add(indexName.toLowerCase());
					}
				}
				assertTrue("Table " + tableName + " should contain index with '" + expectedSubstring
						+ "', but had: " + indexes,
						indexes.stream().anyMatch(i -> i.contains(expectedSubstring.toLowerCase())));
			}
		}
	}

	@Test
	public void testDatasetConfiguration100KbPayloadLoading() {
		Project project = new Project();
		project.setName("Large Config Project");
		project.setDescription("Project for testing large dataset configuration payloads");
		project.save();

		Dataset ds = new Dataset();
		ds.setName("Large Script Dataset");
		ds.setProject(project);
		ds.setDsType(DatasetType.COMPLETE);
		ds.setCollectorType(Dataset.ACTOR);

		// Payload around 94.5 KB (> 50,000 character default limit that previously triggered PersistenceException)
		String largeScript = "console.log('test');\n".repeat(4500);
		assertTrue("Test payload must exceed default 50,000 char limit", largeScript.length() > 50000);
		ds.getConfiguration().put(Dataset.ACTOR_CODE, largeScript);
		ds.getConfiguration().put(Dataset.API_TOKEN, "token123");
		ds.save();

		// 1. Direct fetch from DB
		Dataset reloaded = Dataset.find.byId(ds.getId());
		assertNotNull("Reloaded dataset must not be null", reloaded);
		assertEquals("Actor code should match saved payload", largeScript, reloaded.configuration(Dataset.ACTOR_CODE, null));

		// 2. Project UI query (the exact path that threw PersistenceException on /projects)
		Project reloadedProject = Project.find.byId(project.getId());
		assertNotNull("Reloaded project must not be null", reloadedProject);
		java.util.Map<String, String> uiSet = reloadedProject.getAllDatasetUIStringSet();
		assertTrue("UI string set must contain SCRIPT entry", uiSet.containsKey("SCRIPT"));
		assertEquals("orange lighten-3", uiSet.get("SCRIPT"));
	}

	@Test
	public void testTimeseriesQueriesWithTsDayAliasAcrossLinkedDSAndClusterDS() {
		Person user = createPerson("TimeseriesAliasTest");
		Project project = Project.create("Timeseries Alias Project", user, "Intro", false, false);
		project.save();

		models.sr.Device device = new models.sr.Device();
		device.setName("Sensor-1");
		device.setProject(project);
		device.save();
		project.getDevices().add(device);

		models.sr.Participant participant = new models.sr.Participant("p_ts@example.com");
		participant.setRefId("part-ts-1");
		participant.setProject(project);
		participant.save();
		project.getParticipants().add(participant);

		models.sr.Cluster cluster = new models.sr.Cluster("TSCluster");
		cluster.setProject(project);
		cluster.getDevices().add(device);
		cluster.getParticipants().add(participant);
		cluster.save();
		project.getClusters().add(cluster);
		project.update();

		Dataset iotDs1 = datasetConnector.create("IoT DS 1", DatasetType.IOT, project, "Desc", "Target", "true");
		iotDs1.save();
		Dataset iotDs2 = datasetConnector.create("IoT DS 2", DatasetType.IOT, project, "Desc", "Target", "true");
		iotDs2.save();
		Dataset diaryDs = datasetConnector.create("Diary DS", DatasetType.DIARY, project, "Desc", "Target", "true");
		diaryDs.save();
		Dataset annotDs = datasetConnector.create("Annot DS", DatasetType.ANNOTATION, project, "Desc", "Target", "true");
		annotDs.save();
		project.refresh();

		TimeseriesDS ts1 = (TimeseriesDS) datasetConnector.getDatasetDS(iotDs1);
		TimeseriesDS ts2 = (TimeseriesDS) datasetConnector.getDatasetDS(iotDs2);
		models.ds.DiaryDS diary = (models.ds.DiaryDS) datasetConnector.getDatasetDS(diaryDs);
		models.ds.AnnotationDS annot = (models.ds.AnnotationDS) datasetConnector.getDatasetDS(annotDs);

		Date now = new Date();
		ts1.addRecord(device, now, "act1", "{\"v\":1}");
		ts2.addRecord(device, now, "act2", "{\"v\":2}");
		TimeseriesDS.flushQueue();
		diary.addRecord(participant, now, "Diary Title", "Diary Entry Text");
		annot.addRecord(cluster, now, "Annot Title", "Annot Text");

		models.ds.ClusterDS clusterDS = app.injector().instanceOf(models.ds.ClusterDS.class);

		// 1. Hour-resolution (< 30 days since creation)
		CapturingQueue qLinkedHour = new CapturingQueue();
		ts1.timeseries(qLinkedHour);
		String linkedHourCsv = qLinkedHour.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("LinkedDS hour timeseries must start with header", linkedHourCsv.startsWith("day,events,\n"));
		assertEquals("LinkedDS hour timeseries must include header + 1 aggregated bucket", 2,
				linkedHourCsv.trim().split("\n").length);

		CapturingQueue qClusterDownloadHour = new CapturingQueue();
		clusterDS.downloadTS(cluster, qClusterDownloadHour);
		String clusterDlHourCsv = qClusterDownloadHour.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS downloadTS hour must start with header", clusterDlHourCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS downloadTS hour must include header + 2 IoT dataset rows", 3,
				clusterDlHourCsv.trim().split("\n").length);

		CapturingQueue qProjectHour = new CapturingQueue();
		clusterDS.timeseries(qProjectHour, project);
		String projectHourCsv = qProjectHour.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS project timeseries hour must start with header", projectHourCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS project timeseries hour must include header + 4 dataset rows", 5,
				projectHourCsv.trim().split("\n").length);

		CapturingQueue qClusterHour = new CapturingQueue();
		clusterDS.timeseries(qClusterHour, cluster);
		String clusterHourCsv = qClusterHour.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS cluster timeseries hour must start with header", clusterHourCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS cluster timeseries hour must include header + 4 dataset rows", 5,
				clusterHourCsv.trim().split("\n").length);

		// 2. Day-resolution (> 30 days since creation)
		Date fortyDaysAgo = new Date(now.getTime() - 40L * 24L * 3600L * 1000L);
		iotDs1.setCreation(fortyDaysAgo);
		iotDs1.update();
		project.setCreation(fortyDaysAgo);
		project.update();
		project.refresh();
		cluster.refresh();

		// Evict cached timeseries visualization for ts1 before re-running
		play.cache.SyncCacheApi cache = DatasetConnector.getCache();
		if (cache != null) {
			cache.remove("table_vis_" + ts1.getDataTableName());
		}

		CapturingQueue qLinkedDay = new CapturingQueue();
		datasetConnector.getDatasetDS(iotDs1).timeseries(qLinkedDay);
		String linkedDayCsv = qLinkedDay.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("LinkedDS day timeseries must start with header", linkedDayCsv.startsWith("day,events,\n"));
		assertEquals("LinkedDS day timeseries must include header + 1 aggregated day row", 2,
				linkedDayCsv.trim().split("\n").length);

		CapturingQueue qClusterDownloadDay = new CapturingQueue();
		clusterDS.downloadTS(cluster, qClusterDownloadDay);
		String clusterDlDayCsv = qClusterDownloadDay.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS downloadTS day must start with header", clusterDlDayCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS downloadTS day must include header + 2 IoT dataset rows", 3,
				clusterDlDayCsv.trim().split("\n").length);

		CapturingQueue qProjectDay = new CapturingQueue();
		clusterDS.timeseries(qProjectDay, project);
		String projectDayCsv = qProjectDay.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS project timeseries day must start with header", projectDayCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS project timeseries day must include header + 4 dataset rows", 5,
				projectDayCsv.trim().split("\n").length);

		CapturingQueue qClusterDay = new CapturingQueue();
		clusterDS.timeseries(qClusterDay, cluster);
		String clusterDayCsv = qClusterDay.chunks.stream().map(ByteString::utf8String).reduce("", String::concat);
		assertTrue("ClusterDS cluster timeseries day must start with header", clusterDayCsv.startsWith("day,events,dataset\n"));
		assertEquals("ClusterDS cluster timeseries day must include header + 4 dataset rows", 5,
				clusterDayCsv.trim().split("\n").length);
	}
}
