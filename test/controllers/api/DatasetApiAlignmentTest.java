package controllers.api;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static play.mvc.Http.Status.BAD_REQUEST;
import static play.mvc.Http.Status.FORBIDDEN;
import static play.mvc.Http.Status.NOT_FOUND;
import static play.mvc.Http.Status.OK;
import static play.mvc.Http.Status.SEE_OTHER;
import static play.test.Helpers.GET;
import static play.test.Helpers.POST;
import static play.test.Helpers.contentAsString;
import static play.test.Helpers.route;

import java.util.Collections;
import java.util.Date;
import java.util.UUID;

import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import datasets.DatasetConnector;
import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.libs.Json;
import play.mvc.Http;
import play.mvc.Result;
import play.test.WithApplication;
import utils.auth.TokenResolverUtil;

/**
 * Tests verifying Issue #10 API endpoint alignment:
 * - Primary /api/v1/datasets/iot/:id and /api/v1/datasets/iot/:id/csv reverse routes
 * - Backwards-compatible /ts/ and /datasets/ts/logFile/ aliases
 * - /api/docs redirect to Swagger UI
 * - Dataset UI example templates render v1 endpoints and distinguish v1 vs v2 Swagger
 */
public class DatasetApiAlignmentTest extends WithApplication {

	private static final String TEST_PROJECT_SECRET = "test-project-token-secret-123456";

	private DatasetConnector datasetConnector;
	private TokenResolverUtil tokenResolverUtil;

	private Project project;
	private Dataset iotDataset;
	private String apiToken;

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
				.configure("play.evolutions.db.default.autoApply", true)
				.configure("df.keys.project", TEST_PROJECT_SECRET)
				.configure("df.keys.registration", Collections.singletonList("reg-key"))
				.build();
	}

	@Before
	public void setUp() {
		datasetConnector = app.injector().instanceOf(DatasetConnector.class);
		tokenResolverUtil = app.injector().instanceOf(TokenResolverUtil.class);

		Person owner = new Person();
		owner.setFirstname("Api");
		owner.setLastname("Owner");
		owner.setEmail("apiowner_" + UUID.randomUUID() + "@example.com");
		owner.setUser_id(UUID.randomUUID().toString());
		owner.save();

		project = Project.create("API Alignment Project", owner, "Intro", false, false);
		project.save();

		iotDataset = datasetConnector.create("IoT Test DS", DatasetType.IOT, project, "Test IoT", "Sensors", null);
		iotDataset.setOpenParticipation(true);
		apiToken = tokenResolverUtil.getDatasetToken(iotDataset.getId());
		iotDataset.getConfiguration().put(Dataset.API_TOKEN, apiToken);
		iotDataset.save();
		iotDataset.update();
	}

	@Test
	public void testReverseRoutesResolveToPrimaryIotPaths() {
		assertEquals("/api/v1/datasets/iot/" + iotDataset.getId(),
				controllers.api.routes.TimeseriesDSController.logApi(iotDataset.getId(), "").url());
		assertEquals("/api/v1/datasets/iot/" + iotDataset.getId() + "/csv",
				controllers.api.routes.TimeseriesDSController.logFileApi(iotDataset.getId()).url());
	}

	@Test
	public void testV1IotAndTsJsonIngestionAliases() {
		ObjectNode payload = Json.newObject();
		payload.put("activity", "testing");
		payload.put("temperature", 22.5);

		Result iotResult = route(app, new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/datasets/iot/" + iotDataset.getId())
				.header("api_token", apiToken)
				.header("source_id", "sensor-01")
				.bodyJson(payload));
		assertEquals(OK, iotResult.status());

		ArrayNode batchPayload = Json.newArray();
		batchPayload.add(payload);

		Result tsResult = route(app, new Http.RequestBuilder()
				.method(POST)
				.uri("/api/v1/datasets/ts/" + iotDataset.getId())
				.header("api_token", apiToken)
				.header("source_id", "sensor-01")
				.bodyJson(batchPayload));
		assertEquals(OK, tsResult.status());
	}

	@Test
	public void testV1IotTsAndLegacyCsvBatchAliases() {
		String csvBody = "activity,temperature,humidity\nWALKING,21.0,45\n";

		for (String uri : new String[] {
				"/api/v1/datasets/iot/" + iotDataset.getId() + "/csv",
				"/api/v1/datasets/ts/" + iotDataset.getId() + "/csv",
				"/datasets/ts/logFile/" + iotDataset.getId()
		}) {
			Result res = route(app, new Http.RequestBuilder()
					.method(POST)
					.uri(uri)
					.header("Content-Type", "text/plain")
					.header("api_token", apiToken)
					.header("source_id", "sensor-01")
					.bodyText(csvBody));
			assertEquals("CSV upload should return 200 for " + uri, OK, res.status());
			assertTrue(contentAsString(res).contains("1 lines inserted."));
		}
	}

	@Test
	public void testApiDocsRedirect() {
		Result res = route(app, new Http.RequestBuilder().method(GET).uri("/api/docs"));
		assertEquals(SEE_OTHER, res.status());
		assertEquals("/api/v2/docs/datafoundry.html", res.redirectLocation().orElse(""));
	}

	@Test
	public void testDatasetUiExampleTemplatesUseV1AndClarifyApiTiers() {
		Http.Request req = new Http.RequestBuilder().method(GET).uri("/").host("localhost:9000").build();

		String iotHtml = views.html.elements.documentation.howtoHTTPPostIoT.render(iotDataset, req).body();
		assertTrue(iotHtml.contains("/api/v1/datasets/iot/" + iotDataset.getId()));
		assertTrue(iotHtml.contains("/api/v1/datasets/iot/" + iotDataset.getId() + "/csv"));
		assertTrue(iotHtml.contains("v1 Dataset Token API"));
		assertTrue(iotHtml.contains("/api/v2/docs/datafoundry.html"));
		assertTrue(iotHtml.contains("simplifies accessing the IoT dataset"));
		assertFalse(iotHtml.contains("simplifies accessing the Entity dataset"));

		String docsHtml = views.html.home.documentation.render().body();
		assertTrue(docsHtml.contains("/api/v2/docs/datafoundry.html"));
		assertTrue(docsHtml.contains("/documentation/Reference/DFapi.html"));
	}

	@Test
	public void testV1ApiErrorResponses() {
		ObjectNode jsonPayload = Json.newObject().put("temperature", 22.5);
		String csvBody = "activity,temperature\nWALKING,21.0\n";

		// Missing dataset -> 404 on v1 API endpoints (both /iot/ and /ts/ aliases)
		for (String uri : new String[] {
				"/api/v1/datasets/iot/999999",
				"/api/v1/datasets/ts/999999"
		}) {
			Result res = route(app, new Http.RequestBuilder()
					.method(POST).uri(uri)
					.header("api_token", apiToken)
					.header("source_id", "sensor-01")
					.bodyJson(jsonPayload));
			assertEquals("Missing dataset should return 404 for " + uri, NOT_FOUND, res.status());
		}
		for (String uri : new String[] {
				"/api/v1/datasets/iot/999999/csv",
				"/api/v1/datasets/ts/999999/csv"
		}) {
			Result res = route(app, new Http.RequestBuilder()
					.method(POST).uri(uri)
					.header("Content-Type", "text/plain")
					.header("api_token", apiToken)
					.header("source_id", "sensor-01")
					.bodyText(csvBody));
			assertEquals("Missing dataset CSV upload should return 404 for " + uri, NOT_FOUND, res.status());
		}

		// Non-IoT dataset -> 400 (instead of ClassCastException 500)
		Dataset entityDs = datasetConnector.create("Entity Test DS", DatasetType.ENTITY, project, "Desc", "Items", null);
		entityDs.save();
		String entityToken = tokenResolverUtil.getDatasetToken(entityDs.getId());

		Result wrongTypeJson = route(app, new Http.RequestBuilder()
				.method(POST).uri("/api/v1/datasets/iot/" + entityDs.getId())
				.header("api_token", entityToken)
				.header("source_id", "sensor-01")
				.bodyJson(jsonPayload));
		assertEquals(BAD_REQUEST, wrongTypeJson.status());

		Result wrongTypeCsv = route(app, new Http.RequestBuilder()
				.method(POST).uri("/api/v1/datasets/iot/" + entityDs.getId() + "/csv")
				.header("Content-Type", "text/plain")
				.header("api_token", entityToken)
				.header("source_id", "sensor-01")
				.bodyText(csvBody));
		assertEquals(BAD_REQUEST, wrongTypeCsv.status());

		// Closed IoT dataset -> 403
		Dataset closedDs = datasetConnector.create("Closed IoT DS", DatasetType.IOT, project, "Closed", "Sensors", null);
		closedDs.setStart(new Date(System.currentTimeMillis() - 86400000L * 10));
		closedDs.setEnd(new Date(System.currentTimeMillis() - 86400000L * 2));
		closedDs.save();
		String closedToken = tokenResolverUtil.getDatasetToken(closedDs.getId());

		Result closedJson = route(app, new Http.RequestBuilder()
				.method(POST).uri("/api/v1/datasets/iot/" + closedDs.getId())
				.header("api_token", closedToken)
				.header("source_id", "sensor-01")
				.bodyJson(jsonPayload));
		assertEquals(FORBIDDEN, closedJson.status());

		Result closedCsv = route(app, new Http.RequestBuilder()
				.method(POST).uri("/api/v1/datasets/iot/" + closedDs.getId() + "/csv")
				.header("Content-Type", "text/plain")
				.header("api_token", closedToken)
				.header("source_id", "sensor-01")
				.bodyText(csvBody));
		assertEquals(FORBIDDEN, closedCsv.status());

		// Legacy web routes keep their 303 redirect behaviour
		Result legacyLog = route(app, new Http.RequestBuilder()
				.method(POST).uri("/datasets/ts/log/999999")
				.header("api_token", apiToken)
				.header("source_id", "sensor-01")
				.bodyJson(jsonPayload));
		assertEquals(SEE_OTHER, legacyLog.status());

		Result legacyLogFile = route(app, new Http.RequestBuilder()
				.method(POST).uri("/datasets/ts/logFile/999999")
				.header("Content-Type", "text/plain")
				.header("api_token", apiToken)
				.header("source_id", "sensor-01")
				.bodyText(csvBody));
		assertEquals(SEE_OTHER, legacyLogFile.status());
	}
}
