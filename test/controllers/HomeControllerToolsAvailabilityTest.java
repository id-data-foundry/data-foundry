package controllers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import services.api.ai.LocalModelMetadata;

public class HomeControllerToolsAvailabilityTest {

	private Application buildApp(Map<String, Object> extraConfig) {
		Map<String, Object> config = new HashMap<>();
		config.put("db.default.driver", "org.h2.Driver");
		config.put("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END");
		config.put("play.evolutions.db.default.autoApply", true);
		config.putAll(extraConfig);
		return new GuiceApplicationBuilder().configure(config).build();
	}

	private static String cardSection(String html, String cardTitle) {
		String marker = "<span class=\"card-title\">" + cardTitle + "</span>";
		int start = html.indexOf(marker);
		assertTrue("Expected card title '" + cardTitle + "' in HTML", start >= 0);
		int end = html.indexOf("<div class=\"col s12 l4\">", start);
		if (end < 0) {
			end = html.length();
		}
		return html.substring(start, end);
	}

	@Test
	public void testOnlyLlmAvailableDisablesMediaTranscription() {
		Application app = buildApp(Map.of(
				"df.processing.ai.baseurl", "http://localhost:9191/v1",
				"df.processing.ai.stt.longform.url", ""
		));
		try {
			LocalModelMetadata metadata = app.injector().instanceOf(LocalModelMetadata.class);
			metadata.updateModels("[{\"id\": \"openai/gpt-oss-20b\", \"name\": \"GPT OSS\", \"type\": \"text\"}]");
			metadata.setTextToTextAvailable(true);
			metadata.setSpeechToTextAvailable(false);

			HomeController controller = app.injector().instanceOf(HomeController.class);
			Result result = controller.tools();
			assertEquals(Http.Status.OK, result.status());
			String html = Helpers.contentAsString(result);

			assertTrue(html.contains("AI-supported tools"));

			String transcribeCard = cardSection(html, "Media transcription");
			assertTrue(transcribeCard.contains("Currently unavailable"));
			assertFalse(transcribeCard.contains("href=\""));

			String translateCard = cardSection(html, "Translate");
			assertTrue(translateCard.contains(">Open</a>"));
			assertFalse(translateCard.contains("Currently unavailable"));

			String examplesCard = cardSection(html, "Local AI Examples");
			assertTrue(examplesCard.contains(">Open</a>"));
			assertFalse(examplesCard.contains("Currently unavailable"));

			String analysisCard = cardSection(html, "Text Analysis");
			assertTrue(analysisCard.contains(">Open</a>"));
			assertFalse(analysisCard.contains("Currently unavailable"));
		} finally {
			Helpers.stop(app);
		}
	}

	@Test
	public void testOnlySttAvailableDisablesLlmTools() {
		Application app = buildApp(Map.of(
				"df.processing.ai.baseurl", "http://localhost:9191/v1",
				"df.processing.ai.stt.longform.url", "http://localhost:8092/v1"
		));
		try {
			LocalModelMetadata metadata = app.injector().instanceOf(LocalModelMetadata.class);
			// Even if /chat/completions happened to respond, only STT model is present -> no LLM models
			metadata.updateModels("[{\"id\": \"parakeet_v3\", \"name\": \"parakeet_v3\"}]");
			metadata.setTextToTextAvailable(true);
			metadata.setSpeechToTextAvailable(true);

			HomeController controller = app.injector().instanceOf(HomeController.class);
			Result result = controller.tools();
			assertEquals(Http.Status.OK, result.status());
			String html = Helpers.contentAsString(result);

			String transcribeCard = cardSection(html, "Media transcription");
			assertTrue(transcribeCard.contains(">Open</a>"));
			assertFalse(transcribeCard.contains("Currently unavailable"));

			for (String title : new String[] { "Translate", "Local AI Examples", "Text Analysis" }) {
				String card = cardSection(html, title);
				assertTrue("Expected " + title + " to be unavailable", card.contains("Currently unavailable"));
				assertFalse("Expected " + title + " not to have an Open link", card.contains(">Open</a>"));
			}
		} finally {
			Helpers.stop(app);
		}
	}

	@Test
	public void testDedicatedSttUrlWithoutBaseUrlShowsSectionWithOnlyTranscriptionEnabled() {
		Application app = buildApp(Map.of(
				"df.processing.ai.baseurl", "",
				"df.processing.ai.stt.longform.url", "http://localhost:8092/v1"
		));
		try {
			LocalModelMetadata metadata = app.injector().instanceOf(LocalModelMetadata.class);
			metadata.setSpeechToTextAvailable(true);
			metadata.setTextToTextAvailable(false);

			HomeController controller = app.injector().instanceOf(HomeController.class);
			Result result = controller.tools();
			assertEquals(Http.Status.OK, result.status());
			String html = Helpers.contentAsString(result);

			assertTrue(html.contains("AI-supported tools"));

			String transcribeCard = cardSection(html, "Media transcription");
			assertTrue(transcribeCard.contains(">Open</a>"));

			for (String title : new String[] { "Translate", "Local AI Examples", "Text Analysis" }) {
				String card = cardSection(html, title);
				assertTrue(card.contains("Currently unavailable"));
			}
		} finally {
			Helpers.stop(app);
		}
	}

	@Test
	public void testBothAvailableEnablesAllAndUnconfiguredHidesSection() {
		Application enabledApp = buildApp(Map.of(
				"df.processing.ai.baseurl", "http://localhost:9191/v1",
				"df.processing.ai.stt.longform.url", "http://localhost:8092/v1"
		));
		try {
			LocalModelMetadata metadata = enabledApp.injector().instanceOf(LocalModelMetadata.class);
			metadata.updateModels("[{\"id\": \"openai/gpt-oss-20b\", \"name\": \"GPT OSS\", \"type\": \"text\"}]");
			metadata.setTextToTextAvailable(true);
			metadata.setSpeechToTextAvailable(true);

			HomeController controller = enabledApp.injector().instanceOf(HomeController.class);
			String html = Helpers.contentAsString(controller.tools());

			assertTrue(html.contains("AI-supported tools"));
			assertFalse(html.contains("Currently unavailable"));
			for (String title : new String[] { "Media transcription", "Translate", "Local AI Examples", "Text Analysis" }) {
				assertTrue(cardSection(html, title).contains(">Open</a>"));
			}
		} finally {
			Helpers.stop(enabledApp);
		}

		Application disabledApp = buildApp(Map.of(
				"df.processing.ai.baseurl", "",
				"df.processing.ai.stt.longform.url", ""
		));
		try {
			HomeController controller = disabledApp.injector().instanceOf(HomeController.class);
			String html = Helpers.contentAsString(controller.tools());
			assertFalse(html.contains("AI-supported tools"));
		} finally {
			Helpers.stop(disabledApp);
		}
	}

	@Test
	public void testTranscribeViewsGateAnalyzeTranscriptButtonOnLlmAvailability() {
		Application app = buildApp(Map.of());
		try {
			String indexWithoutLlm = views.html.tools.transcribe.index.render(false).body();
			assertFalse(indexWithoutLlm.contains("id=\"analyze-transcript-btn\""));

			String indexWithLlm = views.html.tools.transcribe.index.render(true).body();
			assertTrue(indexWithLlm.contains("id=\"analyze-transcript-btn\""));

			String resultWithoutLlm = views.html.tools.transcribe.result.render("token-123", false).body();
			assertFalse(resultWithoutLlm.contains("id=\"analyze-transcript-btn\""));

			String resultWithLlm = views.html.tools.transcribe.result.render("token-123", true).body();
			assertTrue(resultWithLlm.contains("id=\"analyze-transcript-btn\""));
		} finally {
			Helpers.stop(app);
		}
	}
}
