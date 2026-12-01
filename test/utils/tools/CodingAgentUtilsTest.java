package utils.tools;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;

import org.junit.Test;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import models.DatasetType;

public class CodingAgentUtilsTest {

	@Test
	public void testCleanThinkingTags() {
		// Clean standard thinking block
		assertEquals("Hello world", CodingAgentUtils.cleanThinkingTags("<think>Some internal thought</think>Hello world"));
		
		// Multi-line thinking block
		assertEquals("Result here", CodingAgentUtils.cleanThinkingTags("<think>\nStep 1\nStep 2\n</think>\nResult here"));
		
		// Unclosed thinking tag
		assertEquals("", CodingAgentUtils.cleanThinkingTags("<think>Incomplete thought..."));
		
		// Missing opening tag
		assertEquals("Finished text", CodingAgentUtils.cleanThinkingTags("Unopened thought\n</think>\nFinished text"));

		// Thought tag variant
		assertEquals("Hello world", CodingAgentUtils.cleanThinkingTags("<thought>Internal reflection</thought>Hello world"));
		assertEquals("", CodingAgentUtils.cleanThinkingTags("<thought>Unclosed reflection..."));
		assertEquals("Finished text", CodingAgentUtils.cleanThinkingTags("Unopened\n</thought>\nFinished text"));

		// final<|message|> token
		assertEquals("Final response text", CodingAgentUtils.cleanThinkingTags("<think>Reasoning...</think>final<|message|>Final response text"));
		assertEquals("Only final text", CodingAgentUtils.cleanThinkingTags("Prefix final<|message|>Only final text"));
		
		// Null and empty
		assertEquals("", CodingAgentUtils.cleanThinkingTags(null));
		assertEquals("", CodingAgentUtils.cleanThinkingTags(""));
		assertEquals("Regular text without think tags", CodingAgentUtils.cleanThinkingTags("Regular text without think tags"));
	}

	@Test
	public void testCleanToolCallTags() {
		// Standard XML tool call
		String xmlToolCall = "<tool_call>\n{\"name\": \"search_knowledge_base\", \"arguments\": {\"query\": \"test\"}}\n</tool_call>\nHere is the answer.";
		assertEquals("Here is the answer.", CodingAgentUtils.cleanToolCallTags(xmlToolCall));

		// Unclosed XML tool call
		String unclosedXml = "<tool_call>\n{\"name\": \"write_user_file\", \"arguments\": {\"filename\": \"notes.md\"";
		assertEquals("", CodingAgentUtils.cleanToolCallTags(unclosedXml));

		// Orphaned closing tag
		String orphanedXml = "random preamble\n</tool_call>\nReal output.";
		assertEquals("Real output.", CodingAgentUtils.cleanToolCallTags(orphanedXml));

		// Multiple tool call blocks
		String multiXml = "<tool_call>{\"name\": \"call1\"}</tool_call> intermediate <tool_call>{\"name\": \"call2\"}</tool_call> done.";
		assertEquals("intermediate  done.", CodingAgentUtils.cleanToolCallTags(multiXml));

		// Markdown tool call code fences
		String codeFenceToolCall = "```tool_call\n{\"name\": \"update_user_memory\", \"arguments\": {\"topic\": \"bio\"}}\n```\nMemory updated.";
		assertEquals("Memory updated.", CodingAgentUtils.cleanToolCallTags(codeFenceToolCall));

		String toolcallFence = "```toolcall\n{\"name\": \"test\"}\n```\nDone.";
		assertEquals("Done.", CodingAgentUtils.cleanToolCallTags(toolcallFence));

		String toolFence = "```tool\n{\"name\": \"test\"}\n```\nAll set.";
		assertEquals("All set.", CodingAgentUtils.cleanToolCallTags(toolFence));

		// Special [TOOL_CALLS] format
		String bracketFormat = "[TOOL_CALLS] [{\"name\": \"read_user_file\", \"arguments\": {\"filename\": \"a.md\"}}] [/TOOL_CALLS]\nFile contents read.";
		assertEquals("File contents read.", CodingAgentUtils.cleanToolCallTags(bracketFormat));

		// Unclosed [TOOL_CALLS]
		String unclosedBracket = "[TOOL_CALLS] [{\"name\": \"search\"}";
		assertEquals("", CodingAgentUtils.cleanToolCallTags(unclosedBracket));

		// Alternative function and call tags
		String functionTag = "<function=search_knowledge_base>{\"query\": \"abc\"}</function>Result found.";
		assertEquals("Result found.", CodingAgentUtils.cleanToolCallTags(functionTag));

		String callTag = "<call:write_user_file filename=\"notes.md\">content</call:write_user_file>File saved.";
		assertEquals("File saved.", CodingAgentUtils.cleanToolCallTags(callTag));

		String selfClosingCall = "<call:delete_user_memory topic=\"test\">Topic deleted.";
		assertEquals("Topic deleted.", CodingAgentUtils.cleanToolCallTags(selfClosingCall));

		// Hallucinated tool response and observation echoes
		String responseEcho = "<tool_response>Success: wrote 20 bytes</tool_response>Operation complete.";
		assertEquals("Operation complete.", CodingAgentUtils.cleanToolCallTags(responseEcho));

		String observationEcho = "<observation>Documents searched, 3 hits</observation>Here are the findings.";
		assertEquals("Here are the findings.", CodingAgentUtils.cleanToolCallTags(observationEcho));

		// Regular code blocks (e.g. python, json) should NOT be stripped!
		String pythonCode = "Here is Python code:\n```python\ndef hello():\n    return 'world'\n```\nEnjoy!";
		assertEquals(pythonCode, CodingAgentUtils.cleanToolCallTags(pythonCode));

		String jsonCode = "Config:\n```json\n{\"setting\": true}\n```\n";
		assertEquals(jsonCode.trim(), CodingAgentUtils.cleanToolCallTags(jsonCode));

		// Null and empty
		assertEquals("", CodingAgentUtils.cleanToolCallTags(null));
		assertEquals("", CodingAgentUtils.cleanToolCallTags(""));
		assertEquals("Regular text without tool tags", CodingAgentUtils.cleanToolCallTags("Regular text without tool tags"));
	}

	@Test
	public void testCleanAgentOutput() {
		File datasetFolder = new File("/workspace/DataFoundry/public/uploads/datasets/p100__d200");

		// Combined thinking tokens + tool calls + filesystem path
		String combined = "<think>\nThinking about user files...\n</think>\n"
				+ "<tool_call>\n{\"name\": \"search_knowledge_base\", \"arguments\": {\"query\": \"haptics\"}}\n</tool_call>\n"
				+ "The document is located at /workspace/DataFoundry/public/uploads/datasets/p100__d200/haptics.pdf with valuable findings.";

		String cleaned = CodingAgentUtils.cleanAgentOutput(combined, datasetFolder);
		assertEquals("The document is located at PATH/haptics.pdf with valuable findings.", cleaned);

		// Pure thinking and pure tool call should clean to empty
		String pureInternal = "<think>Pondering...</think><tool_call>{\"name\": \"update\"}</tool_call>";
		assertEquals("", CodingAgentUtils.cleanAgentOutput(pureInternal, datasetFolder));

		// Null and empty
		assertEquals("", CodingAgentUtils.cleanAgentOutput(null, datasetFolder));
		assertEquals("", CodingAgentUtils.cleanAgentOutput("", datasetFolder));
	}

	@Test
	public void testFilterDatasetPath() {
		File datasetFolder = new File("/workspace/DataFoundry/public/uploads/datasets/p100__d200");

		// Absolute file path
		String text1 = "I have updated the file in /workspace/DataFoundry/public/uploads/datasets/p100__d200/index.html successfully.";
		assertEquals("I have updated the file in PATH/index.html successfully.",
				CodingAgentUtils.filterDatasetPath(text1, datasetFolder));

		// Absolute directory path without trailing slash
		String text2 = "Files saved in /workspace/DataFoundry/public/uploads/datasets/p100__d200.";
		assertEquals("Files saved in PATH.", CodingAgentUtils.filterDatasetPath(text2, datasetFolder));

		// Agentscope workspace directory
		String text3 = "Checked /workspace/DataFoundry/public/uploads/datasets/p100__d200/.agentscope/knowledge/OOCSI.md.";
		assertEquals("Checked PATH/knowledge/OOCSI.md.", CodingAgentUtils.filterDatasetPath(text3, datasetFolder));

		// Multiple occurrences
		String text4 = "Copied from /workspace/DataFoundry/public/uploads/datasets/p100__d200/a.js to /workspace/DataFoundry/public/uploads/datasets/p100__d200/b.js.";
		assertEquals("Copied from PATH/a.js to PATH/b.js.", CodingAgentUtils.filterDatasetPath(text4, datasetFolder));

		// Clean text without paths
		String text5 = "Here is the code for your index.html.";
		assertEquals(text5, CodingAgentUtils.filterDatasetPath(text5, datasetFolder));

		// Null and empty inputs
		assertNull(CodingAgentUtils.filterDatasetPath(null, datasetFolder));
		assertEquals("", CodingAgentUtils.filterDatasetPath("", datasetFolder));

		// Project root path (new File(""))
		String projectRoot = new File("").getAbsolutePath();
		if (projectRoot != null && !projectRoot.isEmpty()) {
			String textWithProjectRoot = "Project root is located at " + projectRoot + "/conf/application.conf";
			assertEquals("Project root is located at PATH/conf/application.conf",
					CodingAgentUtils.filterDatasetPath(textWithProjectRoot, datasetFolder));

			String textWithNullDataset = "Look at " + projectRoot + "/build.sbt";
			assertEquals("Look at PATH/build.sbt", CodingAgentUtils.filterDatasetPath(textWithNullDataset, null));
		}
	}

	@Test
	public void testBotConstantsAndSummoning() {
		// Constants
		assertEquals("boter", CodingAgentUtils.BOT_NAME);
		assertEquals("@boter", CodingAgentUtils.BOT_SUMMON_TAG);
		assertEquals("@boter 🧈", CodingAgentUtils.BOT_DISPLAY_NAME);

		// Direct summoning
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("@boter"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("@boter please help"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("Hello @boter, what is this?"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("Can you check this @boter?"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("@boter: create an index.html"));

		// Case-insensitive summoning
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("@Boter can you help?"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("@BOTER status report"));
		org.junit.Assert.assertTrue(CodingAgentUtils.isAgentSummoned("Hey @BoTeR!"));

		// Non-summoning human chat
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned("Hello team!"));
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned("Hey Bob, what do you think?"));
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned("The robotics club meets tomorrow"));
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned("Pass the water bottle"));
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned(""));
		org.junit.Assert.assertFalse(CodingAgentUtils.isAgentSummoned(null));
	}

	@Test
	public void testFormatUserMessageForAgent() {
		assertEquals("Alice S.: Hello everyone", CodingAgentUtils.formatUserMessageForAgent("Alice S.", "Hello everyone"));
		assertEquals("Bob K.: @bot please edit index.html",
				CodingAgentUtils.formatUserMessageForAgent("Bob K.", "@bot please edit index.html"));
		assertEquals("Hello world", CodingAgentUtils.formatUserMessageForAgent(null, "Hello world"));
		assertEquals("Hello world", CodingAgentUtils.formatUserMessageForAgent("", "Hello world"));
		assertEquals("Alice S.: ", CodingAgentUtils.formatUserMessageForAgent("Alice S.", null));
	}

	@Test
	public void testSubAgentConstantsAndMessages() {
		assertEquals("comrade roomboter", CodingAgentUtils.SUBAGENT_NAME);

		String startMsg = CodingAgentUtils.getRandomSubAgentStartMessage();
		org.junit.Assert.assertNotNull(startMsg);
		org.junit.Assert.assertTrue(startMsg.contains(CodingAgentUtils.SUBAGENT_NAME));

		String completionMsg = CodingAgentUtils.getRandomSubAgentCompletionMessage();
		org.junit.Assert.assertNotNull(completionMsg);
		org.junit.Assert.assertTrue(completionMsg.contains(CodingAgentUtils.SUBAGENT_NAME));
	}

	@Test
	public void testDatasetTypeMapping() {
		// COMPLETE must be named FILES
		assertEquals("FILES", CodingAgentUtils.getDatasetType(DatasetType.COMPLETE));

		// Other types retain their standard naming
		assertEquals("IOT", CodingAgentUtils.getDatasetType(DatasetType.IOT));
		assertEquals("TIMESERIES", CodingAgentUtils.getDatasetType(DatasetType.TIMESERIES));
		assertEquals("ENTITY", CodingAgentUtils.getDatasetType(DatasetType.ENTITY));
		assertEquals("MEDIA", CodingAgentUtils.getDatasetType(DatasetType.MEDIA));
		assertEquals("ANNOTATION", CodingAgentUtils.getDatasetType(DatasetType.ANNOTATION));
		assertEquals("DIARY", CodingAgentUtils.getDatasetType(DatasetType.DIARY));
		assertEquals("FORM", CodingAgentUtils.getDatasetType(DatasetType.FORM));
		assertEquals("SURVEY", CodingAgentUtils.getDatasetType(DatasetType.SURVEY));
		assertEquals("MOVEMENT", CodingAgentUtils.getDatasetType(DatasetType.MOVEMENT));
		assertEquals("ES", CodingAgentUtils.getDatasetType(DatasetType.ES));
		assertEquals("FITBIT", CodingAgentUtils.getDatasetType(DatasetType.FITBIT));
		assertEquals("GOOGLEFIT", CodingAgentUtils.getDatasetType(DatasetType.GOOGLEFIT));
		assertEquals("LINKED", CodingAgentUtils.getDatasetType(DatasetType.LINKED));

		// Null check
		assertEquals("", CodingAgentUtils.getDatasetType(null));
	}

	@Test
	public void testDatasetApiRoutes() {
		// IoT / Timeseries routes
		ObjectNode iotRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.IOT, 101L);
		assertNotNull(iotRoutes);
		assertEquals("POST /api/v1/datasets/iot/101", iotRoutes.get("log").asText());
		assertEquals("GET /datasets/download/json/101", iotRoutes.get("downloadJson").asText());
		assertEquals("GET /datasets/download/101", iotRoutes.get("downloadCsv").asText());

		// Entity routes
		ObjectNode entityRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.ENTITY, 102L);
		assertNotNull(entityRoutes);
		assertEquals("GET /api/v1/datasets/entity/102", entityRoutes.get("getItem").asText());
		assertEquals("POST /api/v1/datasets/entity/102", entityRoutes.get("addItem").asText());
		assertEquals("PUT /api/v1/datasets/entity/102", entityRoutes.get("updateItem").asText());
		assertEquals("DELETE /api/v1/datasets/entity/102", entityRoutes.get("deleteItem").asText());
		assertEquals("GET /datasets/download/json/102", entityRoutes.get("downloadJson").asText());
		assertEquals("GET /datasets/download/102", entityRoutes.get("downloadCsv").asText());

		// Media routes
		ObjectNode mediaRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.MEDIA, 103L);
		assertNotNull(mediaRoutes);
		assertEquals("POST /api/v1/datasets/media/103", mediaRoutes.get("uploadMedia").asText());
		assertEquals("GET /api/v1/datasets/media/103/{filename}", mediaRoutes.get("getMedia").asText());
		assertEquals("PUT /api/v1/datasets/media/103/{itemId}", mediaRoutes.get("updateMedia").asText());

		// Complete / Files routes
		ObjectNode completeRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.COMPLETE, 104L);
		assertNotNull(completeRoutes);
		assertEquals("POST /api/v1/datasets/files/104", completeRoutes.get("uploadFile").asText());
		assertEquals("GET /datasets/files/downloadLatest/104/{fileName}",
				completeRoutes.get("downloadLatestFile").asText());
		assertEquals("GET /datasets/files/download/104/{fileId}", completeRoutes.get("downloadFile").asText());
		assertEquals("GET /datasets/web/104/{filepath}", completeRoutes.get("web").asText());

		// Annotation routes
		ObjectNode annotationRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.ANNOTATION, 105L);
		assertNotNull(annotationRoutes);
		assertEquals("POST /api/v2/datasets/annotation/105", annotationRoutes.get("addRecord").asText());

		// Diary routes
		ObjectNode diaryRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.DIARY, 106L);
		assertNotNull(diaryRoutes);
		assertEquals("POST /api/v2/datasets/diary/106/{participant_id}", diaryRoutes.get("addRecord").asText());

		// Form and Survey routes
		ObjectNode formRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.FORM, 107L);
		assertEquals("POST /datasets/form/record/107", formRoutes.get("record").asText());
		assertEquals("GET /datasets/form/raw/107.csv", formRoutes.get("downloadCsv").asText());

		ObjectNode surveyRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.SURVEY, 108L);
		assertEquals("POST /datasets/survey/record/108/{invite_token}", surveyRoutes.get("record").asText());
		assertEquals("GET /datasets/survey/raw/108.csv", surveyRoutes.get("downloadCsv").asText());

		// Movement and ES routes
		ObjectNode movementRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.MOVEMENT, 109L);
		assertEquals("POST /api/v2/datasets/upload/109", movementRoutes.get("uploadFile").asText());

		// Wearable routes
		ObjectNode fitbitRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.FITBIT, 110L);
		assertEquals("GET /datasets/fitbit/heartrate/110", fitbitRoutes.get("heartrate").asText());

		// Null safety
		ObjectNode nullTypeRoutes = CodingAgentUtils.getDatasetApiRoutes(null, 111L);
		assertEquals(0, nullTypeRoutes.size());

		ObjectNode nullIdRoutes = CodingAgentUtils.getDatasetApiRoutes(DatasetType.IOT, null);
		assertEquals(0, nullIdRoutes.size());
	}

	@Test
	public void testResolveLocalProxyUrlAndBasePath() {
		// Test basePath resolution via reverse router
		assertEquals("/v1", CodingAgentUtils.resolveLocalProxyBasePath());

		// Test default port 9000 with empty config
		Config config1 = ConfigFactory.empty();
		assertEquals("http://localhost:9000/v1", CodingAgentUtils.resolveLocalProxyUrl(config1));

		// Test resolution from play.server.http.port
		Config config2 = ConfigFactory.parseString("play.server.http.port = 9005");
		assertEquals("http://localhost:9005/v1", CodingAgentUtils.resolveLocalProxyUrl(config2));

		// Test custom basePath overload
		Config config3 = ConfigFactory.parseString("play.server.http.port = 9000");
		assertEquals("http://localhost:9000/api/v2", CodingAgentUtils.resolveLocalProxyUrl(config3, "/api/v2"));
		assertEquals("http://localhost:9000", CodingAgentUtils.resolveLocalProxyUrl(config3, ""));

		// Test null config fallback
		assertEquals("http://localhost:9000/v1", CodingAgentUtils.resolveLocalProxyUrl(null));
	}

	@Test
	public void testCodingAgentFilesKnowledgeTemplates() {
		String knowledgeIndex = views.html.tools.codingagent.knowledge.index.render().body();
		assertTrue(knowledgeIndex.contains("FILES"));
		assertTrue(knowledgeIndex.contains("DF-files-dataset.md"));

		String filesKnowledge = views.html.tools.codingagent.knowledge.files.render().body();
		assertTrue(filesKnowledge.contains("/api/v1/datasets/files/"));
		assertTrue(filesKnowledge.contains("/datasets/files/downloadLatest/"));

		String iotKnowledge = views.html.tools.codingagent.knowledge.iot.render().body();
		assertTrue(iotKnowledge.contains("/api/v1/datasets/iot/"));
		assertTrue(iotKnowledge.contains("/api/v1/datasets/ts/"));
	}
}
