package models;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Test;

public class ProjectDatasetUIStringTest {

	@Test
	public void testGetAllDatasetUIStringSetIncludesChatbotAndSortsScriptBotLast() {
		Dataset chatbotDataset = new Dataset();
		chatbotDataset.setDsType(DatasetType.COMPLETE);
		chatbotDataset.setCollectorType(Dataset.CHATBOT);

		Dataset scriptDataset = new Dataset();
		scriptDataset.setDsType(DatasetType.COMPLETE);
		scriptDataset.setCollectorType(Dataset.ACTOR);

		Dataset completeDataset = new Dataset();
		completeDataset.setDsType(DatasetType.COMPLETE);

		Dataset mediaDataset = new Dataset();
		mediaDataset.setDsType(DatasetType.MEDIA);

		Project project = new Project();
		// Put chatbot and script first in the list to verify sorting moves them to the end
		project.setDatasets(Arrays.asList(chatbotDataset, scriptDataset, completeDataset, mediaDataset));

		Map<String, String> result = project.getAllDatasetUIStringSet();
		assertEquals(4, result.size());
		assertEquals("deep-orange lighten-3", result.get("BOT"));
		assertEquals("orange lighten-3", result.get("SCRIPT"));

		List<String> keys = new ArrayList<>(result.keySet());
		assertEquals(
				Arrays.asList(DatasetType.COMPLETE.toUIString(), DatasetType.MEDIA.toUIString(), "SCRIPT", "BOT"),
				keys);
	}
}
