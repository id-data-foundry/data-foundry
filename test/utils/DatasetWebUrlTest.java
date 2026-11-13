package utils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.typesafe.config.ConfigFactory;

import models.Dataset;
import models.DatasetType;
import models.Project;
import play.test.Helpers;
import utils.conf.ConfigurationUtils;

public class DatasetWebUrlTest {

	@Before
	public void setUp() {
		ConfigurationUtils.setGlobalConfig(null);
	}

	@After
	public void tearDown() {
		ConfigurationUtils.setGlobalConfig(null);
	}

	@Test
	public void testGetWebUrlWithProxyConfigured() {
		HashMap<String, Object> map = new HashMap<>();
		map.put("df.web_proxy", "https://sites.data-foundry.net");
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));

		Dataset ds = new Dataset();
		ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "token123");

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String url = DatasetUtils.getWebUrl(ds, request);
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/token123/", url);
	}

	@Test
	public void testGetWebUrlWithoutProxyConfigured() {
		ConfigurationUtils.setGlobalConfig(ConfigFactory.empty());

		Dataset ds = new Dataset();
		ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "token123");

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String url = DatasetUtils.getWebUrl(ds, request);
		// Should fall back to the internal webToken route without proxy
		assertTrue(url.contains("/web/") && url.contains("token123") && !url.contains("sites.data-foundry.net"));
	}

	@Test
	public void testGetWebUrlEmptyDatasetOrToken() {
		HashMap<String, Object> map = new HashMap<>();
		map.put("df.web_proxy", "https://sites.data-foundry.net");
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test").build();

		assertEquals("", DatasetUtils.getWebUrl(null, request));

		Dataset dsNoToken = new Dataset();
		assertEquals("", DatasetUtils.getWebUrl(dsNoToken, request));
		assertEquals("", DatasetUtils.getWebUrl("", request, "index.html"));
	}

	@Test
	public void testGetWebUrlWithFileNameAndProxy() {
		HashMap<String, Object> map = new HashMap<>();
		map.put("df.web_proxy", "https://sites.data-foundry.net");
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));

		Dataset ds = new Dataset();
		ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "token123");

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String url = DatasetUtils.getWebUrl(ds, request, "index.html");
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/token123/index.html", url);

		String cleanLeadingSlash = DatasetUtils.getWebUrl(ds, request, "/subfile.html");
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/token123/subfile.html", cleanLeadingSlash);
	}

	@Test
	public void testGetWebUrlWithExplicitTokenAndProxy() {
		HashMap<String, Object> map = new HashMap<>();
		map.put("df.web_proxy", "https://sites.data-foundry.net");
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String url = DatasetUtils.getWebUrl("viewerTokenABC", request, "survey.html");
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/viewerTokenABC/survey.html", url);

		String rootUrl = DatasetUtils.getWebUrl("viewerTokenABC", request, "");
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/viewerTokenABC/", rootUrl);
	}

	@Test
	public void testGetWebUrlWithFileNameWithoutProxy() {
		ConfigurationUtils.setGlobalConfig(ConfigFactory.empty());

		Dataset ds = new Dataset();
		ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "token123");

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/test")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String url = DatasetUtils.getWebUrl(ds, request, "index.html");
		assertTrue(url.contains("/web/") && url.contains("token123/index.html") && url.endsWith("?view=tab"));
	}

	@Test
	public void testGetProjectWebLinksSingleAndMultipleDatasets() {
		HashMap<String, Object> map = new HashMap<>();
		map.put("df.web_proxy", "https://sites.data-foundry.net");
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));

		Project singleWebProject = new Project();
		singleWebProject.setId(1L);
		singleWebProject.setName("Single Web Project");

		Dataset singleWebDs = new Dataset();
		singleWebDs.setId(10L);
		singleWebDs.setName("www");
		singleWebDs.setDsType(DatasetType.COMPLETE);
		singleWebDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "tokSingle");
		singleWebDs.getConfiguration().put(Dataset.WEB_ACCESS_ENTRY, "landing.html");

		Dataset nonWebCompleteDs = new Dataset();
		nonWebCompleteDs.setId(11L);
		nonWebCompleteDs.setName("raw-files");
		nonWebCompleteDs.setDsType(DatasetType.COMPLETE);

		Dataset scriptDs = new Dataset();
		scriptDs.setId(12L);
		scriptDs.setName("my-script");
		scriptDs.setDsType(DatasetType.COMPLETE);
		scriptDs.setCollectorType(Dataset.ACTOR);
		scriptDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "tokScript");

		singleWebProject.setDatasets(Arrays.asList(singleWebDs, nonWebCompleteDs, scriptDs));

		Project multiWebProject = new Project();
		multiWebProject.setId(2L);
		multiWebProject.setName("Multi Web Project");

		Dataset webDsOne = new Dataset();
		webDsOne.setId(20L);
		webDsOne.setName("Site Alpha");
		webDsOne.setDsType(DatasetType.COMPLETE);
		webDsOne.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "tokAlpha");

		Dataset webDsTwo = new Dataset();
		webDsTwo.setId(21L);
		webDsTwo.setName("Site Beta");
		webDsTwo.setDsType(DatasetType.COMPLETE);
		webDsTwo.getConfiguration().put(Dataset.PUBLIC_ACCESS_TOKEN, "tokBeta");

		multiWebProject.setDatasets(Arrays.asList(webDsOne, webDsTwo));

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/projects")
				.header("Host", "datafoundry.tue.nl")
				.build();

		List<DatasetUtils.ProjectWebLink> links = DatasetUtils
				.getProjectWebLinks(Arrays.asList(singleWebProject, multiWebProject, singleWebProject), request);

		assertEquals(3, links.size());

		DatasetUtils.ProjectWebLink first = links.get(0);
		assertEquals("Single Web Project", first.projectName());
		assertEquals("www", first.datasetName());
		assertFalse(first.showDatasetName());
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/tokSingle/", first.url());

		DatasetUtils.ProjectWebLink second = links.get(1);
		assertEquals("Multi Web Project", second.projectName());
		assertEquals("Site Alpha", second.datasetName());
		assertTrue(second.showDatasetName());
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/tokAlpha/", second.url());

		DatasetUtils.ProjectWebLink third = links.get(2);
		assertEquals("Multi Web Project", third.projectName());
		assertEquals("Site Beta", third.datasetName());
		assertTrue(third.showDatasetName());
		assertEquals("https://sites.data-foundry.net/datafoundry.tue.nl/tokBeta/", third.url());
	}

	@Test
	public void testGetProjectWebLinksExcludesArchivedFrozenAndDisabled() {
		ConfigurationUtils.setGlobalConfig(ConfigFactory.empty());

		Project archived = new Project();
		archived.setId(3L);
		archived.setName("Archived");
		archived.setArchivedProject(true);
		Dataset archivedDs = new Dataset();
		archivedDs.setId(30L);
		archivedDs.setDsType(DatasetType.COMPLETE);
		archivedDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "tokArchived");
		archived.setDatasets(Collections.singletonList(archivedDs));

		Project frozen = new Project();
		frozen.setId(4L);
		frozen.setName("Frozen");
		frozen.setFrozen(true);
		Dataset frozenDs = new Dataset();
		frozenDs.setId(40L);
		frozenDs.setDsType(DatasetType.COMPLETE);
		frozenDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "tokFrozen");
		frozen.setDatasets(Collections.singletonList(frozenDs));

		Project disabled = new Project();
		disabled.setId(5L);
		disabled.setName("Disabled Web");
		Dataset disabledDs = new Dataset();
		disabledDs.setId(50L);
		disabledDs.setDsType(DatasetType.COMPLETE);
		disabledDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "");
		disabledDs.getConfiguration().put(Dataset.PUBLIC_ACCESS_TOKEN, "tokLegacy");
		disabled.setDatasets(Collections.singletonList(disabledDs));

		play.mvc.Http.Request request = Helpers.fakeRequest("GET", "/projects")
				.header("Host", "datafoundry.tue.nl")
				.build();

		assertTrue(DatasetUtils.getProjectWebLinks(Arrays.asList(archived, frozen, disabled), request).isEmpty());
		assertTrue(DatasetUtils.getProjectWebLinks(null, request).isEmpty());
	}
}
