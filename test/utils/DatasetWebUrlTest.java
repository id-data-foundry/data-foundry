package utils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.typesafe.config.ConfigFactory;

import models.Dataset;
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
}
