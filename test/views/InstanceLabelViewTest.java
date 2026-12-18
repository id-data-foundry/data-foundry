package views;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import play.mvc.Http;
import play.test.Helpers;
import play.twirl.api.Html;
import utils.conf.ConfigurationUtils;

public class InstanceLabelViewTest {

	private Config previousConfig;

	@Before
	public void setUp() {
		previousConfig = ConfigurationUtils.getGlobalConfig();
		ConfigurationUtils.setGlobalConfig(null);
	}

	@After
	public void tearDown() {
		ConfigurationUtils.setGlobalConfig(previousConfig);
	}

	private void configure(String instanceName, String organization) {
		Map<String, Object> map = new HashMap<>();
		if (instanceName != null) {
			map.put(ConfigurationUtils.DF_INSTANCE_NAME, instanceName);
		}
		if (organization != null) {
			map.put(ConfigurationUtils.DF_LINKS_ORGANIZATION, organization);
		}
		ConfigurationUtils.setGlobalConfig(ConfigFactory.parseMap(map));
	}

	@Test
	public void testGetInstanceNameResolutionAndFallback() {
		assertEquals("", ConfigurationUtils.getInstanceName());

		configure(null, null);
		assertEquals("", ConfigurationUtils.getInstanceName());

		configure("   ", "TU/e Industrial Design");
		assertEquals("TU/e Industrial Design", ConfigurationUtils.getInstanceName());

		configure("Hospital study Data Foundry", "TU/e Industrial Design");
		assertEquals("Hospital study Data Foundry", ConfigurationUtils.getInstanceName());
	}

	@Test
	public void testLandingLoginAndFooterRenderInstanceNameWhenSet() {
		configure("Hospital study Data Foundry", "TU/e Industrial Design");
		Http.Request request = Helpers.fakeRequest("GET", "/").build();

		String indexHtml = views.html.home.index.render("TU/e Industrial Design", request).body();
		String loginHtml = views.html.home.login.render(false, false, false, "", "csrf").body();
		String ssoLoginHtml = views.html.home.login.render(true, true, false, "", "csrf").body();
		String footerHtml = views.html.elements.footer.render().body();
		String participatingHtml = views.html.participating.render("Study", "tok", "en", Html.apply("")).body();
		String formHtml = views.html.form.render("Survey", Html.apply("")).body();

		String indexMainHtml = indexHtml.split("<footer")[0];
		String loginCardHtml = loginHtml.split("<footer")[0];
		String ssoLoginCardHtml = ssoLoginHtml.split("<footer")[0];

		assertFalse(indexMainHtml.contains("Hospital study Data Foundry"));
		assertTrue(indexHtml.contains("<span>Node: Hospital study Data Foundry</span>"));
		assertTrue(loginCardHtml.contains("<span class=\"grey-text\" style=\"font-size: 0.9rem;\">Hospital study Data Foundry</span>"));
		assertFalse(loginCardHtml.contains("Node:"));
		assertTrue(ssoLoginCardHtml.contains("<div class=\"right-align grey-text\" style=\"font-size: 0.9rem; margin-top: 1.5rem;\">Hospital study Data Foundry</div>"));
		assertFalse(ssoLoginCardHtml.contains("Node:"));
		assertTrue(footerHtml.contains("<span>Node: Hospital study Data Foundry</span>"));
		assertTrue(participatingHtml.contains("<span>Node: Hospital study Data Foundry</span>"));
		assertFalse(formHtml.contains("Hospital study Data Foundry"));
	}

	@Test
	public void testLandingLoginAndFooterFallbackToOrganizationAndHideWhenUnset() {
		configure("", "ID Eindhoven");
		Http.Request request = Helpers.fakeRequest("GET", "/").build();

		assertTrue(views.html.home.index.render("ID Eindhoven", request).body().contains("<span>Node: ID Eindhoven</span>"));
		assertTrue(views.html.home.login.render(false, false, false, "", "csrf").body().contains("ID Eindhoven"));
		assertTrue(views.html.home.login.render(true, false, false, "", "csrf").body().contains("ID Eindhoven"));
		assertTrue(views.html.elements.footer.render().body().contains("<span>Node: ID Eindhoven</span>"));

		configure("", "");
		String indexUnset = views.html.home.index.render("", request).body();
		String loginUnset = views.html.home.login.render(false, false, false, "", "csrf").body();
		String ssoLoginUnset = views.html.home.login.render(true, false, false, "", "csrf").body();
		String footerUnset = views.html.elements.footer.render().body();

		assertFalse(indexUnset.contains("Node:"));
		assertFalse(loginUnset.contains("<span class=\"grey-text\""));
		assertFalse(ssoLoginUnset.contains("<div class=\"right-align grey-text\""));
		assertFalse(footerUnset.contains("Node:"));
	}
}
