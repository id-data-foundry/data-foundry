package views;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

import org.junit.Test;

import models.Dataset;
import models.DatasetType;
import models.Person;
import models.Project;
import play.Application;
import play.inject.guice.GuiceApplicationBuilder;
import play.mvc.Http;
import play.test.Helpers;
import play.test.WithApplication;

public class ProjectsIndexViewTest extends WithApplication {

	@Override
	protected Application provideApplication() {
		return new GuiceApplicationBuilder()
				.configure("db.default.driver", "org.h2.Driver")
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1")
				.configure("play.evolutions.db.default.autoApply", true)
				.build();
	}

	@Test
	public void testProjectIndexActivityBadgesHaveClearTitlesWithoutPorts() {
		Person user = new Person();
		user.setFirstname("Test");
		user.setLastname("User");
		Http.Request request = Helpers.fakeRequest("GET", "/projects").build();

		String html = views.html.projects.index.render(
				user,
				Collections.emptyList(),
				Collections.emptyList(),
				Collections.emptyList(),
				Optional.empty(),
				request).body();

		assertTrue(html.contains("title=\"Text-to-Text\">t2t</at>"));
		assertTrue(html.contains("title=\"Text-to-Image\">t2i</at>"));
		assertTrue(html.contains("title=\"Longform Batch Speech-to-Text\">stt</at>"));
		assertTrue(html.contains("title=\"Real-Time Streaming Speech-to-Text\">stt⚡️</at>"));
		assertTrue(html.contains("title=\"Text-to-Speech\">tts</at>"));

		assertFalse(html.contains(":8092"));
		assertFalse(html.contains(":8093"));

		assertTrue(html.contains("activeUserDetails"));
		assertTrue(html.contains("<ut title=\"${escapeHtml(u.name)}\">${escapeHtml(u.initials)}</ut>"));
		assertFalse(html.contains("id=\"HomepageLinks\""));
		assertFalse(html.contains("Your links"));
		assertFalse(html.contains("homepage-links-info"));
	}

	@Test
	public void testProjectIndexShowsYourLinksCardsWithProjectAndConditionalDatasetName() {
		Person user = new Person();
		user.setFirstname("Test");
		user.setLastname("User");

		Project singleProject = new Project();
		singleProject.setId(101L);
		singleProject.setName("Solo Site Project");
		singleProject.setOwner(user);

		Dataset soloDs = new Dataset();
		soloDs.setId(1001L);
		soloDs.setName("hidden-solo-dataset-name");
		soloDs.setDsType(DatasetType.COMPLETE);
		soloDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "soloToken123");
		soloDs.getConfiguration().put(Dataset.WEB_ACCESS_ENTRY, "custom-home.html");
		singleProject.setDatasets(Collections.singletonList(soloDs));

		Project multiProject = new Project();
		multiProject.setId(102L);
		multiProject.setName("Multi Site Project");
		multiProject.setOwner(user);

		Dataset firstDs = new Dataset();
		firstDs.setId(1002L);
		firstDs.setName("Dashboard View");
		firstDs.setDsType(DatasetType.COMPLETE);
		firstDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "multiTokenOne");

		Dataset secondDs = new Dataset();
		secondDs.setId(1003L);
		secondDs.setName("Survey View");
		secondDs.setDsType(DatasetType.COMPLETE);
		secondDs.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "multiTokenTwo");

		multiProject.setDatasets(Arrays.asList(firstDs, secondDs));

		Http.Request request = Helpers.fakeRequest("GET", "/projects")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String html = views.html.projects.index.render(
				user,
				Arrays.asList(singleProject, multiProject),
				Collections.emptyList(),
				Collections.emptyList(),
				Optional.empty(),
				request).body();

		int linksIdx = html.indexOf("id=\"HomepageLinks\"");
		int projectsIdx = html.indexOf("<!-- projects list -->");
		assertTrue(linksIdx > -1);
		assertTrue(projectsIdx > linksIdx);
		assertTrue(html.contains("Your links"));
		assertTrue(html.contains("homepage-heading-info"));
		assertTrue(html.contains("homepage-links-info"));
		assertTrue(html.contains("title=\"Quick links to web-accessible datasets in active projects"));
		assertTrue(html.contains("update the dataset&#x27;s Web Access settings.")
				|| html.contains("update the dataset's Web Access settings.")
				|| html.contains("update the dataset&#39;s Web Access settings."));

		// Single web-accessible dataset project displays project name only (no dataset name)
		assertTrue(html.contains("Solo Site Project"));
		assertFalse(html.contains("hidden-solo-dataset-name"));

		// Multi web-accessible dataset project displays project name and both dataset names
		assertTrue(html.contains("Multi Site Project"));
		assertTrue(html.contains("Dashboard View"));
		assertTrue(html.contains("Survey View"));

		// Open-in-new-tab and copy buttons use root web access URLs excluding concrete files
		String expectedSoloUrl = utils.DatasetUtils.getWebUrl(soloDs, request);
		String expectedMultiOneUrl = utils.DatasetUtils.getWebUrl(firstDs, request);
		String expectedMultiTwoUrl = utils.DatasetUtils.getWebUrl(secondDs, request);

		assertTrue(expectedSoloUrl.contains("soloToken123"));
		assertTrue(html.contains("href=\"" + expectedSoloUrl + "\" target=\"_blank\" rel=\"noopener noreferrer\""));
		assertTrue(html.contains("data-url=\"" + expectedSoloUrl + "\""));
		assertTrue(html.contains("data-url=\"" + expectedMultiOneUrl + "\""));
		assertTrue(html.contains("data-url=\"" + expectedMultiTwoUrl + "\""));
		assertFalse(html.contains("custom-home.html"));
		assertFalse(html.contains("index.html"));
		assertFalse(html.contains("index.md"));
	}
}
