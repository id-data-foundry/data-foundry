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
				.configure("db.default.url", "jdbc:h2:mem:play;DB_CLOSE_DELAY=-1;MODE=MySQL;NON_KEYWORDS=END")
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
		int projectsIdx = html.indexOf("id=\"HomepageProjects\"");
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

		// Project name and dataset name link directly to each linked dataset page
		String soloDatasetHref = controllers.routes.DatasetsController.view(soloDs.getId()).url();
		String firstDatasetHref = controllers.routes.DatasetsController.view(firstDs.getId()).url();
		String secondDatasetHref = controllers.routes.DatasetsController.view(secondDs.getId()).url();
		assertTrue(html.contains("class=\"weblink-dataset-link black-text\" href=\"" + soloDatasetHref + "\""));
		assertTrue(html.contains("class=\"weblink-dataset-link black-text\" href=\"" + firstDatasetHref + "\""));
		assertTrue(html.contains("class=\"weblink-dataset-link black-text\" href=\"" + secondDatasetHref + "\""));

		int soloLinkStart = html.indexOf("href=\"" + soloDatasetHref + "\"");
		int soloLinkEnd = html.indexOf("</a>", soloLinkStart);
		assertTrue(soloLinkStart > -1 && soloLinkEnd > soloLinkStart);
		assertTrue(html.substring(soloLinkStart, soloLinkEnd).contains("Solo Site Project"));

		int firstLinkStart = html.indexOf("href=\"" + firstDatasetHref + "\"");
		int firstLinkEnd = html.indexOf("</a>", firstLinkStart);
		assertTrue(firstLinkStart > -1 && firstLinkEnd > firstLinkStart);
		String firstLinkHtml = html.substring(firstLinkStart, firstLinkEnd);
		assertTrue(firstLinkHtml.contains("Multi Site Project"));
		assertTrue(firstLinkHtml.contains("Dashboard View"));

		int secondLinkStart = html.indexOf("href=\"" + secondDatasetHref + "\"");
		int secondLinkEnd = html.indexOf("</a>", secondLinkStart);
		assertTrue(secondLinkStart > -1 && secondLinkEnd > secondLinkStart);
		String secondLinkHtml = html.substring(secondLinkStart, secondLinkEnd);
		assertTrue(secondLinkHtml.contains("Multi Site Project"));
		assertTrue(secondLinkHtml.contains("Survey View"));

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

	@Test
	public void testProjectIndexLimitsInitialProjectsToNineAndShowsArchiveOnDemand() {
		Person user = new Person();
		user.setFirstname("Test");
		user.setLastname("User");

		java.util.List<Project> elevenProjects = new java.util.ArrayList<>();
		for (int i = 1; i <= 11; i++) {
			Project project = new Project();
			project.setId((long) (200 + i));
			project.setName(String.format("Project %02d", i));
			project.setOwner(user);
			if (i == 11) {
				Dataset ds = new Dataset();
				ds.setId(2011L);
				ds.setName("Overflow Site");
				ds.setDsType(DatasetType.COMPLETE);
				ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, "overflowToken11");
				project.setDatasets(Collections.singletonList(ds));
			}
			elevenProjects.add(project);
		}

		Project archivedOne = new Project();
		archivedOne.setId(301L);
		archivedOne.setName("Archived Alpha");
		archivedOne.setArchivedProject(true);
		archivedOne.setOwner(user);

		Project archivedTwo = new Project();
		archivedTwo.setId(302L);
		archivedTwo.setName("Archived Beta");
		archivedTwo.setArchivedProject(true);
		archivedTwo.setOwner(user);

		Http.Request request = Helpers.fakeRequest("GET", "/projects")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String html = views.html.projects.index.render(
				user,
				elevenProjects,
				Collections.emptyList(),
				Arrays.asList(archivedOne, archivedTwo),
				Optional.empty(),
				request).body();

		assertTrue(html.contains("Your projects and collaborations"));
		assertTrue(html.contains("Your archive"));
		assertFalse(html.contains("Archived projects"));

		// First 9 appear in preserved sort order ahead of the remaining projects
		assertTrue(html.indexOf("id=\"project_201\"") < html.indexOf("id=\"project_209\""));
		assertTrue(html.indexOf("id=\"project_209\"") < html.indexOf("id=\"project_210\""));
		assertTrue(html.indexOf("id=\"project_210\"") < html.indexOf("id=\"project_211\""));

		// Show-all controls start collapsed (no .show-all class)
		assertTrue(html.contains("<div class=\"row\" id=\"HomepageProjects\">"));
		assertTrue(html.contains("id=\"showAllProjectsBtn\""));
		assertTrue(html.contains("Show all (11)"));

		assertTrue(html.contains("<div class=\"row\" id=\"HomepageArchive\">"));
		assertTrue(html.contains("homepage-archive-info"));
		assertTrue(html.contains("Projects appear here in two ways:"));
		assertTrue(html.contains("24 months after a project"));
		assertTrue(html.contains("id=\"showAllArchiveBtn\""));
		assertTrue(html.contains("Show all (2)"));
		assertTrue(html.contains("id=\"project_301\""));
		assertTrue(html.contains("id=\"project_302\""));

		// "Your links" still includes web-accessible datasets from project #11
		assertTrue(html.contains("overflowToken11"));

		// When <= 9 projects and no archived projects, toggle controls are omitted
		String compactHtml = views.html.projects.index.render(
				user,
				elevenProjects.subList(0, 9),
				Collections.emptyList(),
				Collections.emptyList(),
				Optional.empty(),
				request).body();
		assertTrue(compactHtml.contains("Your projects and collaborations"));
		assertFalse(compactHtml.contains("id=\"showAllProjectsBtn\""));
		assertFalse(compactHtml.contains("id=\"showAllLinksBtn\""));
		assertFalse(compactHtml.contains("id=\"HomepageArchive\""));
		assertFalse(compactHtml.contains("homepage-archive-info"));
	}

	@Test
	public void testProjectIndexLimitsInitialLinksToNineWithShowAllToggle() {
		Person user = new Person();
		user.setFirstname("Test");
		user.setLastname("User");

		Project multiLinkProject = new Project();
		multiLinkProject.setId(401L);
		multiLinkProject.setName("Link Rich Project");
		multiLinkProject.setOwner(user);

		java.util.List<Dataset> elevenDatasets = new java.util.ArrayList<>();
		for (int i = 1; i <= 11; i++) {
			Dataset ds = new Dataset();
			ds.setId((long) (4000 + i));
			ds.setName(String.format("Link Dataset %02d", i));
			ds.setDsType(DatasetType.COMPLETE);
			ds.getConfiguration().put(Dataset.WEB_ACCESS_TOKEN, String.format("linkToken%02d", i));
			elevenDatasets.add(ds);
		}
		multiLinkProject.setDatasets(elevenDatasets);

		Http.Request request = Helpers.fakeRequest("GET", "/projects")
				.header("Host", "datafoundry.tue.nl")
				.build();

		String html = views.html.projects.index.render(
				user,
				Collections.singletonList(multiLinkProject),
				Collections.emptyList(),
				Collections.emptyList(),
				Optional.empty(),
				request).body();

		assertTrue(html.contains("<div class=\"row\" id=\"HomepageLinks\">"));
		assertTrue(html.contains("class=\"col s12 m6 xl4 weblink-item\""));
		assertTrue(html.contains("id=\"showAllLinksBtn\""));
		assertTrue(html.contains("Show all (11)"));
		assertTrue(html.contains("toggleHomepageSection('HomepageLinks', this, 'Show all (11)', 'Show fewer')"));
		assertTrue(html.contains("function toggleHomepageSection("));
		assertFalse(html.contains("id=\"showAllProjectsBtn\""));

		// Verify 9 links does not render the links toggle button
		multiLinkProject.setDatasets(elevenDatasets.subList(0, 9));
		String nineLinksHtml = views.html.projects.index.render(
				user,
				Collections.singletonList(multiLinkProject),
				Collections.emptyList(),
				Collections.emptyList(),
				Optional.empty(),
				request).body();
		assertTrue(nineLinksHtml.contains("<div class=\"row\" id=\"HomepageLinks\">"));
		assertFalse(nineLinksHtml.contains("id=\"showAllLinksBtn\""));
		assertFalse(nineLinksHtml.contains("function toggleHomepageSection("));
	}
}
