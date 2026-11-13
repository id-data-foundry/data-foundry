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
}
