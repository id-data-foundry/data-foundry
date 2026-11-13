package services.maintenance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Collection;
import java.util.List;

import org.apache.pekko.actor.ActorSystem;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import services.maintenance.RealTimeNotificationService.ActiveUser;

public class RealTimeNotificationServiceTest {

	private ActorSystem actorSystem;
	private RealTimeNotificationService service;

	@Before
	public void setUp() {
		actorSystem = ActorSystem.create("RealTimeNotificationServiceTest");
		service = new RealTimeNotificationService(actorSystem, actorSystem.dispatcher());
	}

	@After
	public void tearDown() {
		if (actorSystem != null) {
			actorSystem.terminate();
		}
	}

	@Test
	public void testNotifyUserWithClearName() {
		service.notifyUser("MF", "Mathias Funk");

		assertTrue(service.activeUsers().contains("MF"));
		Collection<ActiveUser> details = service.activeUserDetails();
		assertEquals(1, details.size());
		ActiveUser user = details.iterator().next();
		assertEquals("MF", user.initials());
		assertEquals("Mathias Funk", user.name());
	}

	@Test
	public void testNotifyUserLegacySingleArgumentBackwardsCompatibility() {
		service.notifyUser("AB");

		assertTrue(service.activeUsers().contains("AB"));
		Collection<ActiveUser> details = service.activeUserDetails();
		assertEquals(1, details.size());
		ActiveUser user = details.iterator().next();
		assertEquals("AB", user.initials());
		assertEquals("AB", user.name());
	}

	@Test
	public void testNotifyUsersSharingInitialsArePreserved() {
		service.notifyUser("JD", "John Doe");
		service.notifyUser("JD", "Jane Doe");

		List<ActiveUser> details = List.copyOf(service.activeUserDetails());
		assertEquals(2, details.size());
		assertEquals(new ActiveUser("JD", "Jane Doe"), details.get(0));
		assertEquals(new ActiveUser("JD", "John Doe"), details.get(1));
	}

	@Test
	public void testNotifyUserIgnoresBlankInitials() {
		service.notifyUser(null, "Nobody");
		service.notifyUser("", "Nobody");

		assertTrue(service.activeUsers().isEmpty());
		assertTrue(service.activeUserDetails().isEmpty());
	}
}
