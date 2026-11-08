package services.api.ai;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import services.api.ai.AiLaneLimiter.Permit;

public class AiLaneLimiterTest {

	@Test
	public void testImmediateAcquisitionWhenSlotsAvailable() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.llm.concurrency", 2);
		configMap.put("df.ai.lanes.llm.queue", 5);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		CompletableFuture<Permit> p1Future = limiter.acquire(AiLane.LLM).toCompletableFuture();
		assertTrue(p1Future.isDone());
		Permit p1 = p1Future.get(100, TimeUnit.MILLISECONDS);
		assertNotNull(p1);

		JsonNode stats = limiter.snapshot();
		assertEquals(1, stats.path("llm").path("inFlight").asInt());
		assertEquals(0, stats.path("llm").path("queued").asInt());

		p1.close();

		stats = limiter.snapshot();
		assertEquals(0, stats.path("llm").path("inFlight").asInt());
	}

	@Test
	public void testQueueingAndPermitRecycling() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.tts.concurrency", 1);
		configMap.put("df.ai.lanes.tts.queue", 2);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// First acquire takes the single concurrency slot
		Permit p1 = limiter.acquire(AiLane.TTS).toCompletableFuture().get(100, TimeUnit.MILLISECONDS);
		assertNotNull(p1);

		// Second acquire enters the queue
		CompletableFuture<Permit> p2Future = limiter.acquire(AiLane.TTS).toCompletableFuture();
		assertFalse(p2Future.isDone());

		JsonNode stats = limiter.snapshot();
		assertEquals(1, stats.path("tts").path("inFlight").asInt());
		assertEquals(1, stats.path("tts").path("queued").asInt());

		// Releasing p1 transfers permit to queued p2
		p1.close();

		Permit p2 = p2Future.get(500, TimeUnit.MILLISECONDS);
		assertNotNull(p2);

		stats = limiter.snapshot();
		assertEquals(1, stats.path("tts").path("inFlight").asInt());
		assertEquals(0, stats.path("tts").path("queued").asInt());

		p2.close();
		stats = limiter.snapshot();
		assertEquals(0, stats.path("tts").path("inFlight").asInt());
	}

	@Test
	public void testLaneFullRejectionWhenQueueExceeded() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.image.concurrency", 1);
		configMap.put("df.ai.lanes.image.queue", 1);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// Slot 1: Active in-flight
		Permit p1 = limiter.acquire(AiLane.IMAGE).toCompletableFuture().get(100, TimeUnit.MILLISECONDS);

		// Slot 2: Queue size 1 (reaches queue = 1)
		CompletableFuture<Permit> p2Future = limiter.acquire(AiLane.IMAGE).toCompletableFuture();
		assertFalse(p2Future.isDone());

		// Slot 3: Exceeds queue -> must immediately fail with LaneFull
		CompletableFuture<Permit> p3Future = limiter.acquire(AiLane.IMAGE).toCompletableFuture();
		assertTrue(p3Future.isCompletedExceptionally());

		try {
			p3Future.get();
			fail("Expected ExecutionException wrapping LaneFull");
		} catch (ExecutionException ee) {
			assertTrue(ee.getCause() instanceof AiLaneLimiter.LaneFull);
			AiLaneLimiter.LaneFull laneFull = (AiLaneLimiter.LaneFull) ee.getCause();
			assertEquals(AiLane.IMAGE, laneFull.lane);
		}

		// Clean up
		p1.close();
		Permit p2 = p2Future.get(500, TimeUnit.MILLISECONDS);
		p2.close();
	}

	@Test
	public void testIndependentLanesDoNotBlockEachOther() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.stt.concurrency", 1);
		configMap.put("df.ai.lanes.stt.queue", 0);
		configMap.put("df.ai.lanes.llm.concurrency", 2);
		configMap.put("df.ai.lanes.llm.queue", 5);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// Exhaust STT
		Permit sttPermit = limiter.acquire(AiLane.STT).toCompletableFuture().get(100, TimeUnit.MILLISECONDS);

		// STT is full and rejects further acquires
		assertTrue(limiter.acquire(AiLane.STT).toCompletableFuture().isCompletedExceptionally());

		// LLM lane is completely unaffected
		CompletableFuture<Permit> llmFuture = limiter.acquire(AiLane.LLM).toCompletableFuture();
		assertTrue(llmFuture.isDone());
		Permit llmPermit = llmFuture.get(100, TimeUnit.MILLISECONDS);
		assertNotNull(llmPermit);

		sttPermit.close();
		llmPermit.close();
	}

	@Test
	public void testSingleThreadedLanesDefaultConcurrency() {
		// Verify enum defaults
		assertEquals(1, AiLane.STT.concurrency());
		assertEquals(1, AiLane.TTS.concurrency());
		assertEquals(1, AiLane.IMAGE.concurrency());
		assertEquals(1, AiLane.EMBEDDING.concurrency());
		assertEquals(16, AiLane.LLM.concurrency());
		assertEquals(0, AiLane.MODELS.concurrency());

		// Verify limiter initialized from default config respects single-threaded limits
		AiLaneLimiter limiter = new AiLaneLimiter(ConfigFactory.empty());
		assertEquals(1, limiter.limit(AiLane.STT));
		assertEquals(1, limiter.limit(AiLane.TTS));
		assertEquals(1, limiter.limit(AiLane.IMAGE));
		assertEquals(1, limiter.limit(AiLane.EMBEDDING));
		assertEquals(16, limiter.limit(AiLane.LLM));
		assertEquals(0, limiter.limit(AiLane.MODELS));
	}

	@Test
	public void testStrictSequentialExecutionUnderSingleConcurrency() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.stt.concurrency", 1);
		configMap.put("df.ai.lanes.stt.queue", 4);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// 3 requests arrive concurrently
		CompletableFuture<Permit> r1Future = limiter.acquire(AiLane.STT).toCompletableFuture();
		CompletableFuture<Permit> r2Future = limiter.acquire(AiLane.STT).toCompletableFuture();
		CompletableFuture<Permit> r3Future = limiter.acquire(AiLane.STT).toCompletableFuture();

		// R1 runs immediately
		assertTrue("R1 must acquire permit immediately", r1Future.isDone());
		assertFalse("R2 must wait in queue", r2Future.isDone());
		assertFalse("R3 must wait in queue", r3Future.isDone());

		JsonNode stats1 = limiter.snapshot();
		assertEquals(1, stats1.path("stt").path("inFlight").asInt());
		assertEquals(2, stats1.path("stt").path("queued").asInt());

		// R1 finishes work
		Permit p1 = r1Future.get();
		p1.close();

		// Now R2 gets the permit, R3 still waits
		assertTrue("R2 must acquire permit once R1 releases", r2Future.isDone());
		assertFalse("R3 must still wait in queue", r3Future.isDone());

		JsonNode stats2 = limiter.snapshot();
		assertEquals(1, stats2.path("stt").path("inFlight").asInt());
		assertEquals(1, stats2.path("stt").path("queued").asInt());

		// R2 finishes work
		Permit p2 = r2Future.get();
		p2.close();

		// Now R3 gets the permit
		assertTrue("R3 must acquire permit once R2 releases", r3Future.isDone());

		JsonNode stats3 = limiter.snapshot();
		assertEquals(1, stats3.path("stt").path("inFlight").asInt());
		assertEquals(0, stats3.path("stt").path("queued").asInt());

		// R3 finishes work
		Permit p3 = r3Future.get();
		p3.close();

		JsonNode statsFinal = limiter.snapshot();
		assertEquals(0, statsFinal.path("stt").path("inFlight").asInt());
		assertEquals(0, statsFinal.path("stt").path("queued").asInt());
	}

	@Test
	public void testImageLaneMappingAndLimiting() throws Exception {
		assertEquals(AiLane.IMAGE, AiLane.of(services.api.ApiServiceConstants.REQUEST_TASK_IMAGE_GENERATION));
		assertEquals(AiLane.IMAGE, AiLane.of(services.api.ApiServiceConstants.REQUEST_TASK_IMAGE_EDIT));
		assertEquals(AiLane.IMAGE, AiLane.of(services.api.ApiServiceConstants.REQUEST_TASK_IMAGE_VARIATION));

		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.image.concurrency", 1);
		configMap.put("df.ai.lanes.image.queue", 2);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// First acquire takes single image slot
		Permit p1 = limiter.acquire(AiLane.IMAGE).toCompletableFuture().get(100, TimeUnit.MILLISECONDS);
		assertNotNull(p1);

		// Second acquire (e.g. image edit) must queue behind first
		CompletableFuture<Permit> p2Future = limiter.acquire(AiLane.IMAGE).toCompletableFuture();
		assertFalse(p2Future.isDone());

		JsonNode stats = limiter.snapshot();
		assertEquals(1, stats.path("image").path("inFlight").asInt());
		assertEquals(1, stats.path("image").path("queued").asInt());

		p1.close();

		Permit p2 = p2Future.get(500, TimeUnit.MILLISECONDS);
		assertNotNull(p2);
		p2.close();

		stats = limiter.snapshot();
		assertEquals(0, stats.path("image").path("inFlight").asInt());
		assertEquals(0, stats.path("image").path("queued").asInt());
	}

	@Test
	public void testPerUserConcurrencyLimit() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.image.concurrency", 1);
		configMap.put("df.ai.lanes.image.queue", 10);
		configMap.put("df.ai.lanes.image.max_per_user", 2);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);
		assertEquals(2, limiter.maxPerUser(AiLane.IMAGE));

		// User A request 1 -> acquires immediate in-flight permit
		Permit pA1 = limiter.acquire(AiLane.IMAGE, "userA").toCompletableFuture().get(100, TimeUnit.MILLISECONDS);
		assertNotNull(pA1);
		assertEquals(1, limiter.activeForUser(AiLane.IMAGE, "userA"));

		// User A request 2 -> queued (hits queue, active becomes 2)
		CompletableFuture<Permit> pA2Future = limiter.acquire(AiLane.IMAGE, "userA").toCompletableFuture();
		assertFalse(pA2Future.isDone());
		assertEquals(2, limiter.activeForUser(AiLane.IMAGE, "userA"));

		// User A request 3 -> exceeds max_per_user (2) -> immediately rejected with LaneFull
		CompletableFuture<Permit> pA3Future = limiter.acquire(AiLane.IMAGE, "userA").toCompletableFuture();
		assertTrue(pA3Future.isCompletedExceptionally());
		assertEquals(1, limiter.rejected(AiLane.IMAGE));

		// Meanwhile, User B request 1 -> allowed into queue (not blocked by User A)
		CompletableFuture<Permit> pB1Future = limiter.acquire(AiLane.IMAGE, "userB").toCompletableFuture();
		assertFalse(pB1Future.isDone());
		assertEquals(1, limiter.activeForUser(AiLane.IMAGE, "userB"));
		assertEquals(2, limiter.queued(AiLane.IMAGE));

		// Releasing User A's first permit grants permit to User A's queued request
		pA1.close();
		Permit pA2 = pA2Future.get(500, TimeUnit.MILLISECONDS);
		assertNotNull(pA2);
		// User A now has 1 active request left
		assertEquals(1, limiter.activeForUser(AiLane.IMAGE, "userA"));

		pA2.close();
		// Once pA2 is closed, User B gets the slot
		Permit pB1 = pB1Future.get(500, TimeUnit.MILLISECONDS);
		assertNotNull(pB1);
		pB1.close();

		assertEquals(0, limiter.activeForUser(AiLane.IMAGE, "userA"));
		assertEquals(0, limiter.activeForUser(AiLane.IMAGE, "userB"));
		assertEquals(0, limiter.inFlight(AiLane.IMAGE));
		assertEquals(0, limiter.queued(AiLane.IMAGE));
	}

	@Test
	public void testPerUserQuotaReleasedOnCancellation() throws Exception {
		Map<String, Object> configMap = new HashMap<>();
		configMap.put("df.ai.lanes.image.concurrency", 1);
		configMap.put("df.ai.lanes.image.queue", 5);
		configMap.put("df.ai.lanes.image.max_per_user", 2);
		Config config = ConfigFactory.parseMap(configMap).withFallback(ConfigFactory.load());

		AiLaneLimiter limiter = new AiLaneLimiter(config);

		// User A takes the in-flight slot
		Permit p1 = limiter.acquire(AiLane.IMAGE, "userA").toCompletableFuture().get(100, TimeUnit.MILLISECONDS);
		assertEquals(1, limiter.activeForUser(AiLane.IMAGE, "userA"));

		// User A queues a 2nd request
		CompletableFuture<Permit> p2Future = limiter.acquire(AiLane.IMAGE, "userA").toCompletableFuture();
		assertEquals(2, limiter.activeForUser(AiLane.IMAGE, "userA"));
		assertEquals(1, limiter.queued(AiLane.IMAGE));

		// Cancel p2Future (simulating client timeout / abort while in queue)
		p2Future.cancel(true);
		assertTrue(p2Future.isCancelled());

		// Quota should be decremented back to 1 and removed from queue
		assertEquals(1, limiter.activeForUser(AiLane.IMAGE, "userA"));
		assertEquals(0, limiter.queued(AiLane.IMAGE));

		p1.close();
		assertEquals(0, limiter.activeForUser(AiLane.IMAGE, "userA"));
	}
}
