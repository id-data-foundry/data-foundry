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
}
