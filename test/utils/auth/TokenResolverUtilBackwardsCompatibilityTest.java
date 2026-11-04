package utils.auth;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;

import org.apache.commons.codec.binary.Base32;
import org.junit.Before;
import org.junit.Test;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

import utils.conf.ConfigurationUtils;

public class TokenResolverUtilBackwardsCompatibilityTest {

	private static final String MASTER_SECRET = "production-master-secret-key-98765";
	private TokenResolverUtil tokenResolverUtil;

	private String userKey;
	private String participationKey;
	private String reviewerKey;
	private String collaboratorKey;
	private String subscriberKey;
	private String datasetKey;
	private String emailResetKey;

	@Before
	public void setUp() {
		Map<String, Object> map = new HashMap<>();
		map.put(ConfigurationUtils.DF_KEYS_PROJECT_TOKEN, MASTER_SECRET);
		map.put(ConfigurationUtils.DF_KEYS_REGISTRATION_ACCESS, Collections.singletonList("test-reg-key"));
		Config config = ConfigFactory.parseMap(map);
		tokenResolverUtil = new TokenResolverUtil(config);

		userKey = MASTER_SECRET + "_user";
		participationKey = MASTER_SECRET + "_participation";
		reviewerKey = MASTER_SECRET + "_reviewer";
		collaboratorKey = MASTER_SECRET + "_collaborator";
		subscriberKey = MASTER_SECRET + "_subscriber";
		datasetKey = MASTER_SECRET + "_dataset";
		emailResetKey = MASTER_SECRET + "_email";
	}

	/**
	 * Helper that generates a legacy token exactly as DataFoundry did prior to commit b7ea8e0.
	 * (AES-ECB with Base64 key derivation, no v2: prefix).
	 */
	private String generateLegacyToken(String payload, String secretKey) throws Exception {
		byte[] keyVal = Base64.getEncoder().encode(secretKey.getBytes(StandardCharsets.UTF_8));
		Key key = new SecretKeySpec(Arrays.copyOf(keyVal, 16), "AES");
		Cipher c = Cipher.getInstance("AES");
		c.init(Cipher.ENCRYPT_MODE, key);
		byte[] enc = c.doFinal(payload.getBytes(StandardCharsets.UTF_8));
		return Base64.getEncoder().encodeToString(enc);
	}

	@Test
	public void testLegacyParticipationTokenResolution() throws Exception {
		long projectId = 42L;
		long participantId = 777L;
		String payload = projectId + ":" + participantId + ":12345678";

		// Legacy token with outer Base64 URL encoding
		String legacyEncrypted = generateLegacyToken(payload, participationKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		// Must not have v2: prefix
		assertTrue(!legacyEncrypted.startsWith("v2:"));

		// Verify resolution via TokenResolverUtil
		Long resolvedProjectId = tokenResolverUtil.getProjectIdFromParticipationToken(legacyToken);
		Long resolvedParticipantId = tokenResolverUtil.getParticipantIdFromParticipationToken(legacyToken);

		assertEquals(Long.valueOf(projectId), resolvedProjectId);
		assertEquals(Long.valueOf(participantId), resolvedParticipantId);
	}

	@Test
	public void testLegacyBase32TelegramParticipationTokenResolution() throws Exception {
		long projectId = 88L;
		long participantId = 999L;
		String payload = projectId + ":" + participantId + ":87654321";

		// Legacy Base32 token as used in Telegram bot
		String legacyEncrypted = generateLegacyToken(payload, participationKey);
		String legacyBase32Token = tokenResolverUtil.base32Encode(legacyEncrypted).toLowerCase();

		Long resolvedProjectId = tokenResolverUtil.getProjectIdFromBase32ParticipationToken(legacyBase32Token);
		assertEquals(Long.valueOf(projectId), resolvedProjectId);
	}

	@Test
	public void testLegacyDatasetTokenResolution() throws Exception {
		long datasetId = 555L;
		String payload = datasetId + ":-:98765432";

		String legacyEncrypted = generateLegacyToken(payload, datasetKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		Long resolvedDatasetId = tokenResolverUtil.getDatasetIdFromToken(legacyToken);
		assertEquals(Long.valueOf(datasetId), resolvedDatasetId);
	}

	@Test
	public void testLegacyUserAccessTokenResolution() throws Exception {
		long userId = 1024L;
		long futureTimeout = System.currentTimeMillis() + 10000000L;
		String payload = userId + ":" + futureTimeout + ":11223344";

		String legacyEncrypted = generateLegacyToken(payload, userKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		Long resolvedUserId = tokenResolverUtil.retrieveUserIdFromUserAccessToken(legacyToken);
		Long resolvedTimeout = tokenResolverUtil.retrieveTimeoutFromUserAccessToken(legacyToken);

		assertEquals(Long.valueOf(userId), resolvedUserId);
		assertEquals(Long.valueOf(futureTimeout), resolvedTimeout);
	}

	@Test
	public void testLegacyCollaborationTokenResolution() throws Exception {
		long projectId = 12L;
		String email = "researcher@tue.nl";
		String payload = projectId + ":" + email + ":55443322";

		String legacyEncrypted = generateLegacyToken(payload, collaboratorKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		Long resolvedProjectId = tokenResolverUtil.getProjectIdFromCollaborationToken(legacyToken);
		String resolvedEmail = tokenResolverUtil.getCollaboratorEmailFromCollaborationToken(legacyToken);

		assertEquals(Long.valueOf(projectId), resolvedProjectId);
		assertEquals(email, resolvedEmail);
	}

	@Test
	public void testLegacySubscriptionTokenResolution() throws Exception {
		long projectId = 34L;
		long subscriberId = 890L;
		String payload = projectId + ":" + subscriberId + ":66778899";

		String legacyEncrypted = generateLegacyToken(payload, subscriberKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		Long resolvedProjectId = tokenResolverUtil.getProjectIdFromSubscriptionToken(legacyToken);
		Long resolvedSubscriberId = tokenResolverUtil.getSubscriberIdFromSubscriptionToken(legacyToken);

		assertEquals(Long.valueOf(projectId), resolvedProjectId);
		assertEquals(Long.valueOf(subscriberId), resolvedSubscriberId);
	}

	@Test
	public void testLegacyReviewerTokenResolution() throws Exception {
		long projectId = 99L;
		long reviewerId = 321L;
		String payload = projectId + ":" + reviewerId + ":99887766";

		String legacyEncrypted = generateLegacyToken(payload, reviewerKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		Long resolvedProjectId = tokenResolverUtil.getProjectIdFromReviewToken(legacyToken);
		Long resolvedReviewerId = tokenResolverUtil.getReviewerIdFromReviewToken(legacyToken);

		assertEquals(Long.valueOf(projectId), resolvedProjectId);
		assertEquals(Long.valueOf(reviewerId), resolvedReviewerId);
	}

	@Test
	public void testLegacyEmailResetTokenResolution() throws Exception {
		String username = "student@tue.nl";
		String legacyEncrypted = generateLegacyToken(username, emailResetKey);
		String legacyToken = tokenResolverUtil.base64Encode(legacyEncrypted);

		String resolvedUsername = tokenResolverUtil.retrieveUsernameFromEmailResetToken(legacyToken);
		assertEquals(username, resolvedUsername);
	}

	@Test
	public void testEmailResetTokenExpiration() {
		String username = "student@tue.nl";
		String freshToken = tokenResolverUtil.createEmailResetToken(username);
		assertEquals(username, tokenResolverUtil.retrieveUsernameFromEmailResetToken(freshToken));

		// Craft an expired token: username:expiredTimestamp:nonce
		long pastTime = System.currentTimeMillis() - 10000L;
		String expiredPayload = username + ":" + pastTime + ":" + java.util.UUID.randomUUID();
		String expiredEncrypted = SymEncryption.encryptToken(expiredPayload, emailResetKey);
		String expiredToken = tokenResolverUtil.base64Encode(expiredEncrypted);

		org.junit.Assert.assertNull("Expired reset token must resolve to null",
				tokenResolverUtil.retrieveUsernameFromEmailResetToken(expiredToken));
	}

	@Test
	public void testV2TokensInteroperability() {
		// Verify that newly generated v2 tokens resolve identically alongside legacy tokens
		long projectId = 100L;
		long participantId = 200L;
		String v2ParticipationToken = tokenResolverUtil.getParticipationToken(projectId, participantId);
		assertNotNull(v2ParticipationToken);

		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromParticipationToken(v2ParticipationToken));
		assertEquals(Long.valueOf(participantId), tokenResolverUtil.getParticipantIdFromParticipationToken(v2ParticipationToken));

		long datasetId = 300L;
		String v2DatasetToken = tokenResolverUtil.getDatasetToken(datasetId);
		assertEquals(Long.valueOf(datasetId), tokenResolverUtil.getDatasetIdFromToken(v2DatasetToken));

		long userId = 400L;
		long timeout = System.currentTimeMillis() + 5000000L;
		String v2UserToken = tokenResolverUtil.createUserAccessToken(userId, timeout);
		assertEquals(Long.valueOf(userId), tokenResolverUtil.retrieveUserIdFromUserAccessToken(v2UserToken));
		assertEquals(Long.valueOf(timeout), tokenResolverUtil.retrieveTimeoutFromUserAccessToken(v2UserToken));
	}

	@Test
	public void testNewTokensUrlSafety() {
		long projectId = 123L;
		long participantId = 456L;
		long datasetId = 789L;
		long userId = 101L;
		long timeout = System.currentTimeMillis() + 1000000L;

		// 1. Participation Token
		String participationToken = tokenResolverUtil.getParticipationToken(projectId, participantId);
		assertUrlSafeToken(participationToken);

		// 2. Stable Participation Token
		String stableToken = tokenResolverUtil.getStableParticipationToken(projectId, participantId);
		assertUrlSafeToken(stableToken);

		// 3. Dataset Token (used in public CSV download URLs and API headers)
		String datasetToken = tokenResolverUtil.getDatasetToken(datasetId);
		assertUrlSafeToken(datasetToken);

		// 4. User Access Token
		String userToken = tokenResolverUtil.createUserAccessToken(userId, timeout);
		assertUrlSafeToken(userToken);

		// 5. Collaboration Invite Token (used in /projects/:id/collaborate/:token)
		String collabToken = tokenResolverUtil.getCollaborationToken(projectId, "researcher@example.com");
		assertUrlSafeToken(collabToken);

		// 6. Subscription Confirmation Token (used in /projects/:id/subscribe/:token)
		String subToken = tokenResolverUtil.getSubscriptionToken(projectId, 555L);
		assertUrlSafeToken(subToken);

		// 7. Reviewer Token (used in /review/:token)
		String reviewToken = tokenResolverUtil.getReviewToken(projectId, 666L);
		assertUrlSafeToken(reviewToken);

		// 8. Email Reset Token (used in /reset-password/:token)
		String resetToken = tokenResolverUtil.createEmailResetToken("user@example.com");
		assertUrlSafeToken(resetToken);

		// 9. Base32 Telegram Token (used in Telegram bot /start <token>)
		String base32Token = tokenResolverUtil.getBase32ParticipationToken(projectId, participantId);
		assertTrue("Base32 token must only contain a-z, 2-7, and =",
				base32Token.matches("^[a-z2-7=]+$"));
		URI telegramUri = URI.create("https://t.me/DataFoundryBot?start=" + base32Token);
		assertEquals("start=" + base32Token, telegramUri.getRawQuery());

		// Verify end-to-end token resolution after URL round-trip
		// A. Participation token transmitted in URL path
		String pPath = URI.create("https://data.id.tue.nl/participation/" + participationToken).getRawPath();
		String extractedPToken = pPath.substring("/participation/".length());
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromParticipationToken(extractedPToken));
		assertEquals(Long.valueOf(participantId), tokenResolverUtil.getParticipantIdFromParticipationToken(extractedPToken));

		// B. Participation token with trailing '=' stripped (testing resilience against aggressive URL parsers)
		String unpaddedPToken = participationToken.replaceAll("=+$", "");
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromParticipationToken(unpaddedPToken));
		assertEquals(Long.valueOf(participantId), tokenResolverUtil.getParticipantIdFromParticipationToken(unpaddedPToken));

		// C. Dataset token transmitted in public CSV download URL path
		String dsPath = URI.create("https://data.id.tue.nl/datasets/downloadPublic/" + datasetToken).getRawPath();
		String extractedDsToken = dsPath.substring("/datasets/downloadPublic/".length());
		assertEquals(Long.valueOf(datasetId), tokenResolverUtil.getDatasetIdFromToken(extractedDsToken));

		// D. User access token transmitted in query parameter
		String uQuery = URI.create("https://data.id.tue.nl/api/v2/data?token=" + userToken).getRawQuery();
		String extractedUToken = uQuery.substring("token=".length());
		assertEquals(Long.valueOf(userId), tokenResolverUtil.retrieveUserIdFromUserAccessToken(extractedUToken));
		assertEquals(Long.valueOf(timeout), tokenResolverUtil.retrieveTimeoutFromUserAccessToken(extractedUToken));

		// E. Collaboration token transmitted in URL path
		String collabPath = URI.create("https://data.id.tue.nl/projects/123/collaborate/" + collabToken).getRawPath();
		String extractedCollabToken = collabPath.substring("/projects/123/collaborate/".length());
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromCollaborationToken(extractedCollabToken));
		assertEquals("researcher@example.com", tokenResolverUtil.getCollaboratorEmailFromCollaborationToken(extractedCollabToken));

		// F. Subscription token transmitted in URL path
		String subPath = URI.create("https://data.id.tue.nl/projects/123/subscribe/" + subToken).getRawPath();
		String extractedSubToken = subPath.substring("/projects/123/subscribe/".length());
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromSubscriptionToken(extractedSubToken));
		assertEquals(Long.valueOf(555L), tokenResolverUtil.getSubscriberIdFromSubscriptionToken(extractedSubToken));

		// G. Review token transmitted in URL path
		String reviewPath = URI.create("https://data.id.tue.nl/review/" + reviewToken).getRawPath();
		String extractedReviewToken = reviewPath.substring("/review/".length());
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromReviewToken(extractedReviewToken));
		assertEquals(Long.valueOf(666L), tokenResolverUtil.getReviewerIdFromReviewToken(extractedReviewToken));

		// H. Email reset token transmitted in URL path
		String resetPath = URI.create("https://data.id.tue.nl/users/resetPW/" + resetToken).getRawPath();
		String extractedResetToken = resetPath.substring("/users/resetPW/".length());
		assertEquals("user@example.com", tokenResolverUtil.retrieveUsernameFromEmailResetToken(extractedResetToken));

		// I. Base32 token transmitted in query parameter
		String b32Query = telegramUri.getRawQuery();
		String extractedB32Token = b32Query.substring("start=".length());
		assertEquals(Long.valueOf(projectId), tokenResolverUtil.getProjectIdFromBase32ParticipationToken(extractedB32Token));
	}

	private void assertUrlSafeToken(String token) {
		assertNotNull("Token must not be null", token);
		assertTrue("Token must not be empty", !token.isEmpty());

		// 1. Verify token characters strictly conform to RFC 3986 URL path segment and query string safety:
		// No whitespace, no slashes, no backslashes, no question marks, no hash, no ampersand, no colons, no plus
		assertTrue("Token must not contain spaces", !token.contains(" "));
		assertTrue("Token must not contain forward slashes (/)", !token.contains("/"));
		assertTrue("Token must not contain backslashes (\\)", !token.contains("\\"));
		assertTrue("Token must not contain question marks (?)", !token.contains("?"));
		assertTrue("Token must not contain hash (#)", !token.contains("#"));
		assertTrue("Token must not contain ampersand (&)", !token.contains("&"));
		assertTrue("Token must not contain colons (:)", !token.contains(":"));
		assertTrue("Token must not contain plus (+)", !token.contains("+"));

		// Must match Base64URL characters [A-Za-z0-9_-] and optional '=' padding
		assertTrue("Token must match Base64URL character set: " + token,
				token.matches("^[A-Za-z0-9_=-]+$"));

		// 2. Verify URI path creation and round-trip parsing
		URI pathUri = URI.create("https://data.id.tue.nl/participation/" + token);
		assertEquals("URI path must match exactly without escaping",
				"/participation/" + token, pathUri.getRawPath());

		// Verify that token forms a single clean path segment without introducing sub-paths
		String[] segments = pathUri.getPath().split("/");
		assertEquals("Token must be a single path segment", token, segments[segments.length - 1]);

		// 3. Verify URI query parameter creation and round-trip parsing
		URI queryUri = URI.create("https://data.id.tue.nl/api/v2/data?token=" + token);
		assertEquals("URI query must match exactly", "token=" + token, queryUri.getRawQuery());

		// 4. Verify URL-decoding invariance (URL-decoding must not alter the token or convert '+' to ' ')
		String decodedToken = URLDecoder.decode(token, StandardCharsets.UTF_8);
		assertEquals("Token must be unaffected by standard application/x-www-form-urlencoded decoding",
				token, decodedToken);
	}

	@Test
	public void testLegacyTokenFallbackResolvesDatasetId() {
		// Legacy tokens decrypt and resolve dataset ID for URL routing
		// Exact token from user request: QWw4bDRpOEV6Y3RaQTBtUlY1UXAzZz09
		// It outer-decodes to Al8l4i8EzctZA0mRV5Qp3g== and decrypts to "15:-:87346929" under key "_dataset"
		String exactUserToken = "QWw4bDRpOEV6Y3RaQTBtUlY1UXAzZz09";
		Long resolvedDatasetId = tokenResolverUtil.getDatasetIdFromToken(exactUserToken);
		assertEquals(Long.valueOf(15L), resolvedDatasetId);

		// Single-encoded legacy token
		String singleEncoded = "Al8l4i8EzctZA0mRV5Qp3g==";
		assertEquals(Long.valueOf(15L), tokenResolverUtil.getDatasetIdFromToken(singleEncoded));

		// Percent-encoded variant of single-encoded token
		String percentEncoded = "Al8l4i8EzctZA0mRV5Qp3g%3D%3D";
		assertEquals(Long.valueOf(15L), tokenResolverUtil.getDatasetIdFromToken(percentEncoded));
	}

	@Test
	public void testLegacyTokenFallbackWithUnderscoresInSecretKey() {
		// Secret key with multiple underscores, simulating application.conf
		Map<String, Object> map = new HashMap<>();
		map.put(ConfigurationUtils.DF_KEYS_PROJECT_TOKEN, "change_me___change_me___key_with_underscores_999");
		map.put(ConfigurationUtils.DF_KEYS_REGISTRATION_ACCESS, Collections.singletonList("test-reg-key"));
		Config config = ConfigFactory.parseMap(map);
		TokenResolverUtil utilWithUnderscores = new TokenResolverUtil(config);

		// Double-encoded legacy token
		String exactUserToken = "QWw4bDRpOEV6Y3RaQTBtUlY1UXAzZz09";
		Long resolved = utilWithUnderscores.getDatasetIdFromToken(exactUserToken);
		assertEquals("Double-encoded legacy token must resolve under underscore secret", Long.valueOf(15L), resolved);

		// Single-encoded legacy token
		String singleEncoded = "Al8l4i8EzctZA0mRV5Qp3g==";
		assertEquals("Single-encoded legacy token must resolve under underscore secret", Long.valueOf(15L), utilWithUnderscores.getDatasetIdFromToken(singleEncoded));

		// Percent-encoded variant of single-encoded token
		String percentEncoded = "Al8l4i8EzctZA0mRV5Qp3g%3D%3D";
		assertEquals("Percent-encoded legacy token must resolve under underscore secret", Long.valueOf(15L), utilWithUnderscores.getDatasetIdFromToken(percentEncoded));

		// Missing padding variant
		String unpadded = "Al8l4i8EzctZA0mRV5Qp3g";
		assertEquals("Unpadded legacy token must resolve under underscore secret", Long.valueOf(15L), utilWithUnderscores.getDatasetIdFromToken(unpadded));
	}

	@Test
	public void testIsTokenMatch() {
		String exactUserToken = "QWw4bDRpOEV6Y3RaQTBtUlY1UXAzZz09";
		String singleEncoded = "Al8l4i8EzctZA0mRV5Qp3g==";
		String percentEncoded = "Al8l4i8EzctZA0mRV5Qp3g%3D%3D";

		// Direct match
		assertTrue(tokenResolverUtil.isTokenMatch(exactUserToken, exactUserToken));

		// Cross match (double-encoded candidate vs single-encoded configured, and vice versa)
		assertTrue(tokenResolverUtil.isTokenMatch(exactUserToken, singleEncoded));
		assertTrue(tokenResolverUtil.isTokenMatch(singleEncoded, exactUserToken));

		// Percent-encoded matching
		assertTrue(tokenResolverUtil.isTokenMatch(percentEncoded, exactUserToken));
		assertTrue(tokenResolverUtil.isTokenMatch(percentEncoded, singleEncoded));

		// Negative match
		assertFalse(tokenResolverUtil.isTokenMatch("randomInvalidToken", exactUserToken));
		assertFalse(tokenResolverUtil.isTokenMatch(null, exactUserToken));
		assertFalse(tokenResolverUtil.isTokenMatch(exactUserToken, null));
	}

	@Test
	public void testLegacySuffixKeyForgeryRejected() throws Exception {
		// Forging identity tokens using known static suffixes ("_participation", "_user",
		// "_collaborator", "_subscriber", "_reviewer") without knowing MASTER_SECRET must fail.
		String forgedPartLegacy = tokenResolverUtil.base64Encode(generateLegacyToken("42:777:12345678", "_participation"));
		String forgedPartV2 = tokenResolverUtil.base64Encode(SymEncryption.getToken(42L, 777L, "_participation"));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromParticipationToken(forgedPartLegacy));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getParticipantIdFromParticipationToken(forgedPartLegacy));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromParticipationToken(forgedPartV2));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getParticipantIdFromParticipationToken(forgedPartV2));

		String forgedB32 = tokenResolverUtil.base32Encode(SymEncryption.getToken(42L, 777L, "_participation")).toLowerCase();
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromBase32ParticipationToken(forgedB32));

		long future = System.currentTimeMillis() + 1000000L;
		String forgedUserToken = tokenResolverUtil.base64Encode(SymEncryption.getToken(1L, future, "_user"));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.retrieveUserIdFromUserAccessToken(forgedUserToken));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.retrieveTimeoutFromUserAccessToken(forgedUserToken));

		String forgedCollabToken = tokenResolverUtil.base64Encode(SymEncryption.getToken(12L, "attacker@example.com", "_collaborator"));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromCollaborationToken(forgedCollabToken));
		org.junit.Assert.assertNull(tokenResolverUtil.getCollaboratorEmailFromCollaborationToken(forgedCollabToken));

		String forgedSubToken = tokenResolverUtil.base64Encode(SymEncryption.getToken(34L, 890L, "_subscriber"));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromSubscriptionToken(forgedSubToken));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getSubscriberIdFromSubscriptionToken(forgedSubToken));

		String forgedReviewToken = tokenResolverUtil.base64Encode(SymEncryption.getToken(99L, 321L, "_reviewer"));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getProjectIdFromReviewToken(forgedReviewToken));
		assertEquals(Long.valueOf(-1L), tokenResolverUtil.getReviewerIdFromReviewToken(forgedReviewToken));

		// Forging dataset token using unauthenticated static suffix "_dataset" does NOT match the dataset secret
		String forgedDsLegacy = tokenResolverUtil.base64Encode(generateLegacyToken("15:-:0", "_dataset"));
		String forgedDsV2 = tokenResolverUtil.base64Encode(SymEncryption.getToken(15L, "-:0", "_dataset"));
		// Token may resolve dataset ID 15 for routing, but must fail caller token authentication against stored secret
		assertFalse(tokenResolverUtil.isTokenMatch(forgedDsLegacy, "legitimate_configured_api_token"));
		assertFalse(tokenResolverUtil.isTokenMatch(forgedDsV2, "legitimate_configured_api_token"));
	}

	@Test
	public void testDualReadParticipationTokenWithRandomThirdId() {
		models.Project project = new models.Project();
		project.setId(42L);

		models.sr.Participant participant = new models.sr.Participant("p777");
		participant.setId(777L);
		participant.setProject(project);
		long creationMs = System.currentTimeMillis() - 60_000L;
		participant.setCreation(new java.util.Date(creationMs));

		// V2 token minted with random 3rd ID (<= Integer.MAX_VALUE), representing pre-Nov-1 tokens
		long randomThirdId = 12345678L;
		String oldV2Token = tokenResolverUtil.base64Encode(
				SymEncryption.getTokenWithThirdId(42L, 777L, randomThirdId, participationKey));
		assertTrue("Dual-read path must accept v2 tokens minted with random 3rd integer component",
				tokenResolverUtil.isValidParticipationToken(oldV2Token, participant));
	}

	@Test
	public void testParticipationTokenCreationTimestampBindingAndValidity() {
		models.Project project = new models.Project();
		project.setId(42L);

		models.sr.Participant participant = new models.sr.Participant("p777");
		participant.setId(777L);
		participant.setProject(project);
		long creationMs = System.currentTimeMillis() - 60_000L;
		participant.setCreation(new java.util.Date(creationMs));

		// 1. Token generated from Participant embeds creation timestamp and validates
		String validToken = tokenResolverUtil.getParticipationToken(participant);
		assertTrue("Valid participation token must pass verification",
				tokenResolverUtil.isValidParticipationToken(validToken, participant));

		// 2. Under dual-read mode, v2 token with random 32-bit int component is accepted for field study compatibility
		String legacyV2Random3rd = tokenResolverUtil.base64Encode(SymEncryption.getToken(42L, 777L, participationKey));
		assertTrue("Under dual-read mode, legacy v2 token with random int component must be accepted",
				tokenResolverUtil.isValidParticipationToken(legacyV2Random3rd, participant));

		// 3. Token with wrong creation timestamp (e.g., off by 10 seconds) must be rejected
		String wrongCreationToken = tokenResolverUtil.base64Encode(
				SymEncryption.getTokenWithThirdId(42L, 777L, creationMs - 10_000L, participationKey));
		assertFalse("Token with mismatched creation timestamp must be rejected",
				tokenResolverUtil.isValidParticipationToken(wrongCreationToken, participant));

		// 4. Token with future creation timestamp must be rejected
		models.sr.Participant futureParticipant = new models.sr.Participant("p778");
		futureParticipant.setId(778L);
		futureParticipant.setProject(project);
		futureParticipant.setCreation(new java.util.Date(System.currentTimeMillis() + 3_600_000L));
		String futureToken = tokenResolverUtil.getParticipationToken(futureParticipant);
		assertFalse("Token with future timestamp must be rejected",
				tokenResolverUtil.isValidParticipationToken(futureToken, futureParticipant));

		// 5. Time-based expiration when df.auth.participationTokenMaxAgeDays is configured
		Map<String, Object> mapWithMaxAge = new HashMap<>();
		mapWithMaxAge.put(ConfigurationUtils.DF_KEYS_PROJECT_TOKEN, MASTER_SECRET);
		mapWithMaxAge.put(ConfigurationUtils.DF_KEYS_REGISTRATION_ACCESS, Collections.singletonList("test-reg-key"));
		mapWithMaxAge.put("df.auth.participationTokenMaxAgeDays", 30L);
		TokenResolverUtil utilWithMaxAge = new TokenResolverUtil(ConfigFactory.parseMap(mapWithMaxAge));

		models.sr.Participant expiredParticipant = new models.sr.Participant("p779");
		expiredParticipant.setId(779L);
		expiredParticipant.setProject(project);
		expiredParticipant.setCreation(new java.util.Date(System.currentTimeMillis() - (31L * 24L * 3600L * 1000L)));
		String expiredPartToken = utilWithMaxAge.getParticipationToken(expiredParticipant);
		assertFalse("Token older than maxAgeDays must be rejected",
				utilWithMaxAge.isValidParticipationToken(expiredPartToken, expiredParticipant));
		assertTrue("Fresh token within maxAgeDays must be accepted",
				utilWithMaxAge.isValidParticipationToken(validToken, participant));
	}
}
