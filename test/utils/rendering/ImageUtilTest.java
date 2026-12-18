package utils.rendering;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.awt.image.BufferedImage;
import java.io.File;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.imageio.ImageIO;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import services.notifications.NotificationChannel;
import services.notifications.NotificationLevel;
import services.notifications.NotificationMessage;
import services.notifications.NotificationRecord;
import services.notifications.SystemNotificationService;
import utils.rendering.ImageUtil.ImageValidationResult;
import utils.rendering.ImageUtil.TempCleanupResult;

public class ImageUtilTest {

	@Rule
	public TemporaryFolder tempFolder = new TemporaryFolder();

	private static class CapturingNotifications implements SystemNotificationService {
		final List<NotificationMessage> sent = new CopyOnWriteArrayList<>();

		@Override
		public CompletableFuture<Void> send(NotificationMessage message) {
			sent.add(message);
			return CompletableFuture.completedFuture(null);
		}

		@Override
		public CompletableFuture<Void> send(String title, String message) {
			return send(NotificationMessage.info(title, message));
		}

		@Override
		public CompletableFuture<Void> send(NotificationLevel level, String title, String message) {
			return send(NotificationMessage.builder().level(level).title(title).message(message).build());
		}

		@Override
		public List<NotificationChannel> getChannels() {
			return Collections.emptyList();
		}

		@Override
		public List<NotificationRecord> getRecentNotifications() {
			return Collections.emptyList();
		}

		@Override
		public boolean isEnabled() {
			return true;
		}
	}

	@Test
	public void testValidateImageFileAcceptsValidPng() throws Exception {
		File validPng = tempFolder.newFile("valid.png");
		BufferedImage img = new BufferedImage(200, 100, BufferedImage.TYPE_INT_RGB);
		assertTrue(ImageIO.write(img, "png", validPng));

		ImageValidationResult result = ImageUtil.validateImageFile(validPng, 5L * 1024L * 1024L, 4096, 4096);
		assertTrue("Valid 200x100 PNG should pass", result.valid());
		assertEquals(200, result.width());
		assertEquals(100, result.height());
	}

	@Test
	public void testValidateImageFileRejectsOversizedDimensions() throws Exception {
		File widePng = tempFolder.newFile("wide.png");
		BufferedImage wideImg = new BufferedImage(5000, 10, BufferedImage.TYPE_BYTE_BINARY);
		assertTrue(ImageIO.write(wideImg, "png", widePng));
		assertTrue("Wide binary PNG should be well under 5 MB", widePng.length() < 100_000);

		ImageValidationResult resWidth = ImageUtil.validateImageFile(widePng, 5L * 1024L * 1024L, 4096, 4096);
		assertFalse("Image wider than 4096 px must be rejected", resWidth.valid());
		assertTrue(resWidth.errorMessage().contains("5000x10"));

		File tallPng = tempFolder.newFile("tall.png");
		BufferedImage tallImg = new BufferedImage(10, 5000, BufferedImage.TYPE_BYTE_BINARY);
		assertTrue(ImageIO.write(tallImg, "png", tallPng));

		ImageValidationResult resHeight = ImageUtil.validateImageFile(tallPng, 5L * 1024L * 1024L, 4096, 4096);
		assertFalse("Image taller than 4096 px must be rejected", resHeight.valid());
		assertTrue(resHeight.errorMessage().contains("10x5000"));
	}

	@Test
	public void testValidateImageFileRejectsOversizedBytes() throws Exception {
		File noisyPng = tempFolder.newFile("noisy.png");
		BufferedImage img = new BufferedImage(1600, 1600, BufferedImage.TYPE_INT_RGB);
		Random rng = new Random(42L);
		int[] row = new int[1600];
		for (int y = 0; y < 1600; y++) {
			for (int x = 0; x < 1600; x++) {
				row[x] = rng.nextInt(0x1000000);
			}
			img.setRGB(0, y, 1600, 1, row, 0, 1600);
		}
		assertTrue(ImageIO.write(img, "png", noisyPng));
		assertTrue("Noisy 1600x1600 PNG should exceed 5 MB", noisyPng.length() > 5L * 1024L * 1024L);

		ImageValidationResult res = ImageUtil.validateImageFile(noisyPng, 5L * 1024L * 1024L, 4096, 4096);
		assertFalse("Image exceeding 5 MB must be rejected", res.valid());
		assertTrue(res.errorMessage().contains("too large"));
	}

	@Test
	public void testValidateImageFileRejectsCorruptFile() throws Exception {
		File badFile = tempFolder.newFile("corrupt.png");
		Files.writeString(badFile.toPath(), "not-actually-an-image", StandardCharsets.UTF_8);

		ImageValidationResult res = ImageUtil.validateImageFile(badFile, 5L * 1024L * 1024L, 4096, 4096);
		assertFalse("Corrupted image bytes must be rejected", res.valid());
	}

	@Test
	public void testCheckAndCleanupOrphanMagickTempFilesCleansOnlyStaleEntriesAndAlerts() throws Exception {
		Path scanDir = tempFolder.newFolder("tmp-scan").toPath();

		// Stale magick-* file (5 minutes old)
		Path staleMagickFile = scanDir.resolve("magick-12345abc");
		Files.write(staleMagickFile, new byte[4096]);
		Files.setLastModifiedTime(staleMagickFile, FileTime.fromMillis(System.currentTimeMillis() - 300_000L));

		// Stale df-magick-* directory (5 minutes old)
		Path staleDfMagickDir = Files.createDirectory(scanDir.resolve("df-magick-old"));
		Path nestedFile = staleDfMagickDir.resolve("magick-pixelcache");
		Files.write(nestedFile, new byte[2048]);
		Files.setLastModifiedTime(nestedFile, FileTime.fromMillis(System.currentTimeMillis() - 300_000L));
		Files.setLastModifiedTime(staleDfMagickDir, FileTime.fromMillis(System.currentTimeMillis() - 300_000L));

		// Fresh magick-* file (5 seconds old - might belong to active conversion)
		Path freshMagickFile = scanDir.resolve("magick-active");
		Files.write(freshMagickFile, new byte[1024]);
		Files.setLastModifiedTime(freshMagickFile, FileTime.fromMillis(System.currentTimeMillis() - 5_000L));

		// Stale unrelated file (must NOT be touched)
		Path unrelatedFile = scanDir.resolve("other-file.tmp");
		Files.write(unrelatedFile, new byte[1024]);
		Files.setLastModifiedTime(unrelatedFile, FileTime.fromMillis(System.currentTimeMillis() - 300_000L));

		CapturingNotifications notifications = new CapturingNotifications();
		ImageUtil imageUtil = new ImageUtil(notifications);

		TempCleanupResult result = imageUtil.checkAndCleanupOrphanMagickTempFiles(Collections.singletonList(scanDir),
				120_000L);

		assertEquals(2, result.filesRemoved());
		assertEquals(4096L + 2048L, result.bytesRemoved());
		assertEquals(4096L, result.largestFileBytes());
		assertFalse(Files.exists(staleMagickFile));
		assertFalse(Files.exists(staleDfMagickDir));
		assertTrue("Fresh magick file must be preserved", Files.exists(freshMagickFile));
		assertTrue("Unrelated temp file must be preserved", Files.exists(unrelatedFile));
		assertEquals(2L, imageUtil.getOrphanFilesCleanedCount());
		assertEquals(6144L, imageUtil.getOrphanBytesCleanedTotal());
		assertEquals("Should emit notification when crashed temp leftovers are cleaned", 1, notifications.sent.size());
		assertEquals(NotificationLevel.ERROR, notifications.sent.get(0).getLevel());
	}

	@Test
	public void testRunConvertCleansJobTmpDirAndRecordsCrashOnSubprocessFailure() throws Exception {
		File validPng = tempFolder.newFile("sample.png");
		BufferedImage img = new BufferedImage(32, 32, BufferedImage.TYPE_INT_RGB);
		assertTrue(ImageIO.write(img, "png", validPng));
		File dest = new File(tempFolder.getRoot(), "out/sample-120.png");

		// Simulate a magick subprocess that writes a temp file into MAGICK_TMPDIR and crashes (exit 139)
		File fakeMagick = tempFolder.newFile("fake-magick.sh");
		Files.writeString(fakeMagick.toPath(),
				"#!/bin/sh\n"
						+ "dd if=/dev/zero of=\"$MAGICK_TMPDIR/magick-crash-dump\" bs=1024 count=64 2>/dev/null\n"
						+ "exit 139\n",
				StandardCharsets.UTF_8);
		assertTrue(fakeMagick.setExecutable(true));

		CapturingNotifications notifications = new CapturingNotifications();
		ImageUtil imageUtil = new ImageUtil(notifications, fakeMagick.getAbsolutePath());

		Method runConvertMethod = ImageUtil.class.getDeclaredMethod("runConvert", File.class, File.class, int.class,
				int.class, float.class);
		runConvertMethod.setAccessible(true);

		boolean ok = (boolean) runConvertMethod.invoke(imageUtil, validPng, dest, 120, 120, 90f);
		assertFalse("Crashing magick subprocess must return false", ok);
		assertFalse("Destination file must not be created on crash", dest.exists());
		assertEquals(1L, imageUtil.getCrashCount());
		assertFalse("Notification should be sent on crash", notifications.sent.isEmpty());

		// Calling deliverScaledFile again for the exact same failed file and format should hit the negative cache
		File delivered = imageUtil.deliverScaledFile(validPng, "thumb", "png");
		assertEquals(validPng, delivered);
		assertEquals("Negative cache should prevent repeated magick spawns for same broken file/format", 1L,
				imageUtil.getCrashCount());
	}

	@Test
	public void testNegativeCacheIsScopedByOutputFormat() throws Exception {
		File validPng = tempFolder.newFile("format-isolation.png");
		BufferedImage img = new BufferedImage(32, 32, BufferedImage.TYPE_INT_RGB);
		assertTrue(ImageIO.write(img, "png", validPng));

		// Fake magick that fails for .avif outputs but succeeds for .png outputs
		File selectiveMagick = tempFolder.newFile("selective-magick.sh");
		Files.writeString(selectiveMagick.toPath(),
				"#!/bin/sh\n"
						+ "for last in \"$@\"; do dest=\"$last\"; done\n"
						+ "case \"$dest\" in\n"
						+ "  *.avif) exit 1 ;;\n"
						+ "  *.png) cp \"" + validPng.getAbsolutePath() + "\" \"$dest\" && exit 0 ;;\n"
						+ "esac\n"
						+ "exit 1\n",
				StandardCharsets.UTF_8);
		assertTrue(selectiveMagick.setExecutable(true));

		ImageUtil imageUtil = new ImageUtil(new CapturingNotifications(), selectiveMagick.getAbsolutePath());

		// AVIF fails and is negatively cached
		File avifDelivered = imageUtil.deliverScaledFile(validPng, "thumb", "avif");
		assertEquals(validPng, avifDelivered);
		assertEquals(1L, imageUtil.getCrashCount());

		// PNG for the same source image must NOT be poisoned by the AVIF failure
		File pngDelivered = imageUtil.deliverScaledFile(validPng, "thumb", "png");
		assertTrue("PNG thumbnail should still be generated after AVIF failure",
				pngDelivered.getName().endsWith("-120.png") && pngDelivered.exists());
		assertEquals(1L, imageUtil.getCrashCount());
	}

	@Test
	public void testRunConvertRejectsExtremeDimensionsBeforeSpawningMagick() throws Exception {
		File hugeDimPng = tempFolder.newFile("extreme.png");
		BufferedImage img = new BufferedImage(17000, 4, BufferedImage.TYPE_BYTE_BINARY);
		assertTrue(ImageIO.write(img, "png", hugeDimPng));
		File dest = new File(tempFolder.getRoot(), "out/extreme-120.png");

		CapturingNotifications notifications = new CapturingNotifications();
		ImageUtil imageUtil = new ImageUtil(notifications);

		Method runConvertMethod = ImageUtil.class.getDeclaredMethod("runConvert", File.class, File.class, int.class,
				int.class, float.class);
		runConvertMethod.setAccessible(true);

		boolean ok = (boolean) runConvertMethod.invoke(imageUtil, hugeDimPng, dest, 120, 120, 90f);
		assertFalse(ok);
		assertEquals(0L, imageUtil.getCrashCount());
		assertEquals(1L, imageUtil.getPreflightRejectionCount());

		// Second attempt hits negative cache
		File delivered = imageUtil.deliverScaledFile(hugeDimPng, "thumb", "png");
		assertEquals(hugeDimPng, delivered);
		assertEquals(0L, imageUtil.getCrashCount());
		assertEquals(1L, imageUtil.getPreflightRejectionCount());
	}
}
