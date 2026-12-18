package utils.rendering;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;
import javax.inject.Inject;
import javax.inject.Singleton;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import play.Logger;
import services.notifications.NotificationLevel;
import services.notifications.SystemNotificationService;
import utils.validators.FileTypeUtils;

@Singleton
public class ImageUtil {

	public record ImageValidationResult(boolean valid, int width, int height, long sizeBytes, String errorMessage) {
	}

	public record TempCleanupResult(int filesRemoved, long bytesRemoved, long largestFileBytes) {
	}

	// "convert" is deprecated since IM7, so we just use "magick"
	private static final String DEFAULT_CONVERT_TOOL = "magick";
	private static final long CONVERT_TIMEOUT_SECONDS = 30L;
	private static final int MAX_PREFLIGHT_DIMENSION = 16384;
	private static final long MAX_PREFLIGHT_PIXELS = 128_000_000L;
	private static final long ORPHAN_TEMP_MAX_AGE_MS = 2L * 60L * 1000L;
	private static final long NOTIFICATION_COOLDOWN_MS = 5L * 60L * 1000L;
	private static final int MAX_PROCESS_OUTPUT_BYTES = 4096;

	private static final Logger.ALogger logger = Logger.of(ImageUtil.class);

	private final SystemNotificationService systemNotifications;
	private final String convertTool;
	private final Cache<String, Boolean> failedConversionCache = Caffeine.newBuilder()
			.maximumSize(1000)
			.expireAfterWrite(Duration.ofMinutes(15))
			.build();
	private final AtomicLong crashCount = new AtomicLong(0L);
	private final AtomicLong preflightRejectionCount = new AtomicLong(0L);
	private final AtomicLong orphanFilesCleanedCount = new AtomicLong(0L);
	private final AtomicLong orphanBytesCleanedTotal = new AtomicLong(0L);
	private final AtomicLong lastCrashAlertTimestampMs = new AtomicLong(0L);
	private final AtomicLong lastCleanupAlertTimestampMs = new AtomicLong(0L);

	public ImageUtil() {
		this(null, DEFAULT_CONVERT_TOOL);
	}

	@Inject
	public ImageUtil(SystemNotificationService systemNotifications) {
		this(systemNotifications, DEFAULT_CONVERT_TOOL);
	}

	ImageUtil(SystemNotificationService systemNotifications, String convertTool) {
		this.systemNotifications = systemNotifications;
		this.convertTool = (convertTool != null && !convertTool.isBlank()) ? convertTool : DEFAULT_CONVERT_TOOL;
	}

	/**
	 * Validate an image file's byte size and pixel dimensions using header-only metadata inspection
	 * (does not decode the full image into heap memory).
	 */
	public static ImageValidationResult validateImageFile(File file, long maxBytes, int maxWidth, int maxHeight) {
		if (file == null || !file.exists() || !file.isFile()) {
			return new ImageValidationResult(false, 0, 0, 0L, "Image file is missing.");
		}
		long sizeBytes = file.length();
		if (sizeBytes <= 0) {
			return new ImageValidationResult(false, 0, 0, sizeBytes, "Image file is empty.");
		}
		if (maxBytes > 0 && sizeBytes > maxBytes) {
			return new ImageValidationResult(false, 0, 0, sizeBytes,
					String.format("Image file is too large (%.2f MB; maximum allowed is %.0f MB).",
							sizeBytes / (1024.0 * 1024.0), maxBytes / (1024.0 * 1024.0)));
		}

		HeaderInspection header = inspectImageHeader(file);
		if (!header.ok()) {
			return new ImageValidationResult(false, header.width(), header.height(), sizeBytes, header.errorMessage());
		}
		if ((maxWidth > 0 && header.width() > maxWidth) || (maxHeight > 0 && header.height() > maxHeight)) {
			return new ImageValidationResult(false, header.width(), header.height(), sizeBytes,
					String.format("Image dimensions (%dx%d px) exceed the maximum allowed (%dx%d px).",
							header.width(), header.height(), maxWidth, maxHeight));
		}
		return new ImageValidationResult(true, header.width(), header.height(), sizeBytes, "");
	}

	/**
	 * Read image pixel dimensions from header metadata when supported by ImageIO.
	 */
	public static Optional<int[]> readImageDimensions(File file) {
		if (file == null || !file.exists() || !file.isFile() || file.length() <= 0) {
			return Optional.empty();
		}
		HeaderInspection header = inspectImageHeader(file);
		if (header.ok()) {
			return Optional.of(new int[] { header.width(), header.height() });
		}
		return Optional.empty();
	}

	private record HeaderInspection(boolean ok, int width, int height, String errorMessage) {
	}

	private static HeaderInspection inspectImageHeader(File file) {
		try (ImageInputStream iis = ImageIO.createImageInputStream(file)) {
			if (iis == null) {
				return new HeaderInspection(false, 0, 0, "Unsupported or unreadable image file.");
			}
			Iterator<ImageReader> readers = ImageIO.getImageReaders(iis);
			if (!readers.hasNext()) {
				return new HeaderInspection(false, 0, 0, "Unsupported or corrupted image format.");
			}
			ImageReader reader = readers.next();
			try {
				reader.setInput(iis, true, true);
				int width = reader.getWidth(0);
				int height = reader.getHeight(0);
				if (width <= 0 || height <= 0) {
					return new HeaderInspection(false, width, height, "Invalid image dimensions.");
				}
				return new HeaderInspection(true, width, height, "");
			} finally {
				reader.dispose();
			}
		} catch (Exception e) {
			logger.warn("Failed to inspect image header for " + file.getName() + ": " + e.getMessage());
			return new HeaderInspection(false, 0, 0, "Corrupted or unreadable image file.");
		}
	}

	/**
	 * create thumbnails for the given input file
	 * 
	 * @param originalImageFile
	 */
	public void generateThumbnails(File originalImageFile) {
		generateThumbnail(originalImageFile, 120);
		generateThumbnail(originalImageFile, 240);
	}

	/**
	 * remove all cached thumbnails for the given input file
	 * 
	 * @param originalImageFile
	 */
	public void clearThumbnails(File originalImageFile) {
		File parentDir = originalImageFile.getParentFile();
		if (parentDir != null && parentDir.exists()) {
			String baseName = FileTypeUtils.getNameWithoutExtension(originalImageFile.getName()) + "-";
			File[] files = parentDir.listFiles((dir, name) -> name.startsWith(baseName)
					&& (name.endsWith(".png") || name.endsWith(".avif")));
			if (files != null) {
				for (File f : files) {
					f.delete();
				}
			}
		}
	}

	/**
	 * generate two thumbnails of the given inputFile with the given width in png and avif formats
	 * 
	 * @param originalImageFile
	 * @param width
	 */
	private void generateThumbnail(File originalImageFile, int width) {
		{
			// construct new filename for scaled image in PNG format
			File scaledImageFile = new File(originalImageFile.getParent() + File.separator
			        + FileTypeUtils.getNameWithoutExtension(originalImageFile.getName()) + "-" + width + ".png");
			runConvert(originalImageFile, scaledImageFile, width, width, 90);
		}
		{
			// construct new filename for scaled image in AVIF format
			File scaledImageFile = new File(originalImageFile.getParent() + File.separator
			        + FileTypeUtils.getNameWithoutExtension(originalImageFile.getName()) + "-" + width + ".avif");
			runConvert(originalImageFile, scaledImageFile, width, width, 85);
		}
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	/**
	 * handle the file delivery for scaled files
	 * 
	 * @param request
	 * @param originalImageFile
	 * @param scale
	 * @param format
	 * @return
	 */
	public File deliverScaledFile(File originalImageFile, String scale, String format) {
		// no scaling needed --> return original
		if (scale.isEmpty() || scale.equals("original") || FileTypeUtils.looksLikeVideoFile(originalImageFile)
		        || FileTypeUtils.looksLikeAudioFile(originalImageFile)) {
			return originalImageFile;
		}

		// check scale
		final int maxWidth;
		final int maxHeight;
		if (scale.equals("thumb")) {
			// scale image to thumb size: 100x100 (fixed width, height depending on aspect ratio)
			maxWidth = 120;
			maxHeight = 120;
		} else if (scale.equals("profile")) {
			// scale image to thumb size: 100x100 (fixed width, height depending on aspect ratio)
			maxWidth = 240;
			maxHeight = 240;
		} else if (scale.equals("card")) {
			// scale image to card size: 460x460 (fixed width, height depending on aspect ratio)
			maxWidth = 480;
			maxHeight = 480;
		} else if (scale.equals("poster")) {
			// scale image to thumb size: 1920x1080 (fixed width, height depending on aspect ratio)
			maxWidth = 1920;
			maxHeight = 1080;
		} else {
			// scale image to default scaled width: 800
			maxWidth = 800;
			maxHeight = 600;
		}

		// check format
		if (format.equals("png")) {
			final File scaledImageFile = new File(originalImageFile.getParent() + File.separator
			        + FileTypeUtils.getNameWithoutExtension(originalImageFile.getName()) + "-" + maxWidth + ".png");

			// no scaling necessary if file exists
			if (!scaledImageFile.exists()) {
				runConvert(originalImageFile, scaledImageFile, maxWidth, maxHeight, 90);
			}

			if (!scaledImageFile.exists()) {
				return originalImageFile;
			}

			return scaledImageFile;
		} else {
			final File scaledAvifImageFile = new File(originalImageFile.getParent() + File.separator
			        + FileTypeUtils.getNameWithoutExtension(originalImageFile.getName()) + "-" + maxWidth + ".avif");

			// no scaling necessary if file exists
			if (!scaledAvifImageFile.exists()) {
				runConvert(originalImageFile, scaledAvifImageFile, maxWidth, maxHeight, 90);
			}

			if (!scaledAvifImageFile.exists()) {
				return originalImageFile;
			}

			return scaledAvifImageFile;
		}
	}

	private boolean runConvert(File source, File destination, int width, int height, float quality) {
		if (source == null || !source.exists() || !source.isFile()) {
			logger.warn("Skipping image conversion: source file does not exist (" + source + ")");
			return false;
		}
		if (destination == null) {
			return false;
		}

		final String targetExt = FileTypeUtils.getExtension(destination.getName());
		final String failureKey = source.getAbsolutePath() + ":" + source.lastModified() + ":" + source.length()
				+ ":" + targetExt;
		if (failedConversionCache.getIfPresent(failureKey) != null) {
			logger.debug("Skipping image conversion for recently failed source: " + source.getName()
					+ " (" + targetExt + ")");
			return false;
		}

		Optional<int[]> dimsOpt = readImageDimensions(source);
		if (dimsOpt.isPresent()) {
			int srcWidth = dimsOpt.get()[0];
			int srcHeight = dimsOpt.get()[1];
			long totalPixels = (long) srcWidth * (long) srcHeight;
			if (srcWidth > MAX_PREFLIGHT_DIMENSION || srcHeight > MAX_PREFLIGHT_DIMENSION
					|| totalPixels > MAX_PREFLIGHT_PIXELS) {
				logger.error("Skipping image conversion: source dimensions " + srcWidth + "x" + srcHeight
						+ " exceed safe processing limit for " + source.getAbsolutePath());
				failedConversionCache.put(failureKey, Boolean.TRUE);
				recordPreflightRejectionAndAlert(source,
						"Image dimensions " + srcWidth + "x" + srcHeight + " exceed safe limit");
				return false;
			}
		}

		File parentDir = destination.getParentFile();
		if (parentDir != null && !parentDir.exists()) {
			parentDir.mkdirs();
		}

		Path jobTmpDir = null;
		File tempDestination = new File(parentDir != null ? parentDir : new File("."),
				".tmp-" + UUID.randomUUID() + "-" + destination.getName());
		boolean succeeded = false;
		String crashReason = null;

		try {
			jobTmpDir = Files.createTempDirectory("df-magick-");

			final String[] command = new String[] { //
			        convertTool, //
			        "-limit", "memory", "256MiB", //
			        "-limit", "map", "256MiB", //
			        "-limit", "disk", "2GiB", //
			        "-limit", "area", "128MP", //
			        "-limit", "width", String.valueOf(MAX_PREFLIGHT_DIMENSION), //
			        "-limit", "height", String.valueOf(MAX_PREFLIGHT_DIMENSION), //
			        "-limit", "time", "25", //
			        source.getAbsolutePath(), //
			        "-resize", width + "x" + height + ">", //
			        "-quality", quality + "%", //
			        tempDestination.getAbsolutePath() //
			};
			ProcessBuilder pb = new ProcessBuilder(command);
			pb.redirectErrorStream(true);
			pb.environment().put("MAGICK_TMPDIR", jobTmpDir.toAbsolutePath().toString());
			pb.environment().put("TMPDIR", jobTmpDir.toAbsolutePath().toString());
			logger.info("Image conversion > " + pb.command().stream().collect(Collectors.joining(" ")) + "...");

			Process p = pb.start();
			ByteArrayOutputStream outputBuffer = new ByteArrayOutputStream();
			Thread drainThread = new Thread(() -> drainBoundedStream(p.getInputStream(), outputBuffer),
					"magick-output-drain");
			drainThread.setDaemon(true);
			drainThread.start();

			boolean finished = p.waitFor(CONVERT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			if (!finished) {
				p.destroyForcibly();
				joinQuietly(drainThread, 1000L);
				crashReason = "Image conversion timed out after " + CONVERT_TIMEOUT_SECONDS + "s and was forcibly terminated";
				logger.error(crashReason + " for " + source.getAbsolutePath());
				failedConversionCache.put(failureKey, Boolean.TRUE);
				return false;
			}

			joinQuietly(drainThread, 1000L);
			int exitCode = p.exitValue();
			String processOutput = outputBuffer.toString(StandardCharsets.UTF_8).trim();
			if (exitCode != 0 || !tempDestination.exists() || tempDestination.length() <= 0) {
				crashReason = "ImageMagick exited with code " + exitCode
						+ (processOutput.isEmpty() ? "" : ": " + processOutput);
				logger.error("Image conversion failed for " + source.getAbsolutePath() + " -> " + crashReason);
				failedConversionCache.put(failureKey, Boolean.TRUE);
				return false;
			}

			moveReplacing(tempDestination.toPath(), destination.toPath());
			succeeded = true;
			return true;
		} catch (IOException | InterruptedException e) {
			if (e instanceof InterruptedException) {
				Thread.currentThread().interrupt();
			}
			crashReason = "I/O or interrupted exception: " + e.getMessage();
			logger.error("Image conversion problem: I/O or interrupted exception", e);
		} catch (Exception e) {
			crashReason = "General exception: " + e.getMessage();
			logger.error("Image conversion problem: general exception", e);
		} finally {
			if (!succeeded && tempDestination.exists()) {
				tempDestination.delete();
			}
			long leftoverBytes = 0L;
			if (jobTmpDir != null) {
				leftoverBytes = deleteDirectoryRecursively(jobTmpDir);
			}
			if (!succeeded && crashReason != null) {
				recordCrashAndAlert(source, crashReason, leftoverBytes);
			}
		}

		return false;
	}

	/**
	 * Scan system temp directories (/tmp and java.io.tmpdir) for orphaned/leftover ImageMagick
	 * temporary files (magick-* and stale df-magick-* directories) older than 2 minutes and clean them up.
	 */
	public TempCleanupResult checkAndCleanupOrphanMagickTempFiles() {
		Set<Path> dirs = new LinkedHashSet<>();
		dirs.add(Paths.get("/tmp"));
		String javaTmp = System.getProperty("java.io.tmpdir");
		if (javaTmp != null && !javaTmp.trim().isEmpty()) {
			dirs.add(Paths.get(javaTmp));
		}
		List<Path> normalizedDirs = dirs.stream()
				.map(p -> p.toAbsolutePath().normalize())
				.distinct()
				.collect(Collectors.toList());
		return checkAndCleanupOrphanMagickTempFiles(normalizedDirs, ORPHAN_TEMP_MAX_AGE_MS);
	}

	public TempCleanupResult checkAndCleanupOrphanMagickTempFiles(List<Path> directories, long maxAgeMillis) {
		int filesRemoved = 0;
		long bytesRemoved = 0L;
		long largestFileBytes = 0L;
		long cutoffMs = System.currentTimeMillis() - Math.max(0L, maxAgeMillis);

		if (directories != null) {
			for (Path dir : directories) {
				if (dir == null || !Files.isDirectory(dir)) {
					continue;
				}
				try (Stream<Path> entries = Files.list(dir)) {
					List<Path> candidates = entries
							.filter(p -> {
								String name = p.getFileName().toString();
								return name.startsWith("magick-") || name.startsWith("df-magick-");
							})
							.collect(Collectors.toList());

					for (Path candidate : candidates) {
						try {
							long lastModMs = Files.getLastModifiedTime(candidate).toMillis();
							if (lastModMs > cutoffMs) {
								continue;
							}
							long entryBytes = deleteDirectoryRecursively(candidate);
							filesRemoved++;
							bytesRemoved += entryBytes;
							if (entryBytes > largestFileBytes) {
								largestFileBytes = entryBytes;
							}
						} catch (Exception e) {
							logger.warn("Failed to inspect or remove leftover ImageMagick temp entry " + candidate, e);
						}
					}
				} catch (Exception e) {
					logger.warn("Failed to scan temp directory for leftover ImageMagick files: " + dir, e);
				}
			}
		}

		if (filesRemoved > 0) {
			orphanFilesCleanedCount.addAndGet(filesRemoved);
			orphanBytesCleanedTotal.addAndGet(bytesRemoved);
			String msg = String.format(
					"Detected and cleaned %d leftover ImageMagick temp item(s) (reclaimed %.2f MB; largest %.2f MB) — indicates crashed magick conversion(s).",
					filesRemoved, bytesRemoved / (1024.0 * 1024.0), largestFileBytes / (1024.0 * 1024.0));
			logger.error(msg);
			sendRateLimitedAlert(lastCleanupAlertTimestampMs, NotificationLevel.ERROR,
					"Crashed ImageMagick Conversion Cleanup", msg);
		}

		return new TempCleanupResult(filesRemoved, bytesRemoved, largestFileBytes);
	}

	public long getCrashCount() {
		return crashCount.get();
	}

	public long getPreflightRejectionCount() {
		return preflightRejectionCount.get();
	}

	public long getOrphanFilesCleanedCount() {
		return orphanFilesCleanedCount.get();
	}

	public long getOrphanBytesCleanedTotal() {
		return orphanBytesCleanedTotal.get();
	}

	private void recordCrashAndAlert(File source, String reason, long leftoverBytes) {
		long count = crashCount.incrementAndGet();
		String msg = String.format("Image conversion failure #%d for %s: %s (cleaned %.2f MB temp data)",
				count, source != null ? source.getName() : "unknown", reason, leftoverBytes / (1024.0 * 1024.0));
		sendRateLimitedAlert(lastCrashAlertTimestampMs, NotificationLevel.ERROR, "ImageMagick Conversion Failure", msg);
	}

	private void recordPreflightRejectionAndAlert(File source, String reason) {
		long count = preflightRejectionCount.incrementAndGet();
		String msg = String.format("Image conversion preflight rejection #%d for %s: %s",
				count, source != null ? source.getName() : "unknown", reason);
		sendRateLimitedAlert(lastCrashAlertTimestampMs, NotificationLevel.ERROR, "ImageMagick Conversion Failure", msg);
	}

	private void sendRateLimitedAlert(AtomicLong lastTimestamp, NotificationLevel level, String title, String message) {
		if (systemNotifications == null) {
			return;
		}
		long now = System.currentTimeMillis();
		long last = lastTimestamp.get();
		if (now - last >= NOTIFICATION_COOLDOWN_MS && lastTimestamp.compareAndSet(last, now)) {
			try {
				systemNotifications.send(level, title, message);
			} catch (Exception e) {
				logger.warn("Failed to dispatch system notification for ImageUtil: " + e.getMessage());
			}
		}
	}

	private static void moveReplacing(Path source, Path target) throws IOException {
		try {
			Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
		} catch (AtomicMoveNotSupportedException e) {
			Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
		}
	}

	private static void drainBoundedStream(InputStream is, ByteArrayOutputStream out) {
		byte[] buffer = new byte[1024];
		int remaining = MAX_PROCESS_OUTPUT_BYTES;
		try {
			int read;
			while ((read = is.read(buffer)) != -1) {
				if (remaining > 0) {
					int toWrite = Math.min(read, remaining);
					out.write(buffer, 0, toWrite);
					remaining -= toWrite;
				}
			}
		} catch (IOException ignored) {
		}
	}

	private static void joinQuietly(Thread t, long timeoutMs) {
		try {
			t.join(timeoutMs);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private static long deleteDirectoryRecursively(Path path) {
		if (path == null || !Files.exists(path)) {
			return 0L;
		}
		long totalBytes = 0L;
		try {
			if (Files.isDirectory(path)) {
				List<Path> paths;
				try (Stream<Path> walk = Files.walk(path)) {
					paths = walk.sorted(Comparator.reverseOrder()).collect(Collectors.toList());
				}
				for (Path p : paths) {
					try {
						if (Files.isRegularFile(p)) {
							totalBytes += Files.size(p);
						}
						Files.deleteIfExists(p);
					} catch (IOException ignored) {
					}
				}
			} else {
				if (Files.isRegularFile(path)) {
					totalBytes += Files.size(path);
				}
				Files.deleteIfExists(path);
			}
		} catch (IOException ignored) {
		}
		return totalBytes;
	}

}
