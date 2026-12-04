package services.maintenance;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.inject.Inject;
import javax.inject.Provider;
import javax.inject.Singleton;

import com.typesafe.config.Config;

import io.ebean.DB;
import play.Logger;
import play.api.db.evolutions.ApplicationEvolutions;
import play.inject.ApplicationLifecycle;
import services.api.ai.LocalModelMetadata;
import services.api.ai.UnmanagedAIApiService;
import services.inlets.OOCSIService;
import services.notifications.NotificationRecord;
import services.notifications.Notifications;
import utils.concurrent.DatabaseExecutionContext;
import utils.conf.ConfigurationUtils;

/**
 * Provides cached single-flight readiness checks and admin diagnostics without
 * exposing sensitive internals or overloading the database connection pool.
 */
@Singleton
public class HealthCheckService {

	private static final Logger.ALogger logger = Logger.of(HealthCheckService.class);

	static final long CACHE_TTL_MS = 3_000L;
	static final long CHECK_TIMEOUT_MS = 1_500L;
	static final int DB_QUERY_TIMEOUT_SECONDS = 1;

	public record ReadinessStatus(
			boolean ready,
			boolean shuttingDown,
			boolean evolutionsUpToDate,
			boolean databaseUp,
			long databaseLatencyMs,
			boolean storageWritable,
			String storagePath,
			long checkedAtMs) {
	}

	public record AdminHealthSnapshot(
			ReadinessStatus readiness,
			boolean aiConfigured,
			boolean aiOnline,
			String aiStatus,
			int aiConsecutiveFailures,
			boolean aiTextToText,
			boolean aiTextToImage,
			boolean aiImageToImage,
			boolean aiImageEdit,
			boolean aiStt,
			boolean aiSttRealtime,
			boolean aiTts,
			boolean oocsiConfigured,
			boolean oocsiConnected,
			long oocsiLastPingAgeMs,
			boolean datasetMigrationCompleted,
			long jvmHeapUsedBytes,
			long jvmHeapMaxBytes,
			long jvmUptimeMs,
			java.util.List<NotificationRecord> recentNotifications) {
	}

	public record DbProbeResult(boolean up, long latencyMs) {
	}

	private final Config configuration;
	private final Provider<ApplicationEvolutions> evolutionsProvider;
	private final DatabaseExecutionContext databaseExecutionContext;
	private final Provider<LocalModelMetadata> localModelMetadataProvider;
	private final Provider<UnmanagedAIApiService> aiApiServiceProvider;
	private final Provider<OOCSIService> oocsiServiceProvider;
	private final Provider<DatabaseBackupService> databaseBackupServiceProvider;

	private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
	private final AtomicReference<Boolean> lastLoggedReadyState = new AtomicReference<>(null);
	private final Object refreshLock = new Object();
	private volatile ReadinessStatus cachedReadiness;
	private CompletableFuture<ReadinessStatus> inFlightReadiness;

	@Inject
	public HealthCheckService(
			Config configuration,
			Provider<ApplicationEvolutions> evolutionsProvider,
			ApplicationLifecycle lifecycle,
			DatabaseExecutionContext databaseExecutionContext,
			Provider<LocalModelMetadata> localModelMetadataProvider,
			Provider<UnmanagedAIApiService> aiApiServiceProvider,
			Provider<OOCSIService> oocsiServiceProvider,
			Provider<DatabaseBackupService> databaseBackupServiceProvider) {
		this.configuration = configuration;
		this.evolutionsProvider = evolutionsProvider;
		this.databaseExecutionContext = databaseExecutionContext;
		this.localModelMetadataProvider = localModelMetadataProvider;
		this.aiApiServiceProvider = aiApiServiceProvider;
		this.oocsiServiceProvider = oocsiServiceProvider;
		this.databaseBackupServiceProvider = databaseBackupServiceProvider;

		if (lifecycle != null) {
			lifecycle.addStopHook(() -> {
				markShuttingDown();
				return CompletableFuture.completedFuture(null);
			});
		}
	}

	public boolean isShuttingDown() {
		return shuttingDown.get();
	}

	public void markShuttingDown() {
		if (shuttingDown.compareAndSet(false, true)) {
			logger.info("HealthCheckService marked shutting down; readiness probes will return 503.");
		}
	}

	/**
	 * Returns cached readiness status when fresh, coalescing concurrent cache
	 * misses into a single bounded probe to protect the fixed HikariCP pool.
	 */
	public CompletableFuture<ReadinessStatus> checkReadiness() {
		if (shuttingDown.get()) {
			return CompletableFuture.completedFuture(new ReadinessStatus(
					false, true, false, false, -1L, false, resolveUploadDirectory(), System.currentTimeMillis()));
		}

		ReadinessStatus cached = cachedReadiness;
		long now = System.currentTimeMillis();
		if (cached != null && !cached.shuttingDown() && (now - cached.checkedAtMs()) < CACHE_TTL_MS) {
			return CompletableFuture.completedFuture(cached);
		}

		synchronized (refreshLock) {
			cached = cachedReadiness;
			now = System.currentTimeMillis();
			if (cached != null && !cached.shuttingDown() && (now - cached.checkedAtMs()) < CACHE_TTL_MS) {
				return CompletableFuture.completedFuture(cached);
			}
			if (inFlightReadiness == null || inFlightReadiness.isDone()) {
				inFlightReadiness = executeReadinessProbe();
			}
			return inFlightReadiness;
		}
	}

	public CompletableFuture<AdminHealthSnapshot> getAdminSnapshot() {
		return checkReadiness().thenApply(readiness -> {
			boolean aiConfigured = configuration != null
					&& ConfigurationUtils.checkConfiguration(configuration, ConfigurationUtils.DF_AI_BASEURL);
			UnmanagedAIApiService aiService = safeGet(aiApiServiceProvider);
			LocalModelMetadata modelMeta = safeGet(localModelMetadataProvider);

			Boolean probeReachable = (aiConfigured && aiService != null) ? aiService.getLastProbeReachable() : null;
			boolean aiOnline = aiConfigured && Boolean.TRUE.equals(probeReachable);
			String aiStatus;
			if (!aiConfigured) {
				aiStatus = "unconfigured";
			} else if (Boolean.TRUE.equals(probeReachable)) {
				aiStatus = "online";
			} else if (Boolean.FALSE.equals(probeReachable)) {
				aiStatus = "offline";
			} else {
				aiStatus = "probing";
			}
			int aiConsecutiveFailures = aiService != null ? aiService.getConsecutiveFailures() : 0;

			boolean oocsiConfigured = configuration != null
					&& ConfigurationUtils.checkConfiguration(configuration, ConfigurationUtils.DF_OOCSI_SERVER);
			OOCSIService oocsi = safeGet(oocsiServiceProvider);
			boolean oocsiConnected = oocsiConfigured && oocsi != null && oocsi.isConnected();
			long oocsiPingAge = oocsi != null ? oocsi.getLastMetricsPingAgeMs() : -1L;

			DatabaseBackupService backupService = safeGet(databaseBackupServiceProvider);
			boolean migrationDone = backupService != null && backupService.isMigrationCompleted();

			Runtime rt = Runtime.getRuntime();
			long heapUsed = rt.totalMemory() - rt.freeMemory();
			long heapMax = rt.maxMemory();
			long uptime = ManagementFactory.getRuntimeMXBean().getUptime();
			java.util.List<NotificationRecord> recentNotifications = Notifications.getRecentNotifications();

			return new AdminHealthSnapshot(
					readiness,
					aiConfigured,
					aiOnline,
					aiStatus,
					aiConsecutiveFailures,
					modelMeta != null && modelMeta.isTextToTextAvailable(),
					modelMeta != null && modelMeta.isTextToImageAvailable(),
					modelMeta != null && modelMeta.isImageToImageAvailable(),
					modelMeta != null && modelMeta.isImageEditAvailable(),
					modelMeta != null && modelMeta.isSpeechToTextAvailable(),
					modelMeta != null && modelMeta.isSpeechToTextRealtimeAvailable(),
					modelMeta != null && modelMeta.isTextToSpeechAvailable(),
					oocsiConfigured,
					oocsiConnected,
					oocsiPingAge,
					migrationDone,
					heapUsed,
					heapMax,
					uptime,
					recentNotifications != null ? recentNotifications : java.util.Collections.emptyList());
		});
	}

	private CompletableFuture<ReadinessStatus> executeReadinessProbe() {
		CompletableFuture<ReadinessStatus> probe = CompletableFuture.supplyAsync(
				this::runProbeBlocking,
				databaseExecutionContext);

		return probe.orTimeout(CHECK_TIMEOUT_MS, TimeUnit.MILLISECONDS)
				.exceptionally(ex -> {
					ReadinessStatus failed = new ReadinessStatus(
							false,
							shuttingDown.get(),
							false,
							false,
							-1L,
							false,
							resolveUploadDirectory(),
							System.currentTimeMillis());
					cachedReadiness = failed;
					logTransitionIfChanged(failed, ex.getMessage());
					return failed;
				})
				.thenApply(status -> {
					if (shuttingDown.get() && status.ready()) {
						return new ReadinessStatus(
								false,
								true,
								status.evolutionsUpToDate(),
								status.databaseUp(),
								status.databaseLatencyMs(),
								status.storageWritable(),
								status.storagePath(),
								status.checkedAtMs());
					}
					return status;
				});
	}

	private ReadinessStatus runProbeBlocking() {
		boolean shutdownNow = shuttingDown.get();
		boolean evolutionsOk = isEvolutionsUpToDate();
		DbProbeResult dbResult = probeDatabase();
		String uploadDir = resolveUploadDirectory();
		boolean storageOk = isUploadDirectoryWritable(uploadDir);

		boolean ready = !shutdownNow && evolutionsOk && dbResult.up() && storageOk;
		ReadinessStatus status = new ReadinessStatus(
				ready,
				shutdownNow,
				evolutionsOk,
				dbResult.up(),
				dbResult.latencyMs(),
				storageOk,
				uploadDir,
				System.currentTimeMillis());
		cachedReadiness = status;
		logTransitionIfChanged(status, null);
		return status;
	}

	protected boolean isEvolutionsUpToDate() {
		try {
			ApplicationEvolutions evolutions = safeGet(evolutionsProvider);
			return evolutions != null && evolutions.upToDate();
		} catch (Throwable t) {
			return false;
		}
	}

	protected DbProbeResult probeDatabase() {
		long startNs = System.nanoTime();
		try (Connection conn = DB.getDefault().dataSource().getConnection();
				PreparedStatement ps = conn.prepareStatement("SELECT 1")) {
			ps.setQueryTimeout(DB_QUERY_TIMEOUT_SECONDS);
			try (ResultSet rs = ps.executeQuery()) {
				boolean hasRow = rs.next();
				long latencyMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs));
				return new DbProbeResult(hasRow, latencyMs);
			}
		} catch (Throwable t) {
			long latencyMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs));
			logger.debug("Readiness DB probe failed", t);
			return new DbProbeResult(false, latencyMs);
		}
	}

	protected String resolveUploadDirectory() {
		if (configuration != null && configuration.hasPath(ConfigurationUtils.DF_UPLOAD_DIR)) {
			String configured = configuration.getString(ConfigurationUtils.DF_UPLOAD_DIR);
			if (configured != null && !configured.trim().isEmpty()) {
				return configured.trim();
			}
		}
		return "data/";
	}

	protected boolean isUploadDirectoryWritable(String uploadDir) {
		try {
			Path path = Paths.get(uploadDir).toAbsolutePath().normalize();
			if (Files.exists(path)) {
				return Files.isDirectory(path) && Files.isWritable(path);
			}
			Path parent = path.getParent();
			return parent != null && Files.isDirectory(parent) && Files.isWritable(parent);
		} catch (Throwable t) {
			return false;
		}
	}

	private void logTransitionIfChanged(ReadinessStatus status, String errorMessage) {
		Boolean previous = lastLoggedReadyState.getAndSet(status.ready());
		if (previous == null) {
			if (!status.ready()) {
				logger.warn("Readiness check failed on initial probe (evolutions={}, db={}, storage={}, error={})",
						status.evolutionsUpToDate(), status.databaseUp(), status.storageWritable(), errorMessage);
			}
		} else if (previous.booleanValue() != status.ready()) {
			if (status.ready()) {
				logger.info("Readiness recovered (dbLatencyMs={})", status.databaseLatencyMs());
			} else {
				logger.warn("Readiness degraded to unavailable (shuttingDown={}, evolutions={}, db={}, storage={}, error={})",
						status.shuttingDown(), status.evolutionsUpToDate(), status.databaseUp(),
						status.storageWritable(), errorMessage);
			}
		}
	}

	private static <T> T safeGet(Provider<T> provider) {
		if (provider == null) {
			return null;
		}
		try {
			return provider.get();
		} catch (Throwable t) {
			return null;
		}
	}
}
