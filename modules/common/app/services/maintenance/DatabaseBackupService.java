package services.maintenance;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.SQLException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import javax.inject.Inject;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.io.Files;
import com.google.inject.Singleton;

import datasets.DatasetConnector;
import io.ebean.DB;
import io.ebean.Transaction;
import models.Dataset;
import models.Project;
import models.ds.LinkedDS;
import play.Logger;
import play.libs.Json;
import services.inlets.ScheduledService;

@Singleton
public class DatabaseBackupService implements ScheduledService {

	private final DatasetConnector datasetConnector;

	private final SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
	private final SimpleDateFormat sdfhm = new SimpleDateFormat("yyyyMMdd_HHmm");
	private static final Logger.ALogger logger = Logger.of(DatabaseBackupService.class);

	private final Semaphore backupSemaphore = new Semaphore(1);
	private final Semaphore dbStatsSemaphore = new Semaphore(1);
	private final Semaphore migrationSemaphore = new Semaphore(1);
	private final AtomicBoolean migrationCompleted = new AtomicBoolean(false);

	@Inject
	public DatabaseBackupService(DatasetConnector datasetConnector) {
		this.datasetConnector = datasetConnector;
	}

	/**
	 * Check on startup whether a file-based H2 2.x database (e.g., data/datafoundry.mv.db)
	 * was newly initialized empty while a legacy H2 1.4 database (data/play.mv.db) exists alongside it.
	 */
	public void checkUnmigratedLegacyDatabase() {
		try (Connection conn = DB.getDefault().dataSource().getConnection()) {
			String url = conn.getMetaData().getURL();
			if (url == null || url.contains(":mem:")) {
				return;
			}
			File legacyDbFile = new File("data/play.mv.db");
			if (legacyDbFile.exists() && legacyDbFile.isFile() && Project.find.query().findCount() == 0
					&& models.Person.find.query().findCount() == 0) {
				logger.error("================================================================================");
				logger.error("WARNING: The current H2 2.x database (" + url
						+ ") is empty, while a legacy database file 'data/play.mv.db' exists on disk!");
				logger.error("If you are upgrading from H2 1.4.x, stop the server and run:");
				logger.error("  ./tools/h2-migration/migrate_h2.sh data/play data/datafoundry");
				logger.error("to migrate your existing data into 'data/datafoundry.mv.db'.");
				logger.error("================================================================================");
			}
		} catch (Exception e) {
			logger.debug("Could not check for unmigrated legacy database file.", e);
		}
	}

	@Override
	public void refresh() {
		logger.info("Nightly DB backup, migration and stats run...");
		performBackup(sdf.format(new Date()));
		performDatasetMigration();
		performDatabaseStats(sdf.format(new Date()));
	}

	public void adminBackup() {
		logger.info("Creating on-demand DB backup for admin...");
		performBackup(sdfhm.format(new Date()) + "_admin");
	}

	public void adminDBStats() {
		logger.info("Creating on-demand DB stats for admin...");
		performDatabaseStats(sdfhm.format(new Date()) + "_admin");
	}

	public void adminShutdownCompact() {
		logger.info("Executing on-demand DB shutdown compact for admin...");
		performShutdownCompact();
	}

	public void adminDatasetMigration() {
		logger.info("Executing on-demand dataset schema migration for admin...");
		performDatasetMigration(true);
	}

	public boolean isMigrationCompleted() {
		return migrationCompleted.get();
	}

	public void setMigrationCompleted(boolean completed) {
		this.migrationCompleted.set(completed);
	}

	public void performDatasetMigration() {
		performDatasetMigration(false);
	}

	public void performDatasetMigration(boolean force) {
		if (!force && migrationCompleted.get()) {
			logger.info("Dataset schema migration already completed; skipping nightly run.");
			return;
		}

		if (!migrationSemaphore.tryAcquire()) {
			logger.warn("Dataset schema migration is already in progress.");
			return;
		}

		try {
			logger.info("Running dataset schema migrations...");
			AtomicInteger count = new AtomicInteger();
			List<Dataset> datasets = Dataset.find.all();
			int total = datasets.size();
			for (Dataset d : datasets) {
				try {
					if (d.getRefId() != null && !d.getRefId().isEmpty()) {
						LinkedDS lds = datasetConnector.getDatasetDS(d);
						if (lds != null) {
							lds.migrateDatasetSchema();
						}
					}
				} catch (Exception e) {
					logger.error("Problem migrating schema for dataset " + d.getId() + " (" + d.getRefId() + ")", e);
				}
				int current = count.incrementAndGet();
				if (current % 200 == 0 || current == total) {
					logger.info(current + " of " + total + " dataset tables checked for migration...");
				}
			}
			migrationCompleted.set(true);
			logger.info("Dataset schema migration completed successfully (" + total + " tables checked).");
		} catch (Exception e) {
			logger.error("Problem running dataset schema migrations", e);
		} finally {
			migrationSemaphore.release();
		}
	}

	private void performShutdownCompact() {
		if (!backupSemaphore.tryAcquire()) {
			logger.warn("Database backup or maintenance is already in progress; skipping shutdown compact.");
			return;
		}
		try {
			try (Transaction t = DB.beginTransaction()) {
				Connection conn = t.connection();
				String url = conn.getMetaData().getURL();
				if (url != null && url.contains(":mem:")) {
					logger.error("Database is in-memory (" + url + "). Aborting SHUTDOWN COMPACT to prevent destruction of database contents!");
					return;
				}
				try (CallableStatement cs = conn.prepareCall("SHUTDOWN COMPACT;")) {
					cs.execute();
				}
				t.commit();
				logger.info("Database shutdown compact executed successfully.");
			} catch (SQLException e) {
				logger.error("Database shutdown compact failed.", e);
			}
		} catch (Exception e) {
			logger.error("Problem with admin shutdown compact", e);
		} finally {
			backupSemaphore.release();
		}
	}

	private void performBackup(String dateString) {
		if (!backupSemaphore.tryAcquire()) {
			logger.warn("Database backup is already in progress; skipping.");
			return;
		}
		try {
			// zip db
			try (Transaction t = DB.beginTransaction()) {
				Connection conn = t.connection();
				String dbBackupLocation = "" + dateString + "_db.zip";
				try (CallableStatement csbu = conn.prepareCall("BACKUP TO '" + dbBackupLocation + "';")) {
					csbu.execute();
				}
				logger.info("Database backup: " + new File(dbBackupLocation).getAbsolutePath());
				t.commit();
			} catch (SQLException e) {
				logger.error("Database backup failed.", e);
			}
		} catch (Exception e) {
			logger.error("Problem with admin backup", e);
		} finally {
			backupSemaphore.release();
		}
	}

	private void performDatabaseStats(String dateString) {
		if (!dbStatsSemaphore.tryAcquire()) {
			logger.warn("Database stats collection is already in progress; skipping.");
			return;
		}
		try {
			final ArrayNode an = Json.newArray();
			try {
				final List<Project> projects = Project.find.query().where().eq("frozenProject", false).findList();
				projects.forEach(project -> {

					// don't touch frozen projects here
					if (project.isFrozen()) {
						return;
					}

					ObjectNode on = an.addObject();

					// collect stats for project
					on.put("id", project.getId());
					on.put("name", project.getName());
					on.put("owner", project.getOwner() != null ? project.getOwner().getName() : "");
					on.put("active", project.isActive());
					on.put("participants", project.getParticipants().size());
					on.put("devices", project.getDevices().size());
					on.put("wearables", project.getWearables().size());

					// collect stats for project datasets
					ArrayNode datasets = on.putArray("datasets");
					datasets.addAll(
					        project.getDatasets().stream()
					                .filter(ds -> ds.getRefId() != null && !ds.getRefId().isEmpty())
					                .map(ds -> {
						                LinkedDS lds = datasetConnector.getDatasetDS(ds);
						                return lds.stats();
					                }).collect(Collectors.toSet()));
				});

				// write out stats to a daily file
				String dbBackupLocation = dateString + "_stats.json";
				Files.write(an.toString().getBytes(StandardCharsets.UTF_8), new File(dbBackupLocation));

				// and to a rolling file for stats display
				String currentBackupLocation = "current_stats.json";
				Files.write(an.toString().getBytes(StandardCharsets.UTF_8), new File(currentBackupLocation));
			} catch (IOException e) {
				logger.error("daily database stats", e);
			} catch (Exception e) {
				logger.error("daily database stats", e);
			}
		} catch (Exception e) {
			logger.error("Problem with admin db stats", e);
		} finally {
			dbStatsSemaphore.release();
		}
	}

	@Override
	public void stop() {
	}

}
