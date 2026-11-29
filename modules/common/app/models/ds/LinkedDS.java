package models.ds;

import java.io.FileWriter;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import datasets.DatasetConnector;
import play.cache.SyncCacheApi;

import org.apache.pekko.Done;
import org.apache.pekko.stream.QueueOfferResult;
import org.apache.pekko.stream.javadsl.SourceQueueWithComplete;
import org.apache.pekko.util.ByteString;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.ebean.DB;
import io.ebean.Transaction;
import models.Dataset;
import models.sr.Cluster;
import models.sr.Participant;
import play.Logger;
import play.libs.Json;
import services.outlets.OOCSIStreamOutService;
import services.notifications.Notifications;
import utils.DateUtils;

public abstract class LinkedDS {

	protected final Dataset dataset;
	protected final DateFormat tsExportFormatter = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");
	private final SimpleDateFormat sqlDateTimeParsingFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");

	private static final Logger.ALogger logger = Logger.of(LinkedDS.class);

	protected String dataTableName;
	// column metadata address
	protected static final String TYPE_NAME = "TYPE_NAME";
	protected static final String COLUMN_SIZE = "COLUMN_SIZE";
	// column type
	protected static final String TEXT = "CLOB";
	protected static final String TEXT_H2_V2_CLOB = "CHARACTER LARGE OBJECT";
	protected static final String TEXT_H2_V2_VARCHAR = "CHARACTER VARYING";
	protected static final int LEGACY_VARCHAR_MAX_SIZE = 65_535;
	// limit for simple in-memory generated exports
	protected static final int MAX_ROWS_EXPORT = 10_000;

	protected OOCSIStreamOutService oocsiStreaming;

	public LinkedDS(Dataset ds) {
		this.dataset = ds;
	}

	/**
	 * check whether a TEXT/CLOB column is already migrated across both H2 1.4 ("CLOB")
	 * and H2 2.x ("CHARACTER LARGE OBJECT" or "CHARACTER VARYING" with size > 65535)
	 *
	 * @param res ResultSet positioned at the column row from DatabaseMetaData.getColumns()
	 * @return true if the column already supports unbounded/large text
	 * @throws SQLException
	 */
	protected boolean isTextColumnMigrated(ResultSet res) throws SQLException {
		String typeName = res.getString(TYPE_NAME);
		return TEXT.equals(typeName) || TEXT_H2_V2_CLOB.equals(typeName)
				|| (TEXT_H2_V2_VARCHAR.equals(typeName) && res.getInt(COLUMN_SIZE) > LEGACY_VARCHAR_MAX_SIZE);
	}

	/**
	 * check whether a dataset table currently exists in the database
	 *
	 * @param connection active JDBC connection
	 * @param tableName table name (case-insensitive)
	 * @return true if the table exists
	 * @throws SQLException
	 */
	protected boolean tableExists(Connection connection, String tableName) throws SQLException {
		if (tableName == null || tableName.isEmpty()) {
			return false;
		}
		DatabaseMetaData dmd = connection.getMetaData();
		try (ResultSet rs = dmd.getTables(null, null, tableName.toUpperCase(), new String[] { "TABLE" })) {
			return rs.next();
		}
	}

	/**
	 * migrate a text/data column on {@link #dataTableName} to TEXT if the table exists and the column is not yet
	 * migrated
	 *
	 * @param connection active JDBC connection
	 * @param columnName column name (case-insensitive)
	 * @return true if the column was migrated, false if the table is missing or already migrated
	 * @throws SQLException
	 */
	protected boolean migrateTextColumnIfNeeded(Connection connection, String columnName) throws SQLException {
		if (!tableExists(connection, dataTableName)) {
			logger.warn("Dataset table " + dataTableName + " does not exist; skipping schema migration.");
			return false;
		}
		DatabaseMetaData dmd = connection.getMetaData();
		try (ResultSet res = dmd.getColumns(null, null, dataTableName.toUpperCase(), columnName.toUpperCase())) {
			if (res.next() && isTextColumnMigrated(res)) {
				return false;
			}
		}
		try (Statement stmt = connection.createStatement()) {
			stmt.execute("ALTER TABLE " + dataTableName + " ALTER COLUMN " + columnName + " TEXT;");
		}
		logger.info("Dataset table " + dataTableName + " migrated.");
		return true;
	}

	/**
	 * create raw-file and main-table indexes for media-style datasets if each respective table exists
	 *
	 * @param connection active JDBC connection
	 * @param rawTableName raw files table name (*_mdrf / *_mvrf / *_esrf)
	 * @throws SQLException
	 */
	protected void ensureMediaStyleIndexes(Connection connection, String rawTableName) throws SQLException {
		if (!tableExists(connection, rawTableName)) {
			logger.warn("Dataset table " + rawTableName + " does not exist; skipping schema migration.");
		} else {
			try (Statement stmt = connection.createStatement()) {
				stmt.execute("CREATE INDEX IF NOT EXISTS " + rawTableName + "_pid_ts_idx ON "
						+ rawTableName + " (participant_id, ts);");
				stmt.execute("CREATE INDEX IF NOT EXISTS " + rawTableName + "_fn_idx ON "
						+ rawTableName + " (file_name);");
				stmt.execute("CREATE INDEX IF NOT EXISTS " + rawTableName + "_ts_idx ON "
						+ rawTableName + " (ts);");
			}
		}
		if (!tableExists(connection, dataTableName)) {
			logger.warn("Dataset table " + dataTableName + " does not exist; skipping schema migration.");
		} else {
			try (Statement stmt = connection.createStatement()) {
				stmt.execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_pid_ts_idx ON "
						+ dataTableName + " (participant_id, ts);");
				stmt.execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_ts_idx ON "
						+ dataTableName + " (ts);");
			}
		}
	}

	/**
	 * creates the actual table that holds the data of this dataset
	 * 
	 */
	public abstract void createInstance();

	/**
	 * apply all migrations that this DS needs to align with emerging changes and fixes to the schema
	 * 
	 */
	public void migrateDatasetSchema() {
		// default: do nothing.
	}

	/**
	 * set the streaming out provider
	 * 
	 * @param oocsiStreaming
	 */
	public void setStreamoutService(OOCSIStreamOutService oocsiStreaming) {
		this.oocsiStreaming = oocsiStreaming;
	}

	/**
	 * check active dates for the data set and decide whether this API can be opened or requests can be let pass
	 * 
	 * @return
	 */
	public boolean isActive() {
		return dataset.isActive();
	}

	/**
	 * returns the concrete table name for this dataset
	 * 
	 * @return
	 */
	public String getDataTableName() {
		return dataTableName;
	}

	/**
	 * returns the columns of this datatable as String array
	 * 
	 * @return
	 */
	abstract public String[] getSchema();

	/**
	 * retrieve the dataset data as Json ArrayNode
	 * 
	 * @param cluster
	 * @param limit
	 * @param start
	 * @param end
	 * @return
	 */
	abstract public ArrayNode retrieveProjected(Cluster cluster, long limit, long start, long end);

	/**
	 * export the dataset data as JSON array to a given file writer;
	 * 
	 * NOTE: this is supposed to be overridden by dataset types with potentially a LOT of data, i.e., the TimeseriesDS
	 * 
	 * @param fileWriter
	 * @param cluster
	 * @param limit
	 * @param start
	 * @param end
	 */
	public void exportProjectedToFile(FileWriter fileWriter, Cluster cluster, long limit, long start, long end) {
		try {
			fileWriter.write(retrieveProjected(cluster, limit, start, end).toString());
			fileWriter.close();
		} catch (IOException e) {
		}
	}

	/**
	 * export the dataset data as CSV to a given file writer
	 * 
	 * @param fileWriter
	 * @param cluster
	 * @param limit
	 * @param start
	 * @param end
	 */
	public void exportToFile(FileWriter fileWriter, Cluster cluster, long limit, long start, long end) {
		export(new SourceQueueWithComplete<ByteString>() {

			@Override
			public CompletionStage<QueueOfferResult> offer(ByteString elem) {
				try {
					fileWriter.write(new String(elem.toArray()));
				} catch (IOException e) {
				}
				return CompletableFuture.completedFuture(QueueOfferResult.enqueued());
			}

			@Override
			public CompletionStage<Done> watchCompletion() {
				return CompletableFuture.completedFuture(Done.done());
			}

			@Override
			public void fail(Throwable ex) {
			}

			@Override
			public void complete() {
			}
		}, cluster, limit, start, end);

		try {
			fileWriter.close();
		} catch (IOException e) {
		}
	}

	/**
	 * export CSV data from this dataset
	 * 
	 * @param queue
	 * @param cluster_id
	 * @param limit
	 * @param start
	 * @param end
	 */
	abstract public void export(SourceQueueWithComplete<ByteString> queue, Cluster cluster, long limit, long start,
			long end);

	/**
	 * retrieve a data for the dataset activity to allows for a timeseries visualisation
	 * 
	 * @param sourceActor
	 */
	public void timeseries(SourceQueueWithComplete<ByteString> queue) {

		SyncCacheApi cache = DatasetConnector.getCache();
		String cacheKey = (dataTableName != null) ? "table_vis_" + dataTableName : null;
		if (cache != null && cacheKey != null) {
			Optional<String> cached = cache.get(cacheKey);
			if (cached.isPresent()) {
				try {
					queue.offer(ByteString.fromString(cached.get())).toCompletableFuture().get();
				} catch (InterruptedException | ExecutionException e) {
					logger.error("Error in streaming cached timeseries.", e);
				}
				queue.complete();
				return;
			}
		}

		StringBuilder output = new StringBuilder();
		output.append("day,events,\n");

		// export timeseries data
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();

			if (dataset.getCreation().toInstant().plus(30, ChronoUnit.DAYS).isBefore(Instant.now())) {
				// use day resolution for timeseries output
				try (PreparedStatement stmt = connection
						.prepareStatement("SELECT TRUNCATE(ts) AS ts_day, count(*) as events FROM " + dataTableName
								+ " GROUP BY ts_day ORDER BY ts_day ASC;");
						ResultSet rs = stmt.executeQuery();) {
					while (rs.next()) {
						output.append(rs.getTimestamp(1).toString().substring(0, 10)).append(",");
						output.append(rs.getLong(2)).append(",\n");
					}
				}
			} else {
				// use hour resolution for timeseries output
				try (PreparedStatement stmt = connection.prepareStatement(
						"SELECT PARSEDATETIME(FORMATDATETIME(ts, 'yyyy-MM-dd HH'), 'yyyy-MM-dd HH') AS ts_day, count(*) as events FROM "
								+ dataTableName + " GROUP BY ts_day ORDER BY ts_day ASC LIMIT 200;");
						ResultSet rs = stmt.executeQuery();) {
					while (rs.next()) {
						output.append(tsExportFormatter.format(rs.getTimestamp(1))).append(",");
						output.append(rs.getLong(2)).append(",\n");
					}
				}
			}

			transaction.commit();

			String csvData = output.toString();
			if (cache != null && cacheKey != null) {
				cache.set(cacheKey, csvData, 300);
			}

			queue.offer(ByteString.fromString(csvData)).toCompletableFuture().get();
		} catch (InterruptedException | ExecutionException e) {
			logger.error("Error in exporting timeseries.", e);
		} catch (Exception e) {
			logger.error("Error in exporting timeseries.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		queue.complete();
	}

	public void dropTable() {
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("DROP TABLE IF EXISTS " + dataTableName + ";")) {
				stmt.execute();
			}
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in dropping database table.", e);
		}
	}

	/**
	 * return stats for this DS connector (for administration)
	 * 
	 * @return
	 */
	public ObjectNode stats() {

		ObjectNode result = Json.newObject();
		result.put("id", dataset.getId());
		result.put("name", dataset.getName());
		result.put("type", dataset.getDsType().toString());
		result.put("color", dataset.getDsType().toColor());
		result.put("refId", dataset.getRefId());

		// export timeseries data
		long totalItemCount = 0;
		long lastWeekItemCount = 0;
		long thisWeekItemCount = 0;
		String lastItem = "";
		if (dataTableName != null && dataset.getRefId() != null && !dataset.getRefId().isEmpty()) {
			try (Transaction transaction = DB.beginTransaction()) {
				Connection connection = transaction.connection();
				if (!tableExists(connection, dataTableName)) {
					logger.warn("Dataset table " + dataTableName + " does not exist; skipping stats.");
				} else {
					// all items
					try (PreparedStatement stmt = connection
							.prepareStatement("SELECT count(*) as items FROM " + dataTableName + ";");
							ResultSet rs = stmt.executeQuery();) {
						if (rs.next()) {
							totalItemCount = rs.getLong(1);
						}
					}

					// last week items
					try (PreparedStatement stmt = connection.prepareStatement(
							"SELECT count(*) as items FROM " + dataTableName + " WHERE ts >= ? AND ts < ?;");) {
						stmt.setTimestamp(1, new Timestamp(DateUtils.moveDays(new Date(), -14).getTime()));
						stmt.setTimestamp(2, new Timestamp(DateUtils.moveDays(new Date(), -7).getTime()));
						try (ResultSet rs = stmt.executeQuery()) {
							if (rs.next()) {
								lastWeekItemCount = rs.getLong(1);
							}
						}
					}

					// this week items
					try (PreparedStatement stmt = connection.prepareStatement(
							"SELECT MAX(ts) AS ts, count(*) as items FROM " + dataTableName + " WHERE ts >= ?;");) {
						stmt.setTimestamp(1, new Timestamp(DateUtils.moveDays(new Date(), -7).getTime()));
						try (ResultSet rs = stmt.executeQuery()) {
							if (rs.next()) {
								Timestamp timestamp = rs.getTimestamp(1);
								if (timestamp != null) {
									lastItem = tsExportFormatter.format(timestamp);
								}
								thisWeekItemCount = rs.getLong(2);
							}
						}
					}
				}
				transaction.commit();
			} catch (Exception e) {
				logger.error("Error in retrieving stats.", e);
				Notifications.call("Exception", e.getLocalizedMessage());
			}
		}

		result.put("items", totalItemCount);
		result.put("thisweek", thisWeekItemCount);
		result.put("lastweek", lastWeekItemCount);
		result.put("lastItem", lastItem);

		return result;
	}

	/**
	 * reset the dataset
	 * 
	 * @return
	 */
	public void resetDataset() {
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("TRUNCATE TABLE " + dataTableName + ";")) {
				stmt.execute();
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in resetting dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * selective delete from the dataset
	 * 
	 * @param columnName
	 * @param value
	 * @return
	 */
	public int selectiveDelete(String columnName, String value) {
		if (columnName == null || !columnName.matches("^[a-zA-Z0-9_]+$")) {
			return 0;
		}

		// check against schema (whitelist validation)
		boolean found = false;
		for (String col : getSchema()) {
			if (col.equals(columnName)) {
				found = true;
				break;
			}
		}

		if (!found) {
			return 0;
		}

		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			int rows;
			try (PreparedStatement stmt = connection
					.prepareStatement("DELETE FROM " + dataTableName + " WHERE " + columnName + " = ?;")) {
				stmt.setString(1, value);
				rows = stmt.executeUpdate();
			}
			transaction.commit();
			return rows;
		} catch (SQLException e) {
			logger.error("Error in selective delete from dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
			return -1;
		}
	}

	/**
	 * selective delete from the dataset by time
	 * 
	 * @param start
	 * @param end
	 * @return
	 */
	public int selectiveDeleteByTime(long start, long end) {
		if (start < 0 && end < 0) {
			return 0;
		}

		String whereClause = timeFilterWhereClause(start, end);
		if (whereClause.isEmpty()) {
			return 0;
		}

		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			int rows;
			try (PreparedStatement stmt = connection
					.prepareStatement("DELETE FROM " + dataTableName + whereClause + ";")) {
				rows = stmt.executeUpdate();
			}
			transaction.commit();
			return rows;
		} catch (SQLException e) {
			logger.error("Error in selective delete by time from dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
			return -1;
		}
	}

	protected final String timeFilterWhereClause(long start, long end) {
		if (start > -1l && end > -1l) {
			return " WHERE ts >= " + tlsf(start) + " AND ts < " + tlsf(end);
		} else if (start > -1l) {
			return " WHERE ts >= " + tlsf(start);
		} else if (end > -1l) {
			return " WHERE ts < " + tlsf(end);
		} else {
			return "";
		}
	}

	protected final String limitExpression(long limit) {
		return limit > -1L ? (" LIMIT " + limit + " ") : "";
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

	private final String tlsf(long epochMillis) {
		return "PARSEDATETIME('" + sqlDateTimeParsingFormat.format(new Date(epochMillis)) + "','"
				+ sqlDateTimeParsingFormat.toPattern() + "')";
	}

	/**
	 * format / escape string for CSV output
	 */
	protected final String cf(String s) {
		return utils.StringUtils.cf(s);
	}

	/**
	 * null safe string with maximum length restriction
	 */
	protected final String nss(String s, int maxLength) {
		String string = s != null ? s : "";
		if (string.length() > maxLength) {
			string = string.substring(0, maxLength);
		}
		return string;
	}

	/**
	 * null safe string
	 */
	protected final String nss(String s) {
		return s != null ? s : "";
	}

	abstract public void lastUpdatedSource(Map<Long, Long> sourceUpdates);

	protected void lastUpdatedSource(Map<Long, Long> sourceUpdates, String resourceColumnName) {
		if (resourceColumnName == null || !resourceColumnName.matches("^[a-zA-Z0-9_]+$")) {
			return;
		}

		// check against schema (whitelist validation)
		boolean found = false;
		for (String col : getSchema()) {
			if (col.equals(resourceColumnName)) {
				found = true;
				break;
			}
		}

		if (!found) {
			return;
		}

		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("SELECT " + resourceColumnName + ", MAX(ts) FROM "
					+ dataTableName + " GROUP BY " + resourceColumnName + ";");
					ResultSet rs = stmt.executeQuery();) {
				while (rs.next()) {
					Long source_id = rs.getLong(1);
					if (sourceUpdates.containsKey(source_id)) {
						long newValue = rs.getTimestamp(2).getTime();
						sourceUpdates.compute(source_id, (k, v) -> v < newValue ? newValue : v);
					}
				}
			}

			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving last updates from dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in exporting last updates from dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * Batch-load participants by ids; unknown/invalid ids or non-positive ids map to null,
	 * matching find.byId semantics.
	 *
	 * @param ids collection of participant ids
	 * @return map from id to Participant
	 */
	public static Map<Long, Participant> loadParticipants(Collection<Long> ids) {
		if (ids == null || ids.isEmpty()) {
			return Collections.emptyMap();
		}
		Set<Long> validIds = new LinkedHashSet<>();
		for (Long id : ids) {
			if (id != null && id > 0) {
				validIds.add(id);
			}
		}
		if (validIds.isEmpty()) {
			return Collections.emptyMap();
		}

		Map<Long, Participant> map = new HashMap<>();
		List<Long> idList = new ArrayList<>(validIds);
		int chunkSize = 500;
		for (int i = 0; i < idList.size(); i += chunkSize) {
			List<Long> chunk = idList.subList(i, Math.min(i + chunkSize, idList.size()));
			List<Participant> found = Participant.find.query().where().idIn(chunk).findList();
			for (Participant p : found) {
				if (p != null && p.getId() != null) {
					map.put(p.getId(), p);
				}
			}
		}
		return map;
	}
}
