package models.ds;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.pekko.stream.QueueOfferResult;
import org.apache.pekko.stream.javadsl.SourceQueueWithComplete;
import org.apache.pekko.util.ByteString;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.ebean.DB;
import io.ebean.Transaction;
import models.Dataset;
import models.sr.Cluster;
import models.sr.Participant;
import models.sr.Wearable;
import play.Logger;
import play.libs.Json;
import services.notifications.Notifications;

public class FitbitDS extends LinkedDS {

	private static final Logger.ALogger logger = Logger.of(FitbitDS.class);

	public FitbitDS(Dataset dataset) {
		super(dataset);
		this.dataTableName = "ds_" + dataset.getRefId() + "_fbds";
	}

	/**
	 * create the actual database for the data
	 * 
	 */
	@Override
	public void createInstance() {
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (java.sql.Statement stmt = connection.createStatement()) {
				stmt.execute("CREATE TABLE IF NOT EXISTS " + dataTableName + " ( " //
						+ "id bigint auto_increment not null," //
						+ "wearable_id bigint not null," //
						+ "user_id varchar(50) not null," //
						+ "ts timestamp not null," //
						+ "pp1 varchar(255)," //
						+ "pp2 varchar(255)," //
						+ "pp3 varchar(255)," //
						+ "data_date bigint," //
						+ "heartrate int," //
						+ "activity varchar(16383)," //
						+ "calories float," //
						+ "steps int," //
						+ "distance float," //
						+ "floors int," //
						+ "elevation float," //
						+ "sleep varchar(10)," //
						+ "weight float," //
						+ "bmi float," //
						+ "fat float," //
						+ "PRIMARY KEY (id) );");
			}

			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in creating dataset table in DB.", e);
		}
	}

	/**
	 * perform database table migration: add bmi and fat columns
	 * 
	 */
	@Override
	public void migrateDatasetSchema() {
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			if (!tableExists(connection, dataTableName)) {
				logger.warn("Dataset table " + dataTableName + " does not exist; skipping schema migration.");
				transaction.commit();
				return;
			}
			DatabaseMetaData dmd = connection.getMetaData();
			try (ResultSet res = dmd.getColumns(null, null, dataTableName.toUpperCase(), "BMI")) {
				if (res.next()) {
					// scheme is ok, do nothing
				} else {
					try (java.sql.Statement stmt = connection.createStatement()) {
						stmt.execute("ALTER TABLE " + dataTableName + " ADD COLUMN IF NOT EXISTS bmi float; "
								+ "ALTER TABLE " + dataTableName + " ADD COLUMN IF NOT EXISTS fat float;");
					}
					logger.info("Applied db table migration for " + dataTableName + ": added column 'BMI' and 'FAT'.");
				}
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in migrating dataset table.", e);
		}
	}

	@Override
	public String[] getSchema() {
		return new String[] { "id", "wearable_id", "user_id", "ts", "pp1", "pp2", "pp3", "data_date", "heartrate",
				"activity", "calories", "steps", "distance", "floors", "elevation", "sleep", "weight", "bmi", "fat" };
	}

	/**
	 * write data to Fitbit dataset table
	 * 
	 * @param wearable
	 * @param scope
	 * @param jn
	 * @param dataDate
	 */
	public void addRecord(Wearable wearable, String scope, JsonNode jn, long dataDate) {
		// insert record
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + dataTableName
					+ " (wearable_id, user_id, ts, pp1, pp2, pp3, data_date, heartrate, activity, calories, steps,"
					+ " distance, floors, elevation, sleep, weight, bmi, fat )"
					+ " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);");) {

				Participant participant = wearable.getClusterParticipant();
				if (participant != null) {
					stmt.setString(2, nss(participant.getId() + "", 50));
					stmt.setString(4,
							nss(wearable.getPublicParameter1() == null
									? (participant.getPublicParameter1() == null ? "" : participant.getPublicParameter1())
									: wearable.getPublicParameter1(), 255));
					stmt.setString(5,
							nss(wearable.getPublicParameter2() == null
									? (participant.getPublicParameter2() == null ? "" : participant.getPublicParameter2())
									: wearable.getPublicParameter2(), 255));
					stmt.setString(6,
							nss(wearable.getPublicParameter3() == null
									? (participant.getPublicParameter3() == null ? "" : participant.getPublicParameter3())
									: wearable.getPublicParameter3(), 255));
				} else {
					stmt.setString(2, nss(wearable.getUserId(), 50));
					stmt.setString(4,
							nss(wearable.getPublicParameter1() == null ? "" : wearable.getPublicParameter1(), 255));
					stmt.setString(5,
							nss(wearable.getPublicParameter2() == null ? "" : wearable.getPublicParameter2(), 255));
					stmt.setString(6,
							nss(wearable.getPublicParameter3() == null ? "" : wearable.getPublicParameter3(), 255));
				}

				stmt.setLong(1, wearable.getId());
				stmt.setTimestamp(3, new Timestamp(new Date().getTime()));
				stmt.setString(7, Long.toString(dataDate));
				stmt.setString(8, scope.equals("heartrate") ? jn.get("value").toString() : "0");
				stmt.setString(9, scope.equals("activity") ? nss(jn.toString(), 16383) : "");
				stmt.setString(10, scope.equals("calories") ? jn.get("value").toString() : "0");
				stmt.setString(11, scope.equals("steps") ? jn.get("value").toString() : "0");
				stmt.setString(12, scope.equals("distance") ? jn.get("value").toString() : "0");
				stmt.setString(13, scope.equals("floors") ? jn.get("value").toString() : "0");
				stmt.setString(14, scope.equals("elevation") ? jn.get("value").toString() : "0");
				stmt.setString(15,
						scope.equals("sleep") ? (jn.has("level") ? nss(jn.get("level").toString(), 10) : "") : "");
				stmt.setString(16, scope.equals("weight") ? jn.get("weight").toString() : "0");
				stmt.setString(17, scope.equals("bmi") ? jn.get("bmi").toString() : "0");
				stmt.setString(18, scope.equals("fat") ? jn.get("fat").toString() : "0");
				stmt.executeUpdate();
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in inserting record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * write data to Fitbit dataset table
	 * 
	 * @param wearable
	 * @param scope
	 * @param jn
	 * @param dataDate
	 */
	public void addEmptyRecord(Wearable wearable, String scope, String emptyContent, long dataDate) {
		// insert record
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + dataTableName
					+ " (wearable_id, user_id, ts, pp1, pp2, pp3, data_date, heartrate, activity, calories, steps,"
					+ " distance, floors, elevation, sleep, weight, bmi, fat )"
					+ " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);");) {

				Participant participant = wearable.getClusterParticipant();
				if (participant != null) {
					stmt.setString(2, nss(participant.getId() + "", 50));
					stmt.setString(4,
							nss(wearable.getPublicParameter1() == null
									? (participant.getPublicParameter1() == null ? "" : participant.getPublicParameter1())
									: wearable.getPublicParameter1(), 255));
					stmt.setString(5,
							nss(wearable.getPublicParameter2() == null
									? (participant.getPublicParameter2() == null ? "" : participant.getPublicParameter2())
									: wearable.getPublicParameter2(), 255));
					stmt.setString(6,
							nss(wearable.getPublicParameter3() == null
									? (participant.getPublicParameter3() == null ? "" : participant.getPublicParameter3())
									: wearable.getPublicParameter3(), 255));
				} else {
					stmt.setString(2, nss(wearable.getUserId(), 50));
					stmt.setString(4,
							nss(wearable.getPublicParameter1() == null ? "" : wearable.getPublicParameter1(), 255));
					stmt.setString(5,
							nss(wearable.getPublicParameter2() == null ? "" : wearable.getPublicParameter2(), 255));
					stmt.setString(6,
							nss(wearable.getPublicParameter3() == null ? "" : wearable.getPublicParameter3(), 255));
				}

				stmt.setLong(1, wearable.getId());
				stmt.setTimestamp(3, new Timestamp(new Date().getTime()));
				stmt.setString(7, Long.toString(dataDate));
				stmt.setString(8, scope.equals("heartrate") ? emptyContent : "0");
				stmt.setString(9, scope.equals("activity") ? nss(emptyContent, 16383) : "");
				stmt.setString(10, scope.equals("calories") ? emptyContent : "0");
				stmt.setString(11, scope.equals("steps") ? emptyContent : "0");
				stmt.setString(12, scope.equals("distance") ? emptyContent : "0");
				stmt.setString(13, scope.equals("floors") ? emptyContent : "0");
				stmt.setString(14, scope.equals("elevation") ? emptyContent : "0");
				stmt.setString(15, scope.equals("sleep") ? nss(emptyContent, 10) : "");
				stmt.setString(16, scope.equals("weight") ? emptyContent : "0");
				stmt.setString(17, scope.equals("bmi") ? emptyContent : "0");
				stmt.setString(18, scope.equals("fat") ? emptyContent : "0");
				stmt.executeUpdate();
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in inserting empty record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * update a record based on new data from the fitbit service
	 * 
	 * @param wearable
	 * @param scope
	 * @param jn
	 * @param dataDate
	 * @param ts
	 */
	public void updateRecord(Wearable wearable, String scope, JsonNode jn, long dataDate) {
		if (scope == null || !scope.matches("^[a-zA-Z0-9_]+$")) {
			return;
		}

		// check against schema (whitelist validation)
		boolean found = false;
		for (String col : getSchema()) {
			if (col.equals(scope)) {
				found = true;
				break;
			}
		}

		if (!found) {
			return;
		}

		int rs = 0;
		// insert record
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("UPDATE " + dataTableName + " SET " + scope
					+ " = ?, ts = ? WHERE wearable_id = ? AND data_date = ?;");) {

				switch (scope) {
				case "sleep":
					stmt.setString(1, jn.has("level") ? nss(jn.get("level").toString(), 10) : "");
					break;
				case "activity":
					stmt.setString(1, nss(jn.toString(), 16383));
					break;
				case "weight":
					stmt.setString(1, jn.has("weight") ? jn.get("weight").toString() : "0");
					break;
				case "bmi":
					stmt.setString(1, jn.has("bmi") ? jn.get("bmi").toString() : "0");
					break;
				case "fat":
					stmt.setString(1, jn.has("fat") ? jn.get("fat").toString() : "0");
					break;
				default:
					stmt.setString(1, jn.has("value") ? jn.get("value").toString() : "0");
				}
				stmt.setTimestamp(2, new Timestamp(new Date().getTime()));
				stmt.setLong(3, wearable.getId());
				stmt.setLong(4, dataDate);
				rs = stmt.executeUpdate();
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in updating record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());

			if (rs <= 0) {
				addRecord(wearable, scope, jn, dataDate);
			}
		}
	}

	/**
	 * update a record based on new data from the fitbit service
	 * 
	 * @param wearable
	 * @param scope
	 * @param jn
	 * @param dataDate
	 * @param ts
	 */
	public void updateEmptyRecord(Wearable wearable, String scope, String emptyContent, long dataDate) {
		if (scope == null || !scope.matches("^[a-zA-Z0-9_]+$")) {
			return;
		}

		// check against schema (whitelist validation)
		boolean found = false;
		for (String col : getSchema()) {
			if (col.equals(scope)) {
				found = true;
				break;
			}
		}

		if (!found) {
			return;
		}

		int rs = 0;
		// insert record
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("UPDATE " + dataTableName + " SET " + scope
					+ " = ?, ts = ? WHERE wearable_id = ? AND data_date = ?;");) {

				if (scope.equals("sleep")) {
					stmt.setString(1, nss(emptyContent, 10));
				} else if (scope.equals("activity")) {
					stmt.setString(1, nss(emptyContent, 16383));
				} else {
					stmt.setString(1, emptyContent);
				}
				stmt.setTimestamp(2, new Timestamp(new Date().getTime()));
				stmt.setLong(3, wearable.getId());
				stmt.setLong(4, dataDate);
				rs = stmt.executeUpdate();
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in updating empty record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());

			if (rs <= 0) {
				addEmptyRecord(wearable, scope, emptyContent, dataDate);
			}
		}
	}

	@Override
	public void export(SourceQueueWithComplete<ByteString> queue, Cluster cluster, long limit, long start, long end) {
		export(queue, cluster != null ? cluster.getWearableList() : null, limit, start, end);
	}

	/**
	 * data download
	 * 
	 * @param queue
	 * @param end
	 * @param start
	 */
	public void export(SourceQueueWithComplete<ByteString> queue, long limit, long start, long end) {
		export(queue, (List<Long>) null, limit, start, end);
	}

	public void export(SourceQueueWithComplete<ByteString> queue, List<Long> wearablesIds, long limit, long start, long end) {
		final String whereClause;
		if (wearablesIds == null) {
			whereClause = timeFilterWhereClause(start, end);
		} else if (wearablesIds.isEmpty()) {
			whereClause = " WHERE 1 = 0 " + timeFilterWhereClause(start, end).replace("WHERE", "AND");
		} else {
			whereClause = " WHERE wearable_id IN ("
					+ wearablesIds.stream().map(l -> l.toString()).collect(Collectors.joining(",")) + ") "
					+ timeFilterWhereClause(start, end).replace("WHERE", "AND");
		}

		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement("SELECT * FROM " + dataTableName
					+ whereClause + " ORDER BY id ASC " + limitExpression(limit) + ";");
					ResultSet rs = stmt.executeQuery();) {

				if (!QueueOfferResult.enqueued().equals(queue.offer(ByteString.fromString("id,wearable_id,user_id,ts,pp1,pp2,pp3,data_date,heartrate,activity"
						+ ",calories,steps,distance,floors,elevation,sleep,weight,bmi,fat\n")).toCompletableFuture().get())) {
					transaction.commit();
					return;
				}

				StringBuilder chunk = new StringBuilder();
				int rowCount = 0;
				while (rs.next()) {
					chunk.append(rs.getLong(1)).append(",");
					chunk.append(rs.getLong(2)).append(",");
					chunk.append(rs.getLong(3)).append(",");
					chunk.append(tsExportFormatter.format(rs.getTimestamp(4))).append(",");
					chunk.append(rs.getString(5)).append(",");
					chunk.append(rs.getString(6)).append(",");
					chunk.append(rs.getString(7)).append(",");
					chunk.append(rs.getString(8)).append(",");
					chunk.append(rs.getInt(9)).append(",");
					chunk.append(rs.getString(10)).append(",");
					chunk.append(rs.getFloat(11)).append(",");
					chunk.append(rs.getInt(12)).append(",");
					chunk.append(rs.getFloat(13)).append(",");
					chunk.append(rs.getInt(14)).append(",");
					chunk.append(rs.getInt(15)).append(",");
					chunk.append(rs.getString(16)).append(",");
					chunk.append(rs.getFloat(17)).append(",");
					chunk.append(rs.getFloat(18)).append(",");
					chunk.append(rs.getFloat(19));
					chunk.append("\n");
					rowCount++;

					if (rowCount >= 256) {
						if (!QueueOfferResult.enqueued().equals(queue.offer(ByteString.fromString(chunk.toString())).toCompletableFuture().get())) {
							chunk.setLength(0);
							break;
						}
						chunk.setLength(0);
						rowCount = 0;
					}
				}

				if (chunk.length() > 0) {
					queue.offer(ByteString.fromString(chunk.toString())).toCompletableFuture().get();
				}
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in exporting dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		queue.complete();
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public ArrayNode retrieveProjected(Cluster cluster, long limit, long start, long end) {

		final String whereClause;
		if (cluster == null) {
			whereClause = timeFilterWhereClause(start, end);
		} else if (cluster.getWearables().isEmpty()) {
			whereClause = " WHERE 1 = 0 " + timeFilterWhereClause(start, end).replace("WHERE", "AND");
		} else {
			whereClause = " WHERE wearable_id IN ("
					+ cluster.getWearables().stream().map(w -> w.getId().toString()).collect(Collectors.joining(","))
					+ ") " + timeFilterWhereClause(start, end).replace("WHERE", "AND");
		}

		List<ObjectNode> objects = new LinkedList<ObjectNode>();
		// export the data
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			try (PreparedStatement stmt = connection.prepareStatement(
					"SELECT id, wearable_id, ts, activity, calories, heartrate, steps, distance, floors, elevation, weight, bmi, fat, sleep, pp1, pp2, pp3 FROM "
							+ dataTableName + whereClause + " ORDER BY id DESC" + limitExpression(limit) + ";");
					ResultSet rs = stmt.executeQuery();) {

				while (rs.next()) {

					// ObjectNode on = result.addObject();
					ObjectNode on = Json.newObject();
					objects.add(on);

					on.put("id", rs.getLong(1));
					on.put("wearable_id", rs.getLong(2));
					on.put("ts", tsExportFormatter.format(rs.getTimestamp(3)));
					on.put("activity", rs.getString(4));
					on.put("calories", rs.getFloat(5));
					on.put("heart_rate", rs.getInt(6));
					on.put("step_count", rs.getInt(7));
					on.put("distance", rs.getFloat(8));
					on.put("floors", rs.getInt(9));
					on.put("elevation", rs.getInt(10));
					on.put("weight", rs.getFloat(11));
					on.put("bmi", rs.getFloat(12));
					on.put("fat", rs.getFloat(13));
					on.put("sleep", rs.getString(14));
					on.put("pp1", rs.getString(15));
					on.put("pp2", rs.getString(16));
					on.put("pp3", rs.getString(17));
				}
			}
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in exporting dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());

		}

		ArrayNode result = Json.newArray();

		// ensure right order comes back to caller
		Collections.reverse(objects);
		objects.stream().forEach(o -> result.add(o));

		return result;
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public boolean hasRecord(Wearable wearable, long timeStart) {
		long timeEnd = timeStart + 86400000l;

		// insert record
		try (Transaction transaction = DB.beginTransaction()) {
			Connection connection = transaction.connection();
			boolean hasRecord;
			try (PreparedStatement stmt = connection.prepareStatement("SELECT id FROM " + dataTableName
					+ " WHERE wearable_id = ? AND data_date >= ? AND data_date <= ?;");) {

				stmt.setLong(1, wearable.getId());
				stmt.setLong(2, timeStart);
				stmt.setLong(3, timeEnd);
				try (ResultSet rs = stmt.executeQuery()) {
					hasRecord = rs.next() ? true : false;
				}
			}
			transaction.commit();
			return hasRecord;
		} catch (Exception e) {
			logger.error("Error in checking for record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
			return false;
		}
	}

	@Override
	public void lastUpdatedSource(Map<Long, Long> sourceUpdates) {
		super.lastUpdatedSource(sourceUpdates, "wearable_id");
	}
}
