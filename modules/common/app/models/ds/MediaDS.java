package models.ds;

import java.io.File;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.pekko.stream.QueueOfferResult;
import org.apache.pekko.stream.javadsl.SourceQueueWithComplete;
import org.apache.pekko.util.ByteString;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.typesafe.config.Config;

import io.ebean.DB;
import io.ebean.Transaction;
import models.Dataset;
import models.sr.Cluster;
import models.sr.Participant;
import models.vm.TimedAnnotatedMedia;
import models.vm.TimedMedia;
import play.Logger;
import play.libs.Json;
import play.mvc.Http.Request;
import services.outlets.OOCSIStreamOutService;
import services.notifications.Notifications;
import utils.DataUtils;

public class MediaDS extends CompleteDS {

	private static final Logger.ALogger logger = Logger.of(MediaDS.class);
	private final String dataTableNameRawFiles;

	public MediaDS(Dataset dataset, Config config) {
		super(dataset, config);
		this.dataTableName = "ds_" + dataset.getRefId() + "_md";
		this.dataTableNameRawFiles = "ds_" + dataset.getRefId() + "_mdrf";
	}

	@Override
	public void createInstance() {

		// raw data files: _mdrf

		// id bigint auto_increment not null,
		// participant_id bigint,
		// file_name varchar(255),
		// description varchar(255),
		// status varchar(20),
		// ts timestamp

		// create the database for the raw data files
		try (Transaction transaction = DB.beginTransaction(); Connection connection = transaction.connection();) {
			// use raw JDBC
			connection.createStatement().execute("CREATE TABLE IF NOT EXISTS " + dataTableNameRawFiles
					+ " ( id bigint auto_increment not null," + "participant_id bigint," + "file_name varchar(255),"
					+ "description varchar(255)," + "status varchar(20)," + "ts timestamp," + "PRIMARY KEY (id) );");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_pid_ts_idx ON "
					+ dataTableNameRawFiles + " (participant_id, ts);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_fn_idx ON "
					+ dataTableNameRawFiles + " (file_name);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_ts_idx ON "
					+ dataTableNameRawFiles + " (ts);");
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in creating dataset table in DB.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		// structured data: _md

		// id bigint auto_increment not null,
		// participant_id bigint,
		// ts timestamp,
		// link varchar(255),
		// mediatype varchar(31),
		// description varchar(255),
		// pp1 varchar(255),
		// pp2 varchar(255),
		// pp3 varchar(255)

		// create the actual database for the data
		try (Transaction transaction = DB.beginTransaction(); Connection connection = transaction.connection();) {
			// use raw JDBC
			connection.createStatement()
					.execute("CREATE TABLE IF NOT EXISTS " + dataTableName + " ( id bigint auto_increment not null,"
							+ "participant_id bigint," + "ts timestamp," + "link varchar(255),"
							+ "mediatype varchar(31)," + "description varchar(255)," + "pp1 varchar(255),"
							+ "pp2 varchar(255)," + "pp3 varchar(255)," + "PRIMARY KEY (id) );");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_pid_ts_idx ON "
					+ dataTableName + " (participant_id, ts);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_ts_idx ON "
					+ dataTableName + " (ts);");

			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in creating dataset table in DB.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	@Override
	public void migrateDatasetSchema() {
		try (Transaction transaction = DB.beginTransaction(); Connection connection = transaction.connection();) {
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_pid_ts_idx ON "
					+ dataTableNameRawFiles + " (participant_id, ts);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_fn_idx ON "
					+ dataTableNameRawFiles + " (file_name);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableNameRawFiles + "_ts_idx ON "
					+ dataTableNameRawFiles + " (ts);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_pid_ts_idx ON "
					+ dataTableName + " (participant_id, ts);");
			connection.createStatement().execute("CREATE INDEX IF NOT EXISTS " + dataTableName + "_ts_idx ON "
					+ dataTableName + " (ts);");
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in migrating MediaDS schema", e);
		}
	}

	@Override
	public String[] getSchema() {
		return new String[] { "id", "participant_id", "ts", "link", "mediatype", "description", "pp1", "pp2", "pp3" };
	}

	public void addRecord(Participant participant, String fileName, String description, Date ts, String status) {
		if (participant == null) {
			participant = Participant.EMPTY_PARTICIPANT;
		}

		// insert record
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + dataTableNameRawFiles
						+ " ( participant_id, file_name, description, status, ts )" + " VALUES (?, ?, ?, ?, ?);");) {

			stmt.setLong(1, participant.getId());
			stmt.setString(2, nss(fileName, 255));
			stmt.setString(3, nss(description, 255));
			stmt.setString(4, nss(status, 20));
			stmt.setTimestamp(5, new Timestamp(ts.getTime()));
			stmt.executeUpdate();
			transaction.commit();

			// post update on OOCSI
			oocsiStreaming.datasetUpdate(dataset,
					OOCSIStreamOutService.map().put("operation", "add").put("filename", nss(fileName, 255))
							.put("description", nss(description, 255))
							.put("participant_id", nss(participant.getRefId(), 32)).build());
		} catch (Exception e) {
			logger.error("Error in inserting record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	public void importFileContents(Participant participant, String link, String mediatype, String description,
			Date ts) {

		// insert record
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + dataTableName
						+ " ( participant_id, ts, link, mediatype, description, pp1, pp2, pp3 )"
						+ " VALUES (?, ?, ?, ?, ?, ?, ?, ?);");) {

			stmt.setLong(1, participant != null ? participant.getId() : -1);
			stmt.setTimestamp(2, new Timestamp(ts.getTime()));
			stmt.setString(3, nss(link, 255));
			stmt.setString(4, nss(mediatype, 31));
			stmt.setString(5, nss(description, 255));
			stmt.setString(6, nss(participant != null ? participant.getPublicParameter1() : "", 255));
			stmt.setString(7, nss(participant != null ? participant.getPublicParameter2() : "", 255));
			stmt.setString(8, nss(participant != null ? participant.getPublicParameter3() : "", 255));
			stmt.executeUpdate();
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in importing file contents.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	public void importFileContents(Participant participant, Dataset ds, String fileName, Request url, String mediatype,
			String description, Date ts) {

		String link = controllers.api.routes.MediaDSController.image(ds.getId(), fileName).absoluteURL(url, true);

		// insert record
		try (Transaction transaction = DB.beginTransaction(); Connection connection = transaction.connection();) {

			// use raw JDBC
			PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + dataTableName
					+ " ( participant_id, ts, link, mediatype, description, pp1, pp2, pp3 )"
					+ " VALUES (?, ?, ?, ?, ?, ?, ?, ?);");
			stmt.setLong(1, participant != null ? participant.getId() : -1);
			stmt.setTimestamp(2, new Timestamp(ts.getTime()));
			stmt.setString(3, nss(link, 255));
			stmt.setString(4, nss(mediatype, 31));
			stmt.setString(5, nss(description, 255));
			stmt.setString(6, nss(participant != null ? participant.getPublicParameter1() : "", 255));
			stmt.setString(7, nss(participant != null ? participant.getPublicParameter2() : "", 255));
			stmt.setString(8, nss(participant != null ? participant.getPublicParameter3() : "", 255));
			stmt.executeUpdate();
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in importing file contents.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	@Override
	public void deleteRecord(String file_name) {

		// delete record
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmtRaw = connection
						.prepareStatement("DELETE FROM " + dataTableNameRawFiles + " WHERE file_name LIKE ?;");
				PreparedStatement stmtFull = connection
						.prepareStatement("DELETE FROM " + dataTableName + " WHERE link LIKE ?;");) {

			stmtRaw.setString(1, file_name);
			stmtRaw.executeUpdate();

			stmtFull.setString(1, "%" + file_name);
			stmtFull.executeUpdate();

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in deleting a record from dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	@Override
	public void deleteRecord(Long fileId) {

		// delete record
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("DELETE FROM " + dataTableNameRawFiles + " WHERE id = ?;");) {

			stmt.setLong(1, fileId);
			stmt.executeUpdate();

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in deleting a record from dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * return the file name for the given record id
	 * 
	 * @param fileId
	 * @return
	 */
	@Override
	public Optional<String> getFileName(Long fileId) {
		Optional<String> result = Optional.empty();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT file_name FROM " + dataTableNameRawFiles + " WHERE id = ?;");) {

			stmt.setLong(1, fileId);
			ResultSet rs = stmt.executeQuery();
			if (rs.next()) {
				result = Optional.of(rs.getString("file_name"));
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in retrieving file name by id.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
		return result;
	}

	@Override
	public void resetDataset() {

		// delete all files in dataset folder
		File[] listFiles = getFolder().listFiles();
		if (listFiles != null) {
			Arrays.stream(listFiles).forEach(f -> f.delete());
		}

		// delete all data
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement(
						"TRUNCATE TABLE " + dataTableName + "; TRUNCATE TABLE " + dataTableNameRawFiles + ";");) {
			stmt.execute();
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in resetting dataset table.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * return file list with raw file name
	 * 
	 * @return
	 */
	public long checkParticipantByFilename(String fileName) {

		long participantId = -2l;
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement("SELECT participant_id FROM "
						+ dataTableNameRawFiles + " WHERE file_name LIKE ? ORDER BY ts DESC;");) {
			stmt.setString(1, fileName);
			ResultSet rs = stmt.executeQuery();
			if (rs.next()) {
				participantId = rs.getLong("participant_id");
			}

			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in checking participant by filename.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in checking participant by filename.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		return participantId;
	}

	/**
	 * get specified file from the dataset for a participant
	 * 
	 * @param filename
	 * @return
	 */
	public Optional<File> getLatestFileVersionForParticipant(Participant p, String filename) {
		Optional<Long> id = getLatestFileVersionForParticipantInternal(p, filename, dataTableNameRawFiles);

		Optional<File> result = Optional.empty();
		if (id.isPresent()) {
			result = this.getFileInternal(id.get(), dataTableName);
		}
		return result;
	}

	/**
	 * get id for specified file from the dataset for a participant
	 * 
	 * @param p
	 * @param filename
	 * @param dataTableName
	 * @return
	 */
	private Optional<Long> getLatestFileVersionForParticipantInternal(Participant p, String filename,
			String dataTableName) {

		Optional<Long> id = Optional.empty();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement(
						"SELECT MAX(id) FROM " + dataTableName + " WHERE participant_id = ? AND file_name LIKE ?;")) {

			stmt.setLong(1, p.getId());
			stmt.setString(2, filename);
			ResultSet rs = stmt.executeQuery();
			if (rs.next()) {
				id = Optional.of(rs.getLong(1));
			}

			transaction.commit();
		} catch (Exception e) {
			logger.error("File access problem", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
		return id;
	}

	/**
	 * return the first file in this media dataset as list of TimedMedia objects
	 * 
	 */
	public List<TimedMedia> getFirstFile() {
		return getNFilesByStatus(1, "cover");
	}

	/**
	 * get specified file from the dataset as TimedMedia object
	 * 
	 * @param itemId
	 * @return
	 */
	public Optional<TimedMedia> getItem(long itemId) {
		Optional<TimedMedia> result = Optional.empty();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT id, ts, file_name, description, status, participant_id FROM "
								+ dataTableNameRawFiles + " WHERE id = ?;")) {
			stmt.setLong(1, itemId);
			ResultSet rs = stmt.executeQuery();

			if (rs.next()) {
				String filename = rs.getString("file_name");
				Timestamp timestamp = rs.getTimestamp("ts");

				String participantId = rs.getString("participant_id");
				long pid = DataUtils.parseLong(participantId);
				Participant participant = Participant.find.byId(pid);
				TimedMedia tm = new TimedMedia(rs.getLong("id"), timestamp, filename, rs.getString("status"),
						rs.getString("description"), participant);
				result = Optional.of(tm);
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving file by id.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in retrieving file by id.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		return result;
	}

	/**
	 * update record in dataset
	 * 
	 * @param itemId
	 * @param description
	 */
	public void updateItemRecord(long itemId, String description) {
		Optional<TimedMedia> item = getItem(itemId);
		if (item.isPresent()) {
			updateItemRecord(itemId, item.get().participant, item.get().link, item.get().link, description);
		}
	}

	/**
	 * update record in dataset
	 * 
	 * @param itemId
	 * @param participant
	 * @param fileName
	 * @param link
	 * @param description
	 */
	public void updateItemRecord(long itemId, Participant participant, String fileName, String link,
			String description) {

		// get the file name first
		Optional<TimedMedia> item = getItem(itemId);
		if (item.isEmpty()) {
			return;
		}

		String oldFileName = item.get().link;

		// update record
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmtRaw = connection.prepareStatement("UPDATE " + dataTableNameRawFiles
						+ " SET participant_id = ?, file_name = ?, description = ? WHERE id = ?;");
				PreparedStatement stmtFull = connection.prepareStatement("UPDATE " + dataTableName
						+ " SET participant_id = ?, link = ?, description = ?, pp1 = ?, pp2 = ?, pp3 = ? WHERE link LIKE ?;");) {

			// update raw files table
			stmtRaw.setLong(1, participant != null ? participant.getId() : -1);
			stmtRaw.setString(2, nss(fileName, 255));
			stmtRaw.setString(3, nss(description, 255));
			stmtRaw.setLong(4, itemId);
			stmtRaw.executeUpdate();

			// update structured data table (match by filename in link)
			stmtFull.setLong(1, participant != null ? participant.getId() : -1);
			stmtFull.setString(2, nss(link, 255));
			stmtFull.setString(3, nss(description, 255));
			stmtFull.setString(4, nss(participant != null ? participant.getPublicParameter1() : "", 255));
			stmtFull.setString(5, nss(participant != null ? participant.getPublicParameter2() : "", 255));
			stmtFull.setString(6, nss(participant != null ? participant.getPublicParameter3() : "", 255));
			stmtFull.setString(7, "%" + oldFileName);
			stmtFull.executeUpdate();

			transaction.commit();

			// post update on OOCSI
			oocsiStreaming.datasetUpdate(dataset,
					OOCSIStreamOutService.map().put("operation", "update").put("filename", nss(fileName, 255))
							.put("description", nss(description, 255))
							.put("participant_id", nss(participant != null ? participant.getRefId() : "", 32)).build());
		} catch (Exception e) {
			logger.error("Error in updating record in dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}
	}

	/**
	 * return all files in this media dataset as list of TimedMedia objects (soft limit to 1000)
	 * 
	 */
	public List<TimedMedia> getFiles() {
		return getNFiles(1000);
	}

	/**
	 * retrieve the cover image or first regular image for this media dataset.
	 * Prioritizes 'cover' status first, then 'image' status, ordered by newest timestamp.
	 * Resolves at most a single file on disk, avoiding scanning up to 1,000 files.
	 * 
	 * @return Optional containing the TimedMedia cover/image or empty if none exists
	 */
	public Optional<TimedMedia> getCoverOrFirstImage() {
		final List<RawMediaRow> rows = new ArrayList<>(5);
		final Set<Long> pids = new HashSet<>(4);
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT id, ts, file_name, description, status, participant_id FROM "
								+ maxIdJoinExpression(dataTableNameRawFiles)
								+ " WHERE status IN ('cover', 'image') ORDER BY CASE WHEN status = 'cover' THEN 0 ELSE 1 END, ts DESC LIMIT 5;");
				ResultSet rs = stmt.executeQuery()) {

			while (rs.next()) {
				long pid = DataUtils.parseLong(rs.getString("participant_id"));
				rows.add(new RawMediaRow(rs.getLong("id"), rs.getTimestamp("ts"), rs.getString("file_name"),
						rs.getString("description"), rs.getString("status"), pid));
				if (pid > 0) {
					pids.add(pid);
				}
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving cover or first image.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in retrieving cover or first image.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		if (rows.isEmpty()) {
			return Optional.empty();
		}

		Map<Long, Participant> participantMap = loadParticipants(pids);
		FolderSnapshot snap = snapshotFolder();
		for (RawMediaRow row : rows) {
			String filename = row.filename();
			Timestamp timestamp = row.timestamp();
			Optional<File> fileOpt = snap.resolve(filename);
			if (fileOpt.isEmpty() && timestamp != null) {
				filename = timestamp.getTime() + "_" + filename;
				fileOpt = snap.resolve(filename);
			}

			if (fileOpt.isPresent()) {
				Participant participant = row.participantId() > 0 ? participantMap.get(row.participantId()) : null;
				TimedMedia tm = new TimedMedia(row.id(), timestamp, filename, row.status(), row.description(),
						participant, dataset.getId());
				return Optional.of(tm);
			}
		}

		return Optional.empty();
	}

	private record RawMediaRow(long id, Timestamp timestamp, String filename, String description, String status,
			long participantId) {
	}

	/**
	 * return the first n files in this media dataset as list of TimedMedia objects
	 * 
	 * @param n
	 * @return
	 */
	public List<TimedMedia> getNFiles(int n) {
		// no files requested
		if (n <= 0) {
			return Collections.emptyList();
		}

		final List<RawMediaRow> rows = new ArrayList<>();
		final Set<Long> pids = new HashSet<>();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT id, ts, file_name, description, status, participant_id FROM "
								+ maxIdJoinExpression(dataTableNameRawFiles) + " ORDER BY ts DESC LIMIT " + n + ";");
				ResultSet rs = stmt.executeQuery()) {

			while (rs.next()) {
				long pid = DataUtils.parseLong(rs.getString("participant_id"));
				rows.add(new RawMediaRow(rs.getLong("id"), rs.getTimestamp("ts"), rs.getString("file_name"),
						rs.getString("description"), rs.getString("status"), pid));
				if (pid > 0) {
					pids.add(pid);
				}
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving files.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in retrieving files.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		Map<Long, Participant> participantMap = loadParticipants(pids);
		FolderSnapshot snap = snapshotFolder();
		final List<TimedMedia> fileList = new LinkedList<TimedMedia>();
		for (RawMediaRow row : rows) {
			String filename = row.filename();
			Timestamp timestamp = row.timestamp();
			Optional<File> fileOpt = snap.resolve(filename);
			if (fileOpt.isEmpty() && timestamp != null) {
				filename = timestamp.getTime() + "_" + filename;
				fileOpt = snap.resolve(filename);
			}

			if (fileOpt.isPresent()) {
				Participant participant = row.participantId() > 0 ? participantMap.get(row.participantId()) : null;
				TimedMedia tm = new TimedMedia(row.id(), timestamp, filename, row.status(), row.description(),
						participant);
				fileList.add(tm);
			}
		}

		return fileList;
	}

	/**
	 * return the first n files in this media dataset as list of TimedMedia objects filtered by status
	 * 
	 * @param n
	 * @return
	 */
	public List<TimedMedia> getNFilesByStatus(int n, String status) {
		// no files requested
		if (n <= 0) {
			return Collections.emptyList();
		}

		final List<RawMediaRow> rows = new ArrayList<>();
		final Set<Long> pids = new HashSet<>();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT id, ts, file_name, description, status, participant_id FROM "
								+ maxIdJoinExpression(dataTableNameRawFiles)
								+ " WHERE status = ? ORDER BY ts DESC LIMIT ?;")) {
			stmt.setString(1, status);
			stmt.setInt(2, n);
			ResultSet rs = stmt.executeQuery();

			while (rs.next()) {
				long pid = DataUtils.parseLong(rs.getString("participant_id"));
				rows.add(new RawMediaRow(rs.getLong("id"), rs.getTimestamp("ts"), rs.getString("file_name"),
						rs.getString("description"), rs.getString("status"), pid));
				if (pid > 0) {
					pids.add(pid);
				}
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving files.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in retrieving files.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		Map<Long, Participant> participantMap = loadParticipants(pids);
		FolderSnapshot snap = snapshotFolder();
		final List<TimedMedia> fileList = new LinkedList<TimedMedia>();
		for (RawMediaRow row : rows) {
			String filename = row.filename();
			Timestamp timestamp = row.timestamp();

			Optional<File> fileOpt = snap.resolve(filename);
			if (fileOpt.isEmpty() && timestamp != null) {
				fileOpt = snap.resolve(timestamp.getTime() + "_" + filename);
			}

			if (fileOpt.isPresent()) {
				Participant participant = row.participantId() > 0 ? participantMap.get(row.participantId()) : null;
				TimedMedia tm = new TimedMedia(row.id(), timestamp, filename, row.status(), row.description(),
						participant);
				fileList.add(tm);
			}
		}

		return fileList;
	}

	/**
	 * return all files in this media dataset as list of TimedMedia objects
	 * 
	 * @param participants
	 * @return
	 */
	public List<TimedMedia> getFiles(List<Participant> participants) {
		if (participants.isEmpty()) {
			return Collections.emptyList();
		}

		final String whereClause = " WHERE participant_id IN ("
				+ participants.stream().map(p -> p.getId().toString()).collect(Collectors.joining(",")) + ")";

		final List<RawMediaRow> rows = new ArrayList<>();
		final Set<Long> pids = new HashSet<>();

		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection
						.prepareStatement("SELECT id, ts, file_name, description, status, participant_id FROM "
								+ maxIdJoinExpression(dataTableNameRawFiles) + whereClause + " ORDER BY ts DESC;");
				ResultSet rs = stmt.executeQuery()) {

			while (rs.next()) {
				long pid = DataUtils.parseLong(rs.getString("participant_id"));
				rows.add(new RawMediaRow(rs.getLong("id"), rs.getTimestamp("ts"), rs.getString("file_name"),
						rs.getString("description"), rs.getString("status"), pid));
				if (pid > 0) {
					pids.add(pid);
				}
			}
			transaction.commit();
		} catch (SQLException e) {
			logger.error("Error in retrieving files by participant.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		} catch (Exception e) {
			logger.error("Error in retrieving files by participant.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		Map<Long, Participant> participantMap = new HashMap<>();
		for (Participant p : participants) {
			if (p != null && p.getId() != null) {
				participantMap.put(p.getId(), p);
			}
		}
		Set<Long> missingPids = new HashSet<>(pids);
		missingPids.removeAll(participantMap.keySet());
		if (!missingPids.isEmpty()) {
			participantMap.putAll(loadParticipants(missingPids));
		}

		FolderSnapshot snap = snapshotFolder();
		final List<TimedMedia> fileList = new LinkedList<TimedMedia>();
		for (RawMediaRow row : rows) {
			String filename = row.filename();
			Timestamp timestamp = row.timestamp();
			Optional<File> fileOpt = snap.resolve(filename);
			if (fileOpt.isEmpty() && timestamp != null) {
				fileOpt = snap.resolve(timestamp.getTime() + "_" + filename);
			}

			if (fileOpt.isPresent()) {
				Participant participant = row.participantId() > 0 ? participantMap.get(row.participantId()) : null;
				TimedMedia tm = new TimedMedia(row.id(), timestamp, filename, "", row.description(), participant);
				fileList.add(tm);
			}
		}

		return fileList;
	}

	/**
	 * return a list of timedannotatedmedia for the given participant
	 * 
	 * @param id
	 * @return
	 */
	public List<TimedAnnotatedMedia> getMediaForParticipant(Long id) {
		final List<TimedAnnotatedMedia> result = new LinkedList<TimedAnnotatedMedia>();
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement("SELECT id, ts, link, mediatype, description FROM "
						+ dataTableName + " WHERE participant_id = ? ORDER BY ts DESC;");) {
			stmt.setLong(1, id);
			ResultSet rs = stmt.executeQuery();
			while (rs.next()) {
				TimedAnnotatedMedia am = new TimedAnnotatedMedia(rs.getLong("id"), rs.getTimestamp("ts"),
						rs.getString("link"), rs.getString("mediatype"), rs.getString("description"));
				result.add(am);
			}
			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in retrieving media by participant.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		return result;
	}

	/**
	 * get specified file from the dataset
	 * 
	 * @param fileId
	 * @return
	 */
	@Override
	public Optional<File> getFile(Long fileId) {
		return getFileInternal(fileId, dataTableNameRawFiles);
	}

	@Override
	public void export(SourceQueueWithComplete<ByteString> queue, Cluster cluster, long limit, long start, long end) {
		export(queue, Function.identity(), cluster != null ? cluster.getParticipantList() : null, limit, start, end);
	}

	public void export(SourceQueueWithComplete<ByteString> queue,
			Function<String, String> filePathTransformationFunction, List<Long> participantIds, long limit, long start,
			long end) {
		final String whereClause;
		if (participantIds == null) {
			whereClause = timeFilterWhereClause(start, end);
		} else if (participantIds.isEmpty()) {
			whereClause = " WHERE 1 = 0";
		} else {
			whereClause = " WHERE participant_id IN ("
					+ participantIds.stream().map(l -> l.toString()).collect(Collectors.joining(",")) + ") "
					+ timeFilterWhereClause(start, end).replace("WHERE", "AND");
		}
		// create the actual database for the data
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement(
						"SELECT id, participant_id, ts, link, mediatype, description, pp1, pp2, pp3 FROM "
								+ dataTableName + whereClause + " ORDER BY id ASC " + limitExpression(limit) + ";");
				ResultSet rs = stmt.executeQuery();) {

			// header
			if (!QueueOfferResult.enqueued().equals(queue.offer(ByteString.fromString("id,participant_id,ts,link,mediatype,description,pp1,pp2,pp3\n"))
					.toCompletableFuture().get())) {
				transaction.commit();
				return;
			}

			// data
			StringBuilder chunk = new StringBuilder();
			int rowCount = 0;
			while (rs.next()) {
				chunk.append(rs.getLong("id")).append(",");
				chunk.append(rs.getLong("participant_id")).append(",");
				chunk.append(tsExportFormatter.format(rs.getTimestamp("ts"))).append(",");
				chunk.append(cf(filePathTransformationFunction.apply(nss(rs.getString("link"), 1000)))).append(",");
				chunk.append(cf(rs.getString("mediatype"))).append(",");
				chunk.append(cf(rs.getString("description"))).append(",");
				chunk.append(cf(rs.getString("pp1"))).append(",");
				chunk.append(cf(rs.getString("pp2"))).append(",");
				chunk.append(cf(rs.getString("pp3")));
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

			transaction.commit();
		} catch (Exception e) {
			logger.error("Error in exporting dataset.", e);
			Notifications.call("Exception", e.getLocalizedMessage());
		}

		queue.complete();
	}

	///////////////////////////////////////////////////////////////////////////////////////////////////////////////

	public ArrayNode retrieveProjected(Cluster cluster, long limit, long start, long end) {
		return retrieveProjected(Function.identity(), cluster, limit, start, end);
	}

	public ArrayNode retrieveProjected(Function<String, String> linkMapper, Cluster cluster, long limit, long start,
			long end) {

		final String whereClause;
		if (cluster == null) {
			whereClause = timeFilterWhereClause(start, end);
		} else if (cluster.getParticipants().isEmpty()) {
			whereClause = " WHERE 1 = 0";
		} else {
			whereClause = " WHERE participant_id IN ("
					+ cluster.getParticipants().stream().map(p -> p.getId().toString()).collect(Collectors.joining(","))
					+ ") " + timeFilterWhereClause(start, end).replace("WHERE", "AND");
		}

		List<ObjectNode> objects = new LinkedList<ObjectNode>();
		// export the data
		try (Transaction transaction = DB.beginTransaction();
				Connection connection = transaction.connection();
				PreparedStatement stmt = connection.prepareStatement(
						"SELECT id, participant_id, ts, link, mediatype, description, pp1, pp2, pp3 FROM "
								+ dataTableName + whereClause + " ORDER BY id DESC" + limitExpression(limit) + ";");
				ResultSet rs = stmt.executeQuery();) {

			while (rs.next()) {

				// ObjectNode on = result.addObject();
				ObjectNode on = Json.newObject();
				objects.add(on);

				// StringBuffer sb = new StringBuffer();
				on.put("id", rs.getLong(1));
				on.put("participant_id", rs.getLong(2));
				on.put("ts", tsExportFormatter.format(rs.getTimestamp(3)));
				on.put("link", linkMapper.apply(nss(rs.getString(4), 1000)));
				on.put("mediatype", nss(rs.getString(5), 255));
				on.put("description", nss(rs.getString(6), 255));
				on.put("pp1", nss(rs.getString(7), 255));
				on.put("pp2", nss(rs.getString(8), 255));
				on.put("pp3", nss(rs.getString(9), 255));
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
}
