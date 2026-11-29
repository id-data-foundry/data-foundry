#!/usr/bin/env bash
# ==============================================================================
# DataFoundry H2 Database Offline Migration Tool (H2 1.4.x -> H2 2.x)
# ==============================================================================
# Safely migrates a legacy H2 1.4.x (.mv.db format v1, default: data/play.mv.db)
# database file into a new H2 2.x (.mv.db format v2, default: data/datafoundry.mv.db)
# database file without modifying or overwriting the legacy source file.
#
# Usage:
#   ./tools/migrate_h2.sh [source_db_prefix] [target_db_prefix] [--user <user>] [--password <pass>]
#
# Examples:
#   ./tools/migrate_h2.sh                                    # Migrates ./data/play.mv.db -> ./data/datafoundry.mv.db
#   ./tools/migrate_h2.sh data/play data/datafoundry         # Migrates ./data/play.mv.db -> ./data/datafoundry.mv.db
#   ./tools/migrate_h2.sh /var/df/data/play /var/df/data/datafoundry
# ==============================================================================

set -euo pipefail

MIGRATION_START_EPOCH="$(date +%s)"

human_size() {
  local file="$1"
  if [[ -f "${file}" ]]; then
    ls -lh "${file}" | awk '{print $5}'
  else
    echo "0B"
  fi
}

format_duration() {
  local seconds="$1"
  if (( seconds >= 60 )); then
    printf "%dm %ds" $((seconds / 60)) $((seconds % 60))
  else
    printf "%ds" "${seconds}"
  fi
}

H2_V1_VERSION="${H2_V1_VERSION:-1.4.199}"
H2_V2_VERSION="${H2_V2_VERSION:-2.5.252}"
# Default JVM heap and stack limits for Script / RunScript (can be overridden via JAVA_OPTS env var)
read -r -a JAVA_OPTS_ARR <<< "${JAVA_OPTS:--Xms256m -Xmx2048m -Xss16m}"

POS_ARGS=()
DB_USER=""
DB_PASSWORD=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --user)
      DB_USER="${2:-}"
      shift 2
      ;;
    --password)
      DB_PASSWORD="${2:-}"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 [source_db_prefix] [target_db_prefix] [--user <user>] [--password <pass>]"
      exit 0
      ;;
    --*)
      echo "ERROR: Unknown option: $1" >&2
      echo "Usage: $0 [source_db_prefix] [target_db_prefix] [--user <user>] [--password <pass>]" >&2
      exit 1
      ;;
    *)
      POS_ARGS+=("$1")
      shift
      ;;
  esac
done

SRC_INPUT="${POS_ARGS[0]:-data/play}"
normalize_prefix() {
  local p="${1%.mv.db}"
  if [[ "${p}" != /* && "${p}" != ./* && "${p}" != ../* ]]; then
    p="./${p}"
  fi
  echo "${p}"
}

SRC_PREFIX="$(normalize_prefix "${SRC_INPUT}")"
SRC_DIR="$(dirname "${SRC_PREFIX}")"

if [[ ${#POS_ARGS[@]} -ge 2 ]]; then
  DST_PREFIX="$(normalize_prefix "${POS_ARGS[1]}")"
else
  # Default target is 'datafoundry' in the same directory as the source DB
  DST_PREFIX="${SRC_DIR}/datafoundry"
fi

SRC_FILE="${SRC_PREFIX}.mv.db"
SRC_LOCK="${SRC_PREFIX}.lock.db"
DST_FILE="${DST_PREFIX}.mv.db"
DST_LOCK="${DST_PREFIX}.lock.db"
DST_DIR="$(dirname "${DST_FILE}")"
DST_BASENAME="$(basename "${DST_PREFIX}")"
SRC_BASENAME="$(basename "${SRC_PREFIX}")"

echo "=================================================================="
echo " DataFoundry H2 Database Offline Migration (${H2_V1_VERSION} -> ${H2_V2_VERSION})"
echo "=================================================================="
echo "Source H2 1.4 file   : ${SRC_FILE}"
echo "Target H2 2.x file   : ${DST_FILE}"

# 1. Verify source database file exists
if [[ ! -f "${SRC_FILE}" ]]; then
  echo "ERROR: Source database file '${SRC_FILE}' does not exist." >&2
  exit 1
fi
SRC_SIZE="$(human_size "${SRC_FILE}")"
FREE_DISK="$(df -h "${DST_DIR}" 2>/dev/null | awk 'NR==2 {print $4}' || echo "unknown")"
echo "Source DB status     : FOUND (${SRC_SIZE}, available disk in '${DST_DIR}': ${FREE_DISK})"

# 2. Check for active lock files or open process handles
for lock in "${SRC_LOCK}" "${DST_LOCK}"; do
  if [[ -f "${lock}" ]]; then
    echo "ERROR: Lock file '${lock}' exists! Stop the DataFoundry server before running this offline migration." >&2
    exit 1
  fi
done

if command -v lsof >/dev/null 2>&1; then
  for db_f in "${SRC_FILE}" "${DST_FILE}"; do
    if [[ -f "${db_f}" ]] && lsof "${db_f}" >/dev/null 2>&1; then
      echo "ERROR: '${db_f}' is currently held open by a running process. Stop DataFoundry first." >&2
      exit 1
    fi
  done
fi

# 3. Locate or download H2 1.4.199 and H2 2.5.252 JARs
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JAR_CACHE_DIR="${SCRIPT_DIR}/.h2-migration-jars"

resolve_h2_jar() {
  local version="$1"
  local dist_lib_path_root="${SCRIPT_DIR}/../../lib/com.h2database.h2-${version}.jar"
  local dist_lib_path_parent="${SCRIPT_DIR}/../lib/com.h2database.h2-${version}.jar"
  local current_lib_path="/home/data/foundry/current/lib/com.h2database.h2-${version}.jar"
  local scripts_db_prefixed="/home/data/scripts/database/com.h2database.h2-${version}.jar"
  local scripts_db_plain="/home/data/scripts/database/h2-${version}.jar"
  local coursier_path="${HOME}/.cache/coursier/v1/https/repo1.maven.org/maven2/com/h2database/h2/${version}/h2-${version}.jar"
  local ivy_path="${HOME}/.ivy2/cache/com.h2database/h2/jars/h2-${version}.jar"
  local m2_path="${HOME}/.m2/repository/com/h2database/h2/${version}/h2-${version}.jar"
  local local_cache="${JAR_CACHE_DIR}/h2-${version}.jar"

  for candidate in \
    "${dist_lib_path_root}" \
    "${dist_lib_path_parent}" \
    "${current_lib_path}" \
    "${scripts_db_prefixed}" \
    "${scripts_db_plain}" \
    "${coursier_path}" \
    "${ivy_path}" \
    "${m2_path}" \
    "${local_cache}"; do
    if [[ -f "${candidate}" ]]; then
      echo "${candidate}"
      return 0
    fi
  done

  mkdir -p "${JAR_CACHE_DIR}"
  local url="https://repo1.maven.org/maven2/com/h2database/h2/${version}/h2-${version}.jar"
  echo "Downloading h2-${version}.jar from Maven Central..." >&2
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL -o "${local_cache}" "${url}"
  elif command -v wget >/dev/null 2>&1; then
    wget -q -O "${local_cache}" "${url}"
  else
    echo "ERROR: Neither curl nor wget is available to download h2-${version}.jar" >&2
    return 1
  fi
  echo "${local_cache}"
}

H2_V1_JAR="$(resolve_h2_jar "${H2_V1_VERSION}")"
H2_V2_JAR="$(resolve_h2_jar "${H2_V2_VERSION}")"
echo "Using H2 1.4 JAR     : ${H2_V1_JAR}"
echo "Using H2 2.x JAR     : ${H2_V2_JAR}"

# 4. Check if target already exists in H2 2.x format
if [[ -f "${DST_FILE}" ]]; then
  DST_HEADER="$(head -c 256 "${DST_FILE}" | tr -d '\000' || true)"
  if [[ "${DST_HEADER}" == *"format:2"* || "${DST_HEADER}" == *"format:3"* ]]; then
    echo "NOTICE: Target '${DST_FILE}' ($(human_size "${DST_FILE}")) already exists and is in H2 2.x MVStore format. No migration needed."
    exit 0
  fi
fi

# Also check if source itself is already in H2 2.x format
SRC_HEADER="$(head -c 256 "${SRC_FILE}" | tr -d '\000' || true)"
if [[ "${SRC_HEADER}" == *"format:2"* || "${SRC_HEADER}" == *"format:3"* ]]; then
  if [[ "${SRC_FILE}" != "${DST_FILE}" ]]; then
    cp -p "${SRC_FILE}" "${DST_FILE}"
    echo "NOTICE: Source '${SRC_FILE}' was already in H2 2.x format; copied to '${DST_FILE}'."
  else
    echo "NOTICE: '${SRC_FILE}' is already in H2 2.x MVStore format. No migration needed."
  fi
  exit 0
fi

# 5. Create timestamped safety backup of source database
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
BACKUP_DIR="${DST_DIR}/backups"
mkdir -p "${BACKUP_DIR}"
BACKUP_FILE="${BACKUP_DIR}/${SRC_BASENAME}.mv.db.bak.${TIMESTAMP}"
cp -p "${SRC_FILE}" "${BACKUP_FILE}"
echo "Created safety backup: ${BACKUP_FILE} (${SRC_SIZE})"

# 6. Prepare temporary workspace
WORK_DIR="$(mktemp -d "${DST_DIR}/.h2_migrate_${TIMESTAMP}_XXXXXX")"
RAW_DUMP="${WORK_DIR}/dump_v1.sql"
PATCHED_DUMP="${WORK_DIR}/dump_v2_patched.sql"
TMP_V2_PREFIX="${WORK_DIR}/${DST_BASENAME}_v2_tmp"
TMP_V2_FILE="${TMP_V2_PREFIX}.mv.db"
STATS_SQL="${WORK_DIR}/stats.sql"

cleanup() {
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

AUTH_ARGS=()
if [[ -n "${DB_USER}" ]]; then
  AUTH_ARGS+=("-user" "${DB_USER}")
fi
if [[ -n "${DB_PASSWORD}" ]]; then
  AUTH_ARGS+=("-password" "${DB_PASSWORD}")
fi

cat << 'EOF' > "${STATS_SQL}"
SELECT 'STAT_TOTAL_TABLES=' || COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'PUBLIC';
SELECT 'STAT_DS_TABLES=' || COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME LIKE 'DS_%';
SELECT 'STAT_EST_TOTAL_ROWS=' || COALESCE(SUM(ROW_COUNT_ESTIMATE), 0) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'PUBLIC';
SELECT 'STAT_EVOLUTIONS=' || COUNT(*) FROM PLAY_EVOLUTIONS WHERE STATE = 'applied';
SELECT 'STAT_PROJECTS=' || COUNT(*) FROM PROJECT;
SELECT 'STAT_DATASETS=' || COUNT(*) FROM DATASET;
SELECT 'STAT_PERSONS=' || COUNT(*) FROM PERSON;
SELECT 'STAT_PARTICIPANTS=' || COUNT(*) FROM PARTICIPANT;
SELECT 'STAT_CLUSTERS=' || COUNT(*) FROM CLUSTER;
SELECT 'STAT_DEVICES=' || COUNT(*) FROM DEVICE;
SELECT 'STAT_WEARABLES=' || COUNT(*) FROM WEARABLE;
SELECT 'STAT_LAB_NOTES=' || COUNT(*) FROM LAB_NOTES_ENTRY;
EOF

extract_stat() {
  local output="$1"
  local key="$2"
  echo "${output}" | sed -n "s/^--> ${key}=\([0-9][0-9]*\).*/\1/p" | head -n 1
}

# 7. Inspect source database to report records to be migrated
echo "------------------------------------------------------------------"
echo "[1/5] Inspecting source H2 ${H2_V1_VERSION} database (${SRC_FILE})..."
STEP_START="$(date +%s)"
SRC_STATS_OUT="$(java "${JAVA_OPTS_ARR[@]}" -cp "${H2_V1_JAR}" org.h2.tools.RunScript \
  -url "jdbc:h2:${SRC_PREFIX};ACCESS_MODE_DATA=r" \
  "${AUTH_ARGS[@]}" \
  -script "${STATS_SQL}" \
  -showResults 2>/dev/null || true)"

SRC_TOTAL_TABLES="$(extract_stat "${SRC_STATS_OUT}" "STAT_TOTAL_TABLES")"
SRC_DS_TABLES="$(extract_stat "${SRC_STATS_OUT}" "STAT_DS_TABLES")"
SRC_EST_ROWS="$(extract_stat "${SRC_STATS_OUT}" "STAT_EST_TOTAL_ROWS")"
SRC_EVOLUTIONS="$(extract_stat "${SRC_STATS_OUT}" "STAT_EVOLUTIONS")"
SRC_PROJECTS="$(extract_stat "${SRC_STATS_OUT}" "STAT_PROJECTS")"
SRC_DATASETS="$(extract_stat "${SRC_STATS_OUT}" "STAT_DATASETS")"
SRC_PERSONS="$(extract_stat "${SRC_STATS_OUT}" "STAT_PERSONS")"
SRC_PARTICIPANTS="$(extract_stat "${SRC_STATS_OUT}" "STAT_PARTICIPANTS")"
SRC_CLUSTERS="$(extract_stat "${SRC_STATS_OUT}" "STAT_CLUSTERS")"
SRC_DEVICES="$(extract_stat "${SRC_STATS_OUT}" "STAT_DEVICES")"
SRC_WEARABLES="$(extract_stat "${SRC_STATS_OUT}" "STAT_WEARABLES")"
SRC_LAB_NOTES="$(extract_stat "${SRC_STATS_OUT}" "STAT_LAB_NOTES")"

echo "      Records & schema found to migrate:"
echo "        - Total tables         : ${SRC_TOTAL_TABLES:-unknown} (including ${SRC_DS_TABLES:-0} dynamic dataset tables)"
echo "        - Applied evolutions   : ${SRC_EVOLUTIONS:-unknown}"
echo "        - Projects             : ${SRC_PROJECTS:-unknown}"
echo "        - Datasets             : ${SRC_DATASETS:-unknown}"
echo "        - Users (Persons)      : ${SRC_PERSONS:-unknown}"
echo "        - Participants         : ${SRC_PARTICIPANTS:-unknown}"
echo "        - Clusters / Devices   : ${SRC_CLUSTERS:-unknown} clusters, ${SRC_DEVICES:-unknown} devices, ${SRC_WEARABLES:-unknown} wearables"
echo "        - Lab Notes entries    : ${SRC_LAB_NOTES:-unknown}"
echo "        - Total rows (approx.) : ${SRC_EST_ROWS:-unknown} rows across all tables"
echo "      Inspection completed in $(format_duration $(( $(date +%s) - STEP_START )))."

# 8. Export schema and data using H2 1.4 Script tool (read-only prevents MVStore background writer / chunk GC)
echo "[2/5] Exporting H2 ${H2_V1_VERSION} database to SQL script..."
STEP_START="$(date +%s)"
java "${JAVA_OPTS_ARR[@]}" -cp "${H2_V1_JAR}" org.h2.tools.Script \
  -url "jdbc:h2:${SRC_PREFIX};ACCESS_MODE_DATA=r" \
  "${AUTH_ARGS[@]}" \
  -script "${RAW_DUMP}"

if [[ ! -s "${RAW_DUMP}" ]]; then
  echo "ERROR: Exported SQL dump '${RAW_DUMP}' is empty! Aborting." >&2
  exit 1
fi
DUMP_SIZE="$(human_size "${RAW_DUMP}")"
DUMP_LINES="$(wc -l < "${RAW_DUMP}" | tr -d ' ')"
DUMP_INSERTS="$(grep -c '^INSERT INTO ' "${RAW_DUMP}" || true)"
echo "      Exported ${DUMP_LINES} SQL lines (${DUMP_INSERTS} INSERT statements, ${DUMP_SIZE}) in $(format_duration $(( $(date +%s) - STEP_START )))."

# 9. Patch H2 1.4 internal LOB table primary key syntax for H2 2.x compatibility
echo "[3/5] Patching legacy H2 1.4 DDL constructs (SYSTEM_LOB_STREAM primary key)..."
STEP_START="$(date +%s)"
if grep -q 'CREATE PRIMARY KEY SYSTEM_LOB_STREAM_PRIMARY_KEY ON SYSTEM_LOB_STREAM(ID, PART);' "${RAW_DUMP}"; then
  sed 's/CREATE PRIMARY KEY SYSTEM_LOB_STREAM_PRIMARY_KEY ON SYSTEM_LOB_STREAM(ID, PART);/ALTER TABLE SYSTEM_LOB_STREAM ADD CONSTRAINT SYSTEM_LOB_STREAM_PRIMARY_KEY PRIMARY KEY(ID, PART);/g' \
    "${RAW_DUMP}" > "${PATCHED_DUMP}"
  # Free raw dump disk space immediately before importing
  rm -f "${RAW_DUMP}"
else
  mv "${RAW_DUMP}" "${PATCHED_DUMP}"
fi
echo "      SQL dump patched in $(format_duration $(( $(date +%s) - STEP_START )))."

# 10. Import into a clean temporary H2 2.x database (-options from_1x must be last; enables 1.4 LOB & BINARY compatibility)
echo "[4/5] Importing SQL dump into clean H2 ${H2_V2_VERSION} database..."
STEP_START="$(date +%s)"
java "${JAVA_OPTS_ARR[@]}" -cp "${H2_V2_JAR}" org.h2.tools.RunScript \
  -url "jdbc:h2:${TMP_V2_PREFIX};MODE=MySQL;NON_KEYWORDS=END" \
  "${AUTH_ARGS[@]}" \
  -script "${PATCHED_DUMP}" \
  -options from_1x
# Free patched dump disk space immediately after import
rm -f "${PATCHED_DUMP}"

if [[ ! -s "${TMP_V2_FILE}" ]]; then
  echo "ERROR: Target H2 2.x database file '${TMP_V2_FILE}' was not created! Aborting." >&2
  exit 1
fi
echo "      Imported into H2 ${H2_V2_VERSION} in $(format_duration $(( $(date +%s) - STEP_START )))."

# 11. Verify migrated database integrity (tables & PLAY_EVOLUTIONS) and compact
echo "[5/5] Verifying migrated database integrity and compacting store..."
STEP_START="$(date +%s)"
echo "SHUTDOWN COMPACT;" >> "${STATS_SQL}"

DST_STATS_OUT="$(java "${JAVA_OPTS_ARR[@]}" -cp "${H2_V2_JAR}" org.h2.tools.RunScript \
  -url "jdbc:h2:${TMP_V2_PREFIX};MODE=MySQL;NON_KEYWORDS=END" \
  "${AUTH_ARGS[@]}" \
  -script "${STATS_SQL}" \
  -showResults)"

DST_TOTAL_TABLES="$(extract_stat "${DST_STATS_OUT}" "STAT_TOTAL_TABLES")"
DST_DS_TABLES="$(extract_stat "${DST_STATS_OUT}" "STAT_DS_TABLES")"
DST_EVOLUTIONS="$(extract_stat "${DST_STATS_OUT}" "STAT_EVOLUTIONS")"
DST_PROJECTS="$(extract_stat "${DST_STATS_OUT}" "STAT_PROJECTS")"
DST_DATASETS="$(extract_stat "${DST_STATS_OUT}" "STAT_DATASETS")"
DST_PERSONS="$(extract_stat "${DST_STATS_OUT}" "STAT_PERSONS")"
DST_PARTICIPANTS="$(extract_stat "${DST_STATS_OUT}" "STAT_PARTICIPANTS")"
DST_LAB_NOTES="$(extract_stat "${DST_STATS_OUT}" "STAT_LAB_NOTES")"

if [[ -z "${DST_EVOLUTIONS}" ]]; then
  echo "ERROR: Verification failed — PLAY_EVOLUTIONS check did not succeed." >&2
  exit 1
fi

echo "      Post-migration verification (Source -> Migrated):"
echo "        - Total tables         : ${SRC_TOTAL_TABLES:-?} -> ${DST_TOTAL_TABLES} (${DST_DS_TABLES} dynamic dataset tables)"
echo "        - Applied evolutions   : ${SRC_EVOLUTIONS:-?} -> ${DST_EVOLUTIONS}"
echo "        - Projects             : ${SRC_PROJECTS:-?} -> ${DST_PROJECTS}"
echo "        - Datasets             : ${SRC_DATASETS:-?} -> ${DST_DATASETS}"
echo "        - Users (Persons)      : ${SRC_PERSONS:-?} -> ${DST_PERSONS}"
echo "        - Participants         : ${SRC_PARTICIPANTS:-?} -> ${DST_PARTICIPANTS}"
echo "        - Lab Notes entries    : ${SRC_LAB_NOTES:-?} -> ${DST_LAB_NOTES}"

if [[ -n "${SRC_PROJECTS}" && "${SRC_PROJECTS}" != "${DST_PROJECTS}" ]] || \
   [[ -n "${SRC_DATASETS}" && "${SRC_DATASETS}" != "${DST_DATASETS}" ]] || \
   [[ -n "${SRC_PERSONS}" && "${SRC_PERSONS}" != "${DST_PERSONS}" ]]; then
  echo "ERROR: Record count mismatch detected between source and migrated database! Aborting." >&2
  exit 1
fi
echo "      Verification & compaction completed in $(format_duration $(( $(date +%s) - STEP_START )))."

# 12. Atomically move the verified H2 2.x database to target path
mv "${TMP_V2_FILE}" "${DST_FILE}"
DST_SIZE="$(human_size "${DST_FILE}")"
TOTAL_ELAPSED="$(( $(date +%s) - MIGRATION_START_EPOCH ))"

echo "=================================================================="
echo " Migration completed successfully in $(format_duration "${TOTAL_ELAPSED}")!"
echo "------------------------------------------------------------------"
echo " Legacy H2 1.4 source (untouched) : ${SRC_FILE} (${SRC_SIZE})"
echo " Migrated H2 2.x database         : ${DST_FILE} (${DST_SIZE}, compacted)"
echo " Safety backup                    : ${BACKUP_FILE}"
echo "------------------------------------------------------------------"
echo " Ensure conf/application.conf sets:"
echo "   db.default.url=\"jdbc:h2:${DST_PREFIX};MODE=MySQL;NON_KEYWORDS=END\""
echo "=================================================================="
