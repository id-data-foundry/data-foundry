# DataFoundry H2 Offline Migration (`1.4.199` → `2.5.252`)

`migrate_h2.sh` performs a non-destructive offline migration of a legacy DataFoundry H2 `1.4.x` database (`data/play.mv.db`, MVStore format v1) into a new H2 `2.5.252` database (`data/datafoundry.mv.db`, MVStore format v2/v3).

Because H2 `2.x` cannot open `.mv.db` files created by H2 `1.4.x` directly, existing instances upgrading from `v0.9.40` or earlier must run this migration once while the server is stopped.

## Prerequisites

1. **Stop DataFoundry** (and `h2.service` if running H2 as a standalone TCP server). Verify no `.lock.db` files remain.
2. **Free disk space:** Ensure at least **3–4× the size of your source `.mv.db` file** is available on the target filesystem (for the safety backup in `data/backups/`, the exported SQL script, the patched SQL script when LOBs are present, and the compacted target database).
3. **Java runtime:** `java` on `PATH` (Java 11+ / 25).
4. **H2 JARs:** The script automatically locates `1.4.199` and `2.5.252` JARs in `lib/`, `/home/data/foundry/current/lib/`, `/home/data/scripts/database/`, or `~/.cache/coursier` / `~/.ivy2` / `~/.m2`, or downloads them from Maven Central into `tools/h2-migration/.h2-migration-jars/`.

## Usage

From the repository root:

```bash
# Default: ./data/play.mv.db -> ./data/datafoundry.mv.db
./tools/h2-migration/migrate_h2.sh

# Explicit source and target prefixes
./tools/h2-migration/migrate_h2.sh /home/data/foundry/data/play /home/data/foundry/data/datafoundry

# With custom database credentials
./tools/h2-migration/migrate_h2.sh /var/df/data/play /var/df/data/datafoundry --user myuser --password mypass

# Override JVM heap/stack flags for very large databases (default: -Xms256m -Xmx2048m -Xss16m)
JAVA_OPTS="-Xms512m -Xmx4096m -Xss16m" ./tools/h2-migration/migrate_h2.sh /home/data/foundry/data/play /home/data/foundry/data/datafoundry
```

## What `migrate_h2.sh` Does

1. **Safety & Lock Checks:** Verifies the source `.mv.db` exists, no `.lock.db` or open file handles (`lsof`) are active, and exits early if the target is already in H2 `2.x` format.
2. **Cold Backup:** Copies the untouched source file to `<target_dir>/backups/<source>.mv.db.bak.<timestamp>`.
3. **Read-Only Inspection & SQL Export (`;ACCESS_MODE_DATA=r`):** Inspects table/row counts and exports the full schema and data with H2 `1.4.199` `org.h2.tools.Script` in read-only mode (preventing MVStore background chunk GC from modifying the source or overflowing stacks on large multi-table stores).
4. **Legacy LOB DDL Patch:** When `SYSTEM_LOB_STREAM` is present, rewrites H2 `1.4`'s `CREATE PRIMARY KEY SYSTEM_LOB_STREAM_PRIMARY_KEY ...` to standard `ALTER TABLE SYSTEM_LOB_STREAM ADD CONSTRAINT ... PRIMARY KEY(...)` (otherwise moves the dump directly without duplicating it).
5. **H2 `2.5.252` Import, Verification & Compaction:** Imports with `org.h2.tools.RunScript` using `;MODE=MySQL;NON_KEYWORDS=END` and `-options from_1x` (enabling `1.4` hex `BLOB` and bare `BINARY` compatibility), verifies `PLAY_EVOLUTIONS` and key table counts, runs `SHUTDOWN COMPACT;`, and moves the new database into place.

## Post-Migration Steps

1. Update `conf/application.conf` to point `db.default.url` to `datafoundry` with `;MODE=MySQL;NON_KEYWORDS=END`:
   ```hocon
   db.default.url="jdbc:h2:./data/datafoundry;MODE=MySQL;NON_KEYWORDS=END"
   # Or for standalone TCP mode:
   # db.default.url="jdbc:h2:tcp://localhost/datafoundry;MODE=MySQL;NON_KEYWORDS=END"
   ```
2. If using a standalone H2 TCP server (`h2.service`), update its JAR to `com.h2database.h2-2.5.252.jar` and keep `-Xss16m` in `ExecStart`.
3. Once you have verified the migrated instance is healthy, you can prune the safety backup in `data/backups/*.mv.db.bak.*` to reclaim disk space.

For the full administrator guide (including manual migration commands, `systemd` service updates, and disaster recovery), see `documentation/_Setup/Administrators/DatabaseAdministration.md`.
