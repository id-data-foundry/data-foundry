# DataFoundry H2 Offline Migration (`1.4.199` → `2.5.252`)

`migrate_h2.sh` performs a non-destructive offline migration of a legacy DataFoundry H2 `1.4.x` database (`data/play.mv.db`, MVStore format v1) into a new H2 `2.5.252` database (`data/datafoundry.mv.db`, MVStore format v2/v3).

Because H2 `2.x` cannot open `.mv.db` files created by H2 `1.4.x` directly, existing instances upgrading from `v0.9.40` or earlier must run this migration once while the server is stopped.

## Prerequisites

1. **Stop DataFoundry** (and `h2.service` if running H2 as a standalone TCP server). Verify no `.lock.db` files remain.
2. **Free disk space:** Ensure at least **3–4× the size of your source `.mv.db` file** is available on the target filesystem (for the safety backup in `data/backups/`, the exported SQL script, the patched SQL script when LOBs are present, and the compacted target database).
3. **Java runtime:** `java` on `PATH` (Java 11+ / 25), **or Docker / Podman** if using the provided `Dockerfile` (no host Java required).
4. **H2 JARs:** When running directly on the host, the script automatically locates `1.4.199` and `2.5.252` JARs in `lib/`, `/home/data/foundry/current/lib/`, `/home/data/scripts/database/`, or `~/.cache/coursier` / `~/.ivy2` / `~/.m2`, or downloads them from Maven Central into `tools/h2-migration/.h2-migration-jars/`. The Docker image pre-caches both JARs at build time so migrations run offline.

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

## Container Usage: Docker / Podman (No Host Java Required)

If the server does not have Java installed, you can build and run the migration inside a container using [Dockerfile](./Dockerfile). The image includes Java 25 JRE and pre-caches both H2 JARs (`1.4.199` and `2.5.252`).

> **Mount the directory containing your `.mv.db` file** (not only the single `.mv.db` file) so the container can write the migrated `datafoundry.mv.db` file and the `backups/` directory back to the host.

### Using Docker

1. **Build the image** (from the repository root):
   ```bash
   docker build -t datafoundry-h2-migration tools/h2-migration
   ```

2. **Run the migration:**
   ```bash
   # Option A: Mount your data directory containing play.mv.db to /app/data (uses defaults: data/play -> data/datafoundry)
   docker run --rm \
     --user "$(id -u):$(id -g)" \
     -v /path/to/data:/app/data \
     datafoundry-h2-migration

   # Option B: Mount a directory to /data and pass explicit source/target database prefixes
   docker run --rm \
     --user "$(id -u):$(id -g)" \
     -v /home/data/foundry/data:/data \
     datafoundry-h2-migration /data/play /data/datafoundry

   # With custom credentials and JVM memory settings
   docker run --rm \
     --user "$(id -u):$(id -g)" \
     -e JAVA_OPTS="-Xms512m -Xmx4096m -Xss16m" \
     -v /var/df/data:/data \
     datafoundry-h2-migration /data/play /data/datafoundry --user myuser --password mypass
   ```

### Using Podman

1. **Build the image** (from the repository root):
   ```bash
   podman build -t datafoundry-h2-migration tools/h2-migration
   ```

2. **Run the migration (rootless Podman):**
   In rootless Podman, container `root` maps to your host user, so omit `--user` (or pass `--userns=keep-id`) so the container can write to the mounted directory and keep your host file ownership:
   ```bash
   # Option A: Mount your data directory containing play.mv.db to /app/data (uses defaults: data/play -> data/datafoundry)
   podman run --rm \
     --userns=keep-id \
     -v /path/to/data:/app/data \
     datafoundry-h2-migration

   # Option B: Mount a directory to /data and pass explicit source/target database prefixes
   podman run --rm \
     --userns=keep-id \
     -v /home/data/foundry/data:/data \
     datafoundry-h2-migration /data/play /data/datafoundry

   # With custom credentials and JVM memory settings
   podman run --rm \
     --userns=keep-id \
     -e JAVA_OPTS="-Xms512m -Xmx4096m -Xss16m" \
     -v /var/df/data:/data \
     datafoundry-h2-migration /data/play /data/datafoundry --user myuser --password mypass
   ```

   - **SELinux (Fedora / RHEL / Rocky / Alma):** Append `:Z` to the volume mount (e.g., `-v /path/to/data:/app/data:Z`) if you hit `Permission denied` when accessing the mounted directory.
   - **Rootful Podman (`sudo podman`):** Use `--user "$(id -u):$(id -g)"` (just like Docker) instead of `--userns=keep-id`.

> **File permissions:** If DataFoundry runs under a dedicated service account (e.g. `foundry`), ensure that account owns or can read/write the resulting `datafoundry.mv.db` file and `backups/` directory.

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
