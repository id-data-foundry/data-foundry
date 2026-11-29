# Services are used to automatically run the Data Foundry on a server

## H2 database server

The standalone H2 TCP server (`h2.service`) runs outside the Play process and requires the matching H2 JAR file (`com.h2database.h2-2.5.252.jar`) in `/home/data/scripts/database/`.

### Preparing / Updating the H2 Server JAR

You can copy `com.h2database.h2-2.5.252.jar` directly from the `lib/` folder of your packaged Data Foundry distribution (or download it from Maven Central):

````bash
# Option 1: Copy from packaged Data Foundry distribution
cp /home/data/foundry/current/lib/com.h2database.h2-2.5.252.jar /home/data/scripts/database/

# Option 2: Download directly from Maven Central
curl -fsSL -o /home/data/scripts/database/com.h2database.h2-2.5.252.jar \
  https://repo1.maven.org/maven2/com/h2database/h2/2.5.252/h2-2.5.252.jar
````

> **Upgrading from H2 1.4.x (`v0.9.40` or earlier):**
> Keep your old `/home/data/scripts/database/com.h2database.h2-1.4.199.jar` in place alongside `com.h2database.h2-2.5.252.jar`, stop both `foundry.service` and `h2.service`, ensure ~3–4× the `.mv.db` size in free disk space, and run `./tools/h2-migration/migrate_h2.sh /home/data/foundry/data/play /home/data/foundry/data/datafoundry` (override JVM memory/stack via `JAVA_OPTS` if needed) before starting the updated `h2.service`.
> In `/home/data/foundry/conf/application.conf`, update the TCP connection URL to:
> `db.default.url="jdbc:h2:tcp://localhost/datafoundry;MODE=MySQL;NON_KEYWORDS=END"`
> See `documentation/_Setup/Administrators/DatabaseAdministration.md` and `tools/h2-migration/README.md` for full details.

### Installing `h2.service`

Look at the local `h2.service` file and install it in:

````
/etc/systemd/system/h2.service
````

Reload systemd after creating or updating `h2.service`:

````
sudo systemctl daemon-reload
````

Start it for a first test:

````
sudo systemctl start h2.service
````

Stop it for a first test:

````
sudo systemctl stop h2.service
````

Install it:

````
sudo systemctl enable h2.service
````

## Nginx

### Logging settings

````
	##
    # Logging Settings
    ##
    log_format timed_combined '$remote_addr - $remote_user [$time_local] ' '"$request" $status $body_bytes_sent ' '"$http_referer" "$http_user_agent" ' '$request_time $upstream_response_time $pipe';

    access_log /var/log/nginx/access.log timed_combined;
    error_log /var/log/nginx/error.log;

````

### Upstream settings

````
 upstream foundry-backend {
      zone upstreams 64K;
      server 127.0.0.1:8888;

      keepalive 32;
}

````


## Foundry service

See `foundry.service`

How to check the output of a service: 

````
journalctl -u h2
````

````
journalctl -u foundry
````



