![](.github/banner.png)

## Official Instance

There is an official instance of PAIKKA running at **https://geo.dedicatedcode.com** that you can use for free. 

**Important notes about this instance:**
- There are **no usage limits or restrictions** – feel free to integrate it into your projects.
- However, there are **no guarantees about availability or SLA** (Service Level Agreement). The service is provided on a best-effort basis.
- The instance is shared among all users. **Please do not abuse it** – excessive or abusive usage will affect everyone else.

Be nice to each other and use the service responsibly.

PAIKKA is a specialized reverse geocoding service designed to provide high-performance location resolution for [Reitti](https://github.com/dedicatedcode/reitti). The name comes from the Finnish word for "place" and is pronounced [ˈpɑi̯kːɑ].

## Overview

PAIKKA provides fast, scalable reverse geocoding capabilities by processing OpenStreetMap data and serving it through a REST API and web interface. It's designed to handle planet-scale datasets efficiently while maintaining low latency for geocoding requests.

As far as we know, PAIKKA is the only reverse geocoder that can tell you **what was at a given coordinate on any past date**, or retrieve a place's **full change history** over time.

## Why PAIKKA?

Standard geocoding solutions often fall short for specific personal tracking needs. PAIKKA was built to solve these challenges:

- **One of a Kind:** No other known reverse geocoder offers point-in-time history. PAIKKA can reconstruct what any location looked like on a past date, or return a place's complete change timeline.
- **Meaningful Results:** Optimized for the specific usage patterns and location data needed for Reitti.
- **Boundary Intelligence:** Unlike many light geocoders, PAIKKA includes administrative boundaries on nodes when available.
- **Resource Efficient:** A computationally light solution that doesn't require massive infrastructure.
- **Portable Data:** Designed so prepared exports can be easily copied to and served from lightweight machines.

## Relationship to Reitti

[Reitti](https://github.com/dedicatedcode/reitti) is a comprehensive personal location tracking and analysis application that helps you understand your movement patterns and significant places. PAIKKA acts as the dedicated "location engine" for Reitti, converting raw GPS
coordinates into human-readable context.

## Point-in-Time History

Most reverse geocoders only ever answer *"what is here right now?"* PAIKKA can also answer *"what was here on this date?"* — and reconstruct the full story of how a place has changed over the years.

As far as we know, this is **unique among reverse geocoders**: no other known service lets you resolve coordinates to how they looked on a past date, or fetch a place's complete change timeline. This makes it possible to re-live movement data from weeks, months, or years ago with the place context that existed *then* — not what exists today.

A few examples:

```bash
# What was at these coordinates at the start of 2011-06-01 (UTC)?
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&date=2011-06-01'

# The full raw timeline of every change at these coordinates
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&history=full'

# A presentation-ready timeline with short-lived edits folded forward
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&history=merged'
```

See [Historical Data (Point-in-Time History)](#historical-data-point-in-time-history) below for how to import a dataset with history enabled.

## Limitations

- Boundary data is dependent on availability within the source nodes.
- Optimized for read-heavy serving; updates require re-importing prepared data.
- Focused strictly on reverse geocoding (coordinates to place).
- **Highly Opinionated POI Selection:** PAIKKA is deliberately selective about which Points of Interest it imports. It only includes POIs with the following OSM tags:
    - `amenity` (e.g., restaurant, school, hospital, fuel, atm)
    - `shop` (e.g., supermarket, clothes, bakery)
    - `tourism` (e.g., hotel, museum, attraction)
    - `leisure` (e.g., fitness_centre, playground, park)
    - `office` (e.g., company, government, insurance)
    - `craft` (e.g., carpenter, electrician, painter)
    - `healthcare` (e.g., hospital, pharmacy, clinic)
    - `emergency` (e.g., ambulance_station, fire_hydrant)
    - `historic` (e.g., monument, archaeological_site)
    - `natural` (e.g., peak, cave, waterfall)
    - `man_made` (e.g., tower, pier, windmill)
    - `place` (e.g., city, town, village, neighborhood)
    - `sport` (e.g., tennis, swimming, fitness)
    - `public_transport` (e.g., stop_position, station)
    - `railway` (stations only)
    - `aeroway` (e.g., aerodrome, helipad)
    - `building` (commercial, retail, industrial, office – but not residential or generic "yes")

  Many common OSM features are explicitly excluded, such as:
    - Natural features like trees and grass
    - Man-made structures like electric-poles, trash cans
    - Amenities like benches, drinking water, picnic tables, and EV charging stations
    - Swimming pools and fountains

  If you need comprehensive POI coverage including all OSM features, **Nominatim** would be a better fit for your use case. While it would be technically possible to import the complete unfiltered dataset, this was never the intended design and has not been tested.

## Features

- **High performance geocoding** – Fast and efficient reverse geocoding
- **Point-in-time history** – Resolve coordinates to how they looked on any past date, or fetch a place's complete change timeline — something no other known reverse geocoder matches
- **RESTful API** – Simple HTTP endpoints for geocoding operations
- **Web Dashboard** – Administrative interface for monitoring and statistics
- **Boundary support** – Administrative boundary data for hierarchical location information
- **Health monitoring** - Built-in health check endpoints
- **Secure** - Password-protected admin interface with security features

## API Endpoints

### Public API
- `GET /api/v1/health` - Health check endpoint
- `GET /api/v1/reverse?lat={lat}&lon={lon}[&lang={lang}][&limit={limit}][&unnamedBuildings={count}][&date={date}][&history=none|summary|full|merged]` - Reverse geocoding or querying a point-in-time snapshot
- `GET /api/v1/geometry/{osmId}` - Retrieve geometry for OSM objects
- `GET /api/v1/geometry/{dataVersion}/{osmId}[?date={date}]` - Retrieve current or historical boundary geometry
- `GET /api/v1/extracts` - List all available regional extracts (countries & states, keyed by OSM relation ID) and current `dataVersion` (when `EXTRACTS_ENABLED=true`)
- `GET /api/v1/extracts/cached` - List already built/cached atomic extracts for the current `dataVersion` (with exact byte sizes and manifest URLs)
- `GET /api/v1/extracts/{dataVersion}/cached` - List already built/cached atomic extracts for a specific `dataVersion`
- `GET /api/v1/extracts/{dataVersion}/{regionId}/manifest.json` - Retrieve chunk manifest (for atomic regions) or child aggregation manifest (for countries with state subdivisions). `{regionId}` accepts a numeric OSM relation ID or a case-insensitive ISO 3166-1 alpha-2 country code (e.g. `DE`)
- `POST /api/v1/extracts/{dataVersion}/{regionId}` - Trigger on-the-fly generation of an uncached atomic regional extract
- `GET /api/v1/extracts/{dataVersion}/{regionId}/parts/{index}.bin` - Download an immutable 64 MB extract chunk

### Web Interface
- `GET /` - About page with project information
- `GET /login` - Admin login page
- `GET /admin/stats` - Admin dashboard (requires authentication)

## Data Preparation

### Prerequisites

- Java 25 or higher
- osmium-tool (for filtering OSM data)

### Obtaining OSM Data

Before you can import data into PAIKKA, you need to obtain an OSM PBF file. Here are the main sources:

#### Geofabrik (Recommended for regional extracts)

[Geofabrik](https://download.geofabrik.de/) provides regularly updated OSM extracts for various regions. Their data is already clipped to geographic boundaries, making it ideal for country or regional imports.

**Popular downloads:**
- [Europe](https://download.geofabrik.de/europe.html) – Individual countries and regions
- [North America](https://download.geofabrik.de/north-america.html) – Countries and states
- [Asia](https://download.geofabrik.de/asia.html) – Countries and regions
- [Planet file](https://download.geofabrik.de/planet.html) – Complete global dataset

**Example:** To download Germany:
```bash
wget https://download.geofabrik.de/europe/germany-latest.osm.pbf
```

#### Planet file (Full global dataset)

For planet-scale imports, download the full planet file:
- [Planet PBF](https://planet.openstreetmap.org/pbf/) – Updated weekly
- [Planet Mirrors](https://wiki.openstreetmap.org/wiki/Planet.osm#Planet.osm_mirrors) – Various download mirrors

**Warning:** The planet file is extremely large (tens of gigabytes). Processing it requires significant time and resources. For most use cases, a regional extract from Geofabrik is sufficient.

#### OSM.org (Direct exports)

The [OpenStreetMap website](https://www.openstreetmap.org/export/) allows you to export custom areas using their "Export" feature. This is useful if you need a specific region that isn't available as a pre-made extract.

### Sizing Considerations

| Dataset    | original | filtered... | time taken | reduction | during import | imported | time taken | reduction |
|------------|----------|-------------|------------|-----------|---------------|----------|------------|-----------|
| Planet     | 86 GB    | 36 GB       | 40 min     | ~57%      | ~250 GB       | ~65 GB   | ~11 h      | ~25%      |
| Germany    | 4.4 GB   | 1.8 GB      | 2 min      | ~59%      | ~14.4 GB      | 3,81 GB  | ~18 min    | ~13%      |
| Netherland | 1.4 GB   | 394 MB      | 30 s       | ~70%      | ~2,69 GB      | 705,7 MB | ~3 min     | ~50%      |

<details>
<summary>Hardware & Environment Details</summary>

The above benchmarks were performed on the following hardware:

- **CPU:** AMD Ryzen 7 5825U with Radeon Graphics (8 cores, 16 threads, 4.5 GHz max)
- **Memory:** 32 GiB system RAM
- **Storage:** pbf on ZFS Pool on 4 HDD, import folder an nvme drive

**Import Command Used:**
```bash
docker run -ti -v ./:/data dedicatedcode/paikka:develop import --memory 16G --threads 10 --data-dir /data/import/ planet-filtered.pbf
```

**Memory Considerations:**

The `--memory` flag (e.g., `--memory 16G`) controls the JVM heap size only. RocksDB requires additional memory beyond the heap for its block cache and internal structures. For optimal performance with large imports, ensure your system has significantly more RAM available than
the heap size specified. As a guideline, a 16GB heap typically works well on systems with 24-32GB of RAM for medium-sized countries, while planet imports benefit from 32GB+ heap on systems with 64GB+ RAM.

**Swap Space:**

Ensure adequate swap space is available. During import, memory usage can spike due to RocksDB's internal buffering and compaction operations. Without sufficient swap, the system may invoke the OOM killer to terminate processes when memory limits are exceeded. A good rule of
thumb is to have swap space at least equal to or larger than the JVM heap size (e.g., 16GB heap with 16GB+ swap).

**Storage Considerations:**

A fast NVMe drive or RAID configuration significantly improves import times. The import process involves heavy random I/O operations during the RocksDB compaction phase. Slower storage can double or triple import times compared to fast NVMe storage. 
Or put in other words, a Planet-PBF import took 85h on my system when having everything on the ZFS Pool. When putting the import folder on a NVME drive, the whole import took around 11h. 

</details>

### Quick Start

PAIKKA includes helper scripts to simplify data preparation:

1. **Filter OSM data** (recommended to reduce file size):
   ```bash
   ./scripts/filter_osm.sh input.osm.pbf filtered.osm.pbf
   ```

2. **Import the data**:
   ```bash
   ./scripts/import.sh filtered.osm.pbf
   ```

### Historical Data (Point-in-Time History)

PAIKKA's one-of-a-kind point-in-time history requires importing a history extract. PAIKKA can store inline historical timelines for POIs, buildings and
administrative boundaries. Modern lookups remain the default and are not
slowed down unless history is requested.

#### 1. Obtain a history extract

Use the full history planet file, or cut a region with `osmium extract -H`:

```bash
# Example: Berlin from a local full-history planet file
osmium extract -H -b 13.0,52.3,13.8,52.7 \
  history-latest.osm.pbf -o berlin-history.osh.pbf --overwrite
```

#### 2. Filter history and preserve geometry/deletions

```bash
./scripts/filter_history.sh history-latest.osm.pbf planet-history-filtered.osh.pbf
```

The script intentionally uses two osmium passes:

1. `osmium tags-filter -R` selects relevant POIs, buildings, addresses and
   boundaries. `-R` is required for correct history filtering.
2. `osmium getid -H -r -t` recovers **all versions** of the selected IDs and
   all referenced nodes/ways, including `visible="false"` deletion versions.

Do not use `filter_osm.sh` for history files; its one-pass mode does not
preserve referenced history.

#### 3. Import with history enabled

```bash
./scripts/import.sh --history planet-history-filtered.osh.pbf
```

or directly:

```bash
java -jar paikka-app.jar --import --history \
  --pbf-file planet-history-filtered.osh.pbf --data-dir ./data
```

Historical imports are expected to use roughly 1.3–1.5× the modern bundle
size and 1.4–1.7× the modern import time. Use a fast scratch disk.

#### 4. Query point-in-time snapshots

```bash
# State valid at the start of 2011-06-01 (UTC)
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&date=2011-06-01'

# Full raw historical timeline in the response
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&history=full'

# Presentation-merged timeline: short-lived edits are folded forward
curl 'http://localhost:8080/api/v1/reverse?lat=52.52&lon=13.405&history=merged'

# Historical boundary geometry
curl 'http://localhost:8080/api/v1/geometry/latest/12345?date=2011-06-01'
```

`date` accepts `YYYY-MM-DD` (interpreted as 00:00:00 UTC) or an ISO-8601
instant. `history` accepts `none` (default), `summary` (validity and names),
`full` (raw timeline entries with names/address/validity) or `merged`
(raw timeline coalesced for presentation). `merged` folds states shorter than
`paikka.query.history-merge-threshold-seconds` into the following state; the
stored timeline and `date` snapshots remain exact. The geometry endpoint also
accepts `history=full` and returns `current` plus the stored `history` array.
The server-wide switch `paikka.query.history-enabled=false` disables date and
history queries.

If the dataset was imported without `--history`, `date` requests return
`400`; modern requests continue to work unchanged.

#### Historical limitations

- Only significant stored-state changes create timeline entries. Tag edits
  that do not change the stored name/type/address/geometry are merged.
- POIs/buildings that moved across S2 shards are duplicated into each shard
  they occupied; results are deduplicated by OSM type and ID.
- Building containment is resolved at query time and is date-aware. Boundary
  hierarchy is baked at the start of each POI interval.
- Building geometry uses the node/way versions active at the relevant OSM
  version timestamp. Node-only edits that do not change the stored geometry
  beyond the configured tolerance are ignored.
- Boundary geometry changes are tracked at relation and member-way versions;
  node-only edits that do not change the simplified boundary beyond tolerance
  are merged.
- Historical input must be sorted by OSM type, ID and version (as produced by
  osmium and planet history files).

### Running with Docker

Alternatively, you can use Docker to prepare and import data. The container includes the required scripts and osmium-tool.

#### Prerequisites

- Docker installed
- A PBF file with OSM data

#### Prepare the data (filter OSM data)

Run the `prepare` script to filter the OSM data. Mount a local directory containing your input PBF file and specify the output filename:

```bash
docker run -v /path/to/your/data:/data dedicatedcode/paikka prepare input.osm.pbf filtered.osm.pbf
```

For historical inputs, use `prepare-history` instead. It performs the two-step
history filter described above:

```bash
docker run -v /path/to/your/data:/data dedicatedcode/paikka prepare-history \
  history-latest.osm.pbf history-filtered.osh.pbf
```

Then import with `--history`:

```bash
docker run -ti -v /path/to/your/data:/data --memory 16g \
  dedicatedcode/paikka:latest import history-filtered.osh.pbf --history --threads 10
```

- Replace `/path/to/your/data` with the absolute path to your local directory
- `input.osm.pbf` is your source OSM data file and should be located inside the mounted directory
- `filtered.osm.pbf` is the output filtered file that will be created in your mounted directory

#### Import the data

Run the `import` script to import the filtered data into the data directory:

```bash
docker run -ti \
  -v /path/to/your/data:/data \
  --memory 16g \
  dedicatedcode/paikka:latest \
  import filtered.osm.pbf --memory 16g --threads 10
```

Parameters:
- `--memory`: JVM heap size (e.g., `16g`, `32g`)
- `--threads`: Number of import threads (default: `10`)
- `--data-dir`: Directory to store imported data (default: `/data` inside container)

After import completes, your data directory will contain the processed data files ready for the service.

#### Running the service with Docker

To run the PAIKKA service itself:

```bash
docker run -d \
  -v /path/to/your/data:/data \
  -v /path/to/stats:/stats \
  -p 8080:8080 \
  -e ADMIN_PASSWORD=your-secure-password \
  dedicatedcode/paikka:latest
```

- `/data` directory contains the processed POI and geometry data
- `/stats` directory contains the statistics database
- The service runs on port 8080
- Admin interface requires `ADMIN_PASSWORD` to be set

#### Docker Environment Variables

When running with Docker, you can configure the service using environment variables:

| Environment Variable | Purpose | Default Value |
|---------------------|---------|---------------|
| `DATA_DIR` | Directory where processed data is stored | `/data` |
| `MAX_IMPORT_THREADS` | Maximum number of threads for data import | `10` |
| `IMPORT_CHUNK_SIZE` | Number of elements processed per import chunk | `100000` |
| `HISTORY_ENABLED` | Import inline historical timelines | `false` |
| `HISTORY_MAX_ENTRIES` | Maximum significant states per entity (0 = unlimited) | `0` |
| `HISTORY_GEOMETRY_TOLERANCE` | Geometry change tolerance in degrees | `0.000001` |
| `HISTORY_NODE_MOVE_THRESHOLD_METERS` | Minimum point-POI movement for a new state | `10.0` |
| `QUERY_HISTORY_ENABLED` | Allow `date`/`history` queries | `true` |
| `QUERY_HISTORY_DEFAULT_MODE` | Default history mode (`none`, `summary`, `full`) | `none` |
| `QUERY_HISTORY_MAX_ENTRIES` | Maximum history entries returned per result | `50` |
| `QUERY_HISTORY_MERGE_THRESHOLD_SECONDS` | States shorter than this are folded in `history=merged` | `60` |
| `MAX_RESULTS` | Maximum number of results returned by API | `500` |
| `DEFAULT_RESULTS` | Default number of results when not specified | `10` |
| `DEFAULT_UNNAMED_BUILDINGS` | Default number of nearby unnamed buildings included in results | `3` |
| `MAX_UNNAMED_BUILDINGS` | Maximum number of nearby unnamed buildings allowed per query | `5` |
| `NEARBY_BUILDING_RADIUS_KM` | Maximum distance (km) for nearby unnamed buildings to be included | `0.05` |
| `BASE_URL` | Base URL for the service (used in responses) | `http://localhost:8080` |
| `POI_BLOCK_CACHE_MB` | RocksDB block cache for POI shards (native memory) | `768` |
| `BUILDINGS_BLOCK_CACHE_MB` | RocksDB block cache for building shards (native memory) | `1024` |
| `BOUNDARIES_BLOCK_CACHE_MB` | RocksDB block cache for boundary geometries (native memory) | `256` |
| `BUILDING_INDEX_MAX_SHARDS` | Maximum building shards indexed per request | `64` |
| `BUILDING_INDEX_MAX_BYTES` | Maximum building index memory per request (bytes) | `16777216` |
| `SLOW_QUERY_THRESHOLD_MS` | Log queries slower than this with phase timings | `200` |
| `STATS_DB_PATH` | Path to the statistics database | `/stats/stats.db` |
| `ADMIN_PASSWORD` | Password for admin interface access (required) | _(empty - admin interface disabled if not set)_ |
| `EXTRACTS_ENABLED` | Enable on-the-fly regional extract generation and serving endpoints | `false` |
| `EXTRACTS_CACHE_DIR` | Local disk cache directory for generated regional extracts | `/extract-cache` |
| `EXTRACTS_MAX_CACHE_SIZE_GB` | Maximum local LRU disk cache size for extracts (GB) | `20` |
| `EXTRACTS_CHUNK_SIZE_MB` | Immutable download chunk size in MB (kept well below Cloudflare's 512 MB limit) | `64` |
| `EXTRACTS_MAX_QUEUE_SIZE` | Maximum number of queued extract build jobs | `32` |
| `EXTRACTS_BUILDS_PER_IP_PER_HOUR` | Max uncached atomic extract builds triggered per IP per hour | `60` |
| `EXTRACTS_TRUST_CLOUDFLARE_IP` | Use `CF-Connecting-IP` header for extract rate limiting | `false` |
| `EXTRACTS_MAX_COVERING_AREA_KM2` | Maximum allowed S2 covering area per atomic extract (km²) | `5000000.0` |
| `EXTRACTS_MIN_SUBDIVISION_AREA_KM2` | Minimum country area (km²) to subdivide into state-level atomic extracts | `10000.0` |
| `EXTRACTS_MIN_SUBDIVISION_COVERAGE_RATIO` | Minimum fraction of country area covered by level-4 children to subdivide | `0.5` |
| `EXTRACT_SOURCE_URL` | Upstream Paikka URL to auto-sync regional extracts from on startup | _(empty)_ |
| `EXTRACT_REGIONS` | Comma-separated OSM relation IDs or ISO 3166-1 alpha-2 country codes to auto-sync (e.g. `DE,62422`) | _(empty)_ |
| `APP_LOG_LEVEL` | Log level for the application (`DEBUG`, `INFO`, `WARN`, `ERROR`) | `INFO` |
| `ROOT_LOG_LEVEL` | Root log level | `WARN` |

**Note:** The admin interface is disabled if `ADMIN_PASSWORD` is not set. To enable admin features, you must provide a password.

Example with custom configuration:

```bash
docker run -d \
  -v /path/to/your/data:/data \
  -v /path/to/stats:/stats \
  -p 8080:8080 \
  -e MAX_RESULTS=1000 \
  -e DEFAULT_RESULTS=20 \
  -e ADMIN_PASSWORD=your-secure-password \
  -e APP_LOG_LEVEL=DEBUG \
  dedicatedcode/paikka:latest
```

### Examples

```bash
# Filter and import a country extract
./scripts/filter_osm.sh germany-latest.osm.pbf germany-filtered.osm.pbf
./scripts/import.sh --data-dir ./data --memory 16g germany-filtered.osm.pbf 

# Import planet data with custom settings
./scripts/filter_osm.sh planet-latest.osm.pbf planet-filtered.osm.pbf
./scripts/import.sh --data-dir /opt/paikka/data --memory 32g --threads 8 planet-filtered.osm.pbf
 
# Import multiple files at once
./scripts/import.sh --data-dir /opt/paikka/data --memory 32g --threads 8 germany-filtered.osm.pbf switzerland-filtered.osm.pbf 
```

The scripts handle all the technical details including memory management, JVM optimization, and cleanup.

## Running the Service

### Development Mode

```bash
mvn spring-boot:run
```

### Production Mode

```bash
java -Xmx8g -jar target/paikka-*.jar --paikka.data-dir=/path/to/data
```

## Running with Docker Compose

Docker Compose provides an easy way to run PAIKKA with persistent volumes for data and statistics.

### Prerequisites

- Docker installed
- Docker Compose installed
- An OSM PBF file (optional, for importing data)

### Quick Start

1. Create a `docker-compose.yml` file with the following content:

```yaml
version: '3.8'

services:
  paikka:
    image: dedicatedcode/paikka:latest
    restart: unless-stopped
    env_file:
      - .env
    ports:
      - "8080:8080"
    environment:
      - ADMIN_PASSWORD=your-password-here
      - BASE_URL=http://localhost:8080
    volumes:
      - paikka-data:/data
      - paikka-stats:/stats

volumes:
  paikka-data:
  paikka-stats:
```

2. Create a `.env` file in the same directory to configure your environment variables:

```bash
# Example .env file
ADMIN_PASSWORD=your-secure-password
BASE_URL=http://localhost:8080
MAX_RESULTS=500
DEFAULT_RESULTS=10
MAX_IMPORT_THREADS=10
APP_LOG_LEVEL=INFO
```

3. Start the service:
   ```bash
   docker compose up -d
   ```

4. Verify the service is running:
   ```bash
   curl 'http://localhost:8080/api/v1/health'
   ```

### Important: Admin Password
The admin interface requires a password to be set via the `ADMIN_PASSWORD` environment variable. If not set, the admin endpoints will be inaccessible. Set it in your `.env` file or docker-compose configuration.

### Volume Management

Docker Compose creates two persistent volumes:

| Volume         | Description               | Mount Point |
|----------------|---------------------------|-------------|
| `paikka-data`  | POI and geometry data     | `/data`     |
| `paikka-stats` | Query statistics database | `/stats`    |

To view or backup the data:
```bash
# List volumes
docker volume ls

# Inspect volume mount point
docker volume inspect paikka_paikka-data
```

### Stopping the Service

```bash
# Stop the service
docker compose down

# Stop and remove volumes (deletes all data)
docker compose down -v
```

### Updating

To update to a new version:

```bash
docker compose pull
docker compose up -d
```

### Configuration

Configure the service using environment variables or application properties. The Docker version uses the following Spring profile properties:

```properties
# Data directory (Docker default: /data)
paikka.data-dir=${DATA_DIR:/data}

# Import configuration
paikka.import.threads=${MAX_IMPORT_THREADS:10}
paikka.import.chunk-size=${IMPORT_CHUNK_SIZE:100000}
paikka.import.history-enabled=${HISTORY_ENABLED:false}
paikka.import.history-max-entries=${HISTORY_MAX_ENTRIES:0}
paikka.import.history-geometry-tolerance=${HISTORY_GEOMETRY_TOLERANCE:0.000001}
paikka.import.history-node-move-threshold-meters=${HISTORY_NODE_MOVE_THRESHOLD_METERS:10.0}

# Query configuration
paikka.query.max-results=${MAX_RESULTS:500}
paikka.query.default-results=${DEFAULT_RESULTS:10}
paikka.query.default-unnamed-buildings=${DEFAULT_UNNAMED_BUILDINGS:1}
paikka.query.max-unnamed-buildings=${MAX_UNNAMED_BUILDINGS:3}
paikka.query.nearby-building-radius-km=${NEARBY_BUILDING_RADIUS_KM:0.05}
paikka.query.base-url=${BASE_URL:http://localhost:8080}
paikka.query.history-enabled=${QUERY_HISTORY_ENABLED:true}
paikka.query.history-default-mode=${QUERY_HISTORY_DEFAULT_MODE:none}
paikka.query.history-max-entries=${QUERY_HISTORY_MAX_ENTRIES:50}

# Read-side RocksDB caches (native memory)
paikka.rocksdb.poi-block-cache-size-mb=${POI_BLOCK_CACHE_MB:768}
paikka.rocksdb.buildings-block-cache-size-mb=${BUILDINGS_BLOCK_CACHE_MB:1024}
paikka.rocksdb.boundaries-block-cache-size-mb=${BOUNDARIES_BLOCK_CACHE_MB:256}

# Per-request building lookup
paikka.query.building-index-max-shards=${BUILDING_INDEX_MAX_SHARDS:64}
paikka.query.building-index-max-bytes=${BUILDING_INDEX_MAX_BYTES:16777216}
paikka.query.slow-query-threshold-ms=${SLOW_QUERY_THRESHOLD_MS:200}

# Statistics database path (Docker default: /stats/stats.db)
paikka.stats-db-path=${STATS_DB_PATH:/stats/stats.db}

# Admin password (required for admin interface)
paikka.admin.password=${ADMIN_PASSWORD:}

# Logging
logging.level.com.dedicatedcode.paikka=${APP_LOG_LEVEL:INFO}
logging.level.root=${ROOT_LOG_LEVEL:WARN}
```

| Property | Description | Default Value (Docker) |
|----------|-------------|------------------------|
| `server.port` | HTTP server port | `8080` |
| `server.compression.enabled` | Enable HTTP response compression | `true` |
| `server.compression.min-response-size` | Minimum response size to trigger compression (bytes) | `1024` |
| `server.compression.mime-types` | MIME types to compress | `text/plain,application/json` |
| `spring.web.resources.cache.cachecontrol.max-age` | Static resource cache max age (seconds) | `31536000` |
| `paikka.data-dir` | Directory where processed data is stored | `/data` |
| `paikka.import.threads` | Number of threads for data import | `10` |
| `paikka.import.chunk-size` | Number of elements to process per chunk | `100000` |
| `paikka.import.history-enabled` | Store inline historical timelines | `false` |
| `paikka.import.history-max-entries` | Maximum significant states per entity (0 = unlimited) | `0` |
| `paikka.import.history-geometry-tolerance` | Geometry change tolerance in degrees | `0.000001` |
| `paikka.import.history-node-move-threshold-meters` | Minimum point-POI movement for a new state | `10.0` |
| `paikka.query.history-enabled` | Allow `date`/`history` queries | `true` |
| `paikka.query.history-default-mode` | Default history mode (`none`, `summary`, `full`) | `none` |
| `paikka.query.history-max-entries` | Maximum history entries returned per result | `50` |
| `paikka.query.history-merge-threshold-seconds` | States shorter than this are folded in `history=merged` | `60` |
| `paikka.query.max-results` | Maximum number of results returned by API | `500` |
| `paikka.query.default-results` | Default number of results when not specified | `10` |
| `paikka.query.default-unnamed-buildings` | Default number of nearby unnamed buildings included in results | `1` |
| `paikka.query.max-unnamed-buildings` | Maximum number of nearby unnamed buildings allowed per query | `3` |
| `paikka.query.nearby-building-radius-km` | Maximum distance (km) for nearby unnamed buildings to be included | `0.05` |
| `paikka.query.base-url` | Base URL for the service (used in responses) | `http://localhost:8080` |
| `paikka.rocksdb.poi-block-cache-size-mb` | RocksDB block cache for POI shards (native memory) | `768` |
| `paikka.rocksdb.buildings-block-cache-size-mb` | RocksDB block cache for building shards (native memory) | `1024` |
| `paikka.rocksdb.boundaries-block-cache-size-mb` | RocksDB block cache for boundary geometries (native memory) | `256` |
| `paikka.query.building-index-max-shards` | Maximum building shards indexed per request | `64` |
| `paikka.query.building-index-max-bytes` | Maximum building index memory per request (bytes) | `16777216` |
| `paikka.query.slow-query-threshold-ms` | Log queries slower than this with phase timings | `200` |
| `paikka.stats-db-path` | Path to the statistics database | `/stats/stats.db` |
| `paikka.admin.password` | Password for admin interface access | _(empty - admin interface disabled)_ |
| `logging.level.com.dedicatedcode.paikka` | Application log level | `INFO` |
| `logging.level.root` | Root log level | `WARN` |


### Sample Requests

```bash
# Health check
curl 'http://localhost:8080/api/v1/health'

# Reverse geocoding (Helsinki, Finland)
curl 'http://localhost:8080/api/v1/reverse?lat=60.1699&lon=24.9384'

# Reverse geocoding with language preference
curl 'http://localhost:8080/api/v1/reverse?lat=60.1699&lon=24.9384&lang=fi'

# Point-in-time snapshot (history-enabled datasets only)
curl 'http://localhost:8080/api/v1/reverse?lat=52.5200&lon=13.4050&date=2011-06-01&history=summary'

# Full raw historical timeline for a result
curl 'http://localhost:8080/api/v1/reverse?lat=52.5200&lon=13.4050&history=full'

# Presentation-merged timeline for a result
curl 'http://localhost:8080/api/v1/reverse?lat=52.5200&lon=13.4050&history=merged'

# Get geometry for OSM object
curl 'http://localhost:8080/api/v1/geometry/12345'

# Get historical boundary geometry
curl 'http://localhost:8080/api/v1/geometry/latest/12345?date=2011-06-01'
```

### Benchmarking

A reverse-geocoding benchmark is included for measuring both single-request latency and concurrent throughput:

```bash
# Latency and throughput against the local instance
./scripts/benchmark.sh

# Latency only, with more samples
./scripts/benchmark.sh --mode latency --runs 100

# Throughput only, trying several concurrency levels
./scripts/benchmark.sh --mode throughput --concurrency 1,8,32 --requests 20000

# Benchmark the live instance
./scripts/benchmark.sh --url https://geo.dedicatedcode.com --limit 5
```

The default POIs are defined in `scripts/benchmark-pois.csv` (`name,lat,lon`). The script reports min, mean, p50, p90, p95, p99, and max latency, plus requests per second for each concurrency level. Results are written as CSV when `--csv FILE` is supplied.

Latency metrics are warm-JIT/warm-cache steady-state numbers. For cold-start measurements, restart the server and run with `--warmup 0`.

### Web Interface

- Visit `http://localhost:8080/` for the about page
- Visit `http://localhost:8080/login` to access the admin dashboard (requires `ADMIN_PASSWORD` to be set)

## Regional Extracts

A planet-scale PAIKKA instance can generate and serve regional extracts keyed by **OSM relation ID** (state-level `admin_level=4` atomic packs, with `admin_level=2` countries as aggregation manifests or atomic micro-states) **on the fly** directly from its live RocksDB stores — with bounded local disk usage via an LRU cache and zero duplicate country+state storage.

### Serving Extracts (Upstream / Planet Instance)

During import, PAIKKA writes `<DATA_DIR>/extract_catalog.json` alongside `paikka_metadata.json` so startup and `/admin/refresh-db` load the region catalog instantly without scanning RocksDB.

Enable extract serving via environment variables:

```bash
EXTRACTS_ENABLED=true
EXTRACTS_CACHE_DIR=/extract-cache
EXTRACTS_MAX_CACHE_SIZE_GB=20
EXTRACTS_CHUNK_SIZE_MB=64
EXTRACTS_BUILDS_PER_IP_PER_HOUR=60
EXTRACTS_TRUST_CLOUDFLARE_IP=true
```

- Atomic extracts (states, or micro-states/undivided countries) are built asynchronously in a single background worker (using `ReadOptions.setFillCache(false)` so live reverse-geocoding caches are not evicted) and stored as uncompressed tar archives sliced into immutable 64 MB chunks.
- Countries with level-4 subdivisions are never built as monolithic archives; `GET /api/v1/extracts/{dataVersion}/{osmId}/manifest.json` immediately returns an immutable aggregation manifest listing `children[]` so each state pack is built and cached once.
- `GET /api/v1/extracts` lists all available regions (with names, admin levels, parent/child IDs, bounds, and `areaKm2`); `GET /api/v1/extracts/cached` lists already-built atomic extracts with exact byte sizes. Read-only `GET` CORS is enabled on `/api/v1/extracts/**` for external dashboards.
- `GET` requests never trigger builds; only `POST /api/v1/extracts/{dataVersion}/{osmId}` enqueues an uncached atomic build (rate-limited per IP, with geometry-required and covering-area guards).
- When `/admin/refresh-db` loads a new `dataVersion`, old cached extracts are automatically purged.
- **Cloudflare Free Tier caching:** Add a Cache Rule matching `URI Path starts with /api/v1/extracts/` → **Eligible for cache** (respect origin `Cache-Control`). Cached/aggregate manifests and 64 MB chunks emit `Cache-Control: public, max-age=31536000, immutable`, while in-progress/uncached responses and `/cached` emit `no-store`.

### Consuming Single or Multiple Extracts (Self-Hosted Instance)

PAIKKA can load one or more regional extracts side by side from `<DATA_DIR>/extracts/<OSM_ID>/` while sharing a single set of RocksDB block caches (constant memory regardless of how many regions are loaded; when loading dozens of state packs, ensure the container file-descriptor limit `ulimit -n` is at least `4096`).

Requesting an aggregate country by its OSM ID or ISO country code (e.g. `DE` or `51477` for Germany) automatically expands and downloads all of its atomic state packs, or you can request individual state OSM IDs directly (e.g. `62422` for Berlin):

**Option 1 — CLI download:**
```bash
java -jar paikka-app.jar --download-extracts DE,62422 \
  --extract-source https://geo.dedicatedcode.com \
  --data-dir /path/to/data
```

**Option 2 — Automatic startup sync in Docker:**
```bash
docker run -d \
  -v /path/to/your/data:/data \
  -v /path/to/stats:/stats \
  -p 8080:8080 \
  -e EXTRACT_SOURCE_URL=https://geo.dedicatedcode.com \
  -e EXTRACT_REGIONS=DE,62422 \
  dedicatedcode/paikka:latest
```

Each chunk is verified with SHA-256 and streamed straight into `/data/extracts/<OSM_ID>/` without storing a second full copy of the archive on disk. Already up-to-date regions are skipped automatically.

## Integration with Reitti

[Reitti](https://github.com/dedicatedcode/reitti) uses PAIKKA as its default reverse geocoding service. A fresh Reitti installation comes pre-configured with the [official PAIKKA instance](https://geo.dedicatedcode.com), so place names and addresses work out of the box without any additional setup.

That default comes with a trade-off: when Reitti resolves a significant place, the coordinates of that place are sent to `geo.dedicatedcode.com`. No other Reitti data leaves your server, but if you want **maximum privacy**, self-host PAIKKA and keep geocoding entirely on your own infrastructure:

1. Prepare and import an OSM extract as described in [Data Preparation](#data-preparation), then start the service as described in [Running with Docker](#running-with-docker).
2. In Reitti, open **Settings → Geocoding**.
3. Edit the `Paikka` service and replace `https://geo.dedicatedcode.com` with the URL of your own instance, for example `http://paikka.local:8080`.
4. Make sure no other geocoding service that points at an external provider is enabled.

Reitti also supports other geocoders (Nominatim, Photon, GeoApify) and can run without any geocoding service at all — places simply stay unnamed. See the [Reitti Geocoding Guide](https://www.dedicatedcode.com/projects/reitti/latest/configurations/reverse-geocoding/) for details.

## Getting Support

There are multiple ways of getting support:

- Create a (https://github.com/dedicatedcode/paikka/issues/new/choose) in the repository
- Tag me on [Lemmy](https://discuss.tchncs.de/u/danielgraf)
- Join **#reitti** on (https://irc.dedicatedcode.com)

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request to (https://github.com/dedicatedcode/paikka).

## Technology Stack

- **Java 25** – Modern Java runtime with performance improvements
- **Spring Boot** – Application framework with embedded web server
- **RocksDB** – High-performance embedded database for spatial data
- **FlatBuffers** – Efficient serialization for geocoding data
- **S2 Geometry** – Spatial indexing and geometric operations
- **Leaflet** – Interactive maps for the web interface
- **Thymeleaf** – Server-side templating for HTML pages

## License

This project is licensed under the GNU Affero General Public License v3 (AGPLv3) – see the [LICENSE](LICENSE) file for details.

## About

PAIKKA is developed as part of the Reitti ecosystem by (https://github.com/dedicatedcode). It provides the geocoding infrastructure that powers location-based features in Reitti.
