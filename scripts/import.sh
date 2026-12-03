#!/bin/bash

# PAIKKA Import Script
# Runs PAIKKA in import mode with required JVM flags

# Usage function
usage() {
    echo "Usage: $0 [OPTIONS] <pbf_file>"
    echo ""
    echo "Imports OSM PBF data into PAIKKA format"
    echo ""
    echo "Required Arguments:"
    echo "  pbf_file              Path to the OSM PBF file to import"
    echo ""
    echo "Options:"
    echo "  --jar-file PATH       Path to the PAIKKA jar file (auto-detected if not provided)"
    echo "  --data-dir PATH       Directory to store processed data (default: ./)"
    echo "  --tmp-dir PATH        Scratch directory for RocksDB temp data (default: <data-dir>/tmp)"
    echo "  --memory SIZE         JVM maximum heap size (default: 16g)"
    echo "  --initial-memory SIZE JVM initial heap size (default: 2g)"
    echo "  --threads NUM         Maximum number of import threads (default: half of CPU cores)"
    echo "  --history             Store inline historical timelines (requires a history .osh.pbf)"
    echo "  -h, --help            Show this help message"
    echo ""
    echo "Examples:"
    echo "   $0 planet-latest.osm.pbf"
    echo "   $0 --jar-file /app/app.jar --data-dir /opt/paikka/data europe-latest.osm.pbf"
    echo "   $0 --memory 32g --threads 8 germany-latest.osm.pbf austria-latest.osm.pbf"
    echo "   $0 --data-dir ./data --memory 16g oceania-latest.osm.pbf"
    echo ""
    echo "Requirements:"
    echo "  - Java 25 or higher"
    echo "  - PAIKKA jar file in target/ directory or provided via --jar-file"
    echo "  - Sufficient RAM (recommended: 32GB+ for planet)"
    exit 1
}

# Default values
JAR_FILE=""
DATA_DIR="./"
TMP_DIR="${TMP_DIR:-}"
IMPORT_MEMORY="${IMPORT_MEMORY:-16g}"
IMPORT_INITIAL_MEMORY="${IMPORT_INITIAL_MEMORY:-2g}"
IMPORT_THREADS="${IMPORT_THREADS:-}"
HISTORY_ENABLED="${HISTORY_ENABLED:-false}"
PBF_FILES=()

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --jar-file)
            JAR_FILE="$2"
            shift 2
            ;;
        --data-dir)
            DATA_DIR="$2"
            shift 2
            ;;
        --tmp-dir)
            TMP_DIR="$2"
            shift 2
            ;;
        --memory)
            IMPORT_MEMORY="$2"
            shift 2
            ;;
        --initial-memory)
            IMPORT_INITIAL_MEMORY="$2"
            shift 2
            ;;
        --threads)
            IMPORT_THREADS="$2"
            shift 2
            ;;
        --history)
            HISTORY_ENABLED="true"
            shift
            ;;
        -h|--help)
            usage
            ;;
        -*)
            echo "Error: Unknown option: $1"
            echo ""
            usage
            ;;
        *)
            PBF_FILES+=("$1")
            shift
            ;;
    esac
done

# Check if any PBF file argument is provided
if [ ${#PBF_FILES} -eq 0 ]; then
    echo "Error: At least one PBF file argument required"
    echo ""
    usage
fi

# Verify each PBF file exists
for f in ${PBF_FILES[@]}; do
    if [ ! -f "$f" ]; then
        echo "Error: PBF file '$f' does not exist"
        exit 1
    fi
done

# Find PAIKKA jar file if not provided
if [ -z "$JAR_FILE" ]; then
    JAR_FILE=$(find target -name "paikka-*.jar" -not -name "*-sources.jar" | head -1)
    
    if [ -z "$JAR_FILE" ]; then
        echo "Error: PAIKKA jar file not found in target/ directory"
        echo "Please run 'mvn clean package' first or provide jar file path via --jar-file"
        exit 1
    fi
fi

# Verify jar file exists
if [ ! -f "$JAR_FILE" ]; then
    echo "Error: JAR file '$JAR_FILE' does not exist"
    exit 1
fi

echo "Starting PAIKKA import..."
echo "PBF files:   ${PBF_FILES[*]}"
echo "Data dir:    $DATA_DIR"
if [ -n "$TMP_DIR" ]; then
    echo "Scratch dir: $TMP_DIR"
fi
echo "Max memory:  $IMPORT_MEMORY"
echo "Init memory: $IMPORT_INITIAL_MEMORY"
echo "JAR file:    $JAR_FILE"
if [ -n "$IMPORT_THREADS" ]; then
    echo "Threads:     $IMPORT_THREADS"
fi
echo "History:     $HISTORY_ENABLED"
echo ""

# Check available system memory
AVAILABLE_MEM_KB=$(grep MemAvailable /proc/meminfo | awk '{print $2}')
AVAILABLE_MEM_GB=$((AVAILABLE_MEM_KB / 1024 / 1024))

echo "System memory:   ${AVAILABLE_MEM_GB}GB available"
echo "Requested heap:  $IMPORT_MEMORY"

# Build JVM arguments with memory management optimizations
JVM_ARGS="-Xms$IMPORT_INITIAL_MEMORY -Xmx$IMPORT_MEMORY"
JVM_ARGS="$JVM_ARGS -XX:+UseG1GC"
JVM_ARGS="$JVM_ARGS -XX:MaxGCPauseMillis=200"
JVM_ARGS="$JVM_ARGS -XX:+UnlockExperimentalVMOptions"
JVM_ARGS="$JVM_ARGS -XX:+UseTransparentHugePages"
JVM_ARGS="$JVM_ARGS --add-exports=java.base/jdk.internal.ref=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-exports=jdk.unsupported/sun.misc=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-opens=jdk.compiler/com.sun.tools.javac=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-opens=java.base/java.lang=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-opens=java.base/java.io=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --add-opens=java.base/java.util=ALL-UNNAMED"
JVM_ARGS="$JVM_ARGS --enable-native-access=ALL-UNNAMED"

# Add thread configuration if specified
if [ -n "$IMPORT_THREADS" ]; then
    JVM_ARGS="$JVM_ARGS -Dpaikka.import.threads=$IMPORT_THREADS"
fi

# Run PAIKKA import with required JVM flags
TMP_ARGS=()
if [ -n "$TMP_DIR" ]; then
    mkdir -p "$TMP_DIR"
    TMP_ARGS=(--tmp-dir "$TMP_DIR")
fi

HISTORY_ARGS=()
if [ "$HISTORY_ENABLED" = "true" ]; then
    HISTORY_ARGS=(--history)
fi

java $JVM_ARGS \
  -jar "$JAR_FILE" \
  --import \
  "${HISTORY_ARGS[@]}" \
  --data-dir "$DATA_DIR" \
  "${TMP_ARGS[@]}" \
  "${PBF_FILES[@]}"

EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "✓ Import completed successfully"
elif [ $EXIT_CODE -eq 134 ]; then
    echo ""
    echo "✗ Import failed: Process was killed (likely out of memory)"
    echo "💡 Try reducing heap size or adding more RAM"
    echo "   Current heap: $IMPORT_MEMORY, Available: ${AVAILABLE_MEM_GB}GB"
    exit 1
else
    echo ""
    echo "✗ Import failed with exit code: $EXIT_CODE"
    exit 1
fi

if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "✓ Import completed successfully"
    echo "✓ Data directory: $DATA_DIR"
    
    # Clean up temporary files to save disk space
    echo ""
    echo "🧹 Cleaning up temporary files..."
    
    # Remove node_cache
    TEMP_DIR="$DATA_DIR/node_cache"
    if [ -d "$TEMP_DIR" ]; then
        echo "  Removing temporary directory: $TEMP_DIR"
        rm -rf "$TEMP_DIR"
        echo "  ✓ Node cache cleaned up"
    fi

    # Remove grid_index
    GRID_DIR="$DATA_DIR/grid_index"
    if [ -d "$GRID_DIR" ]; then
        echo "  Removing temporary directory: $GRID_DIR"
        rm -rf "$GRID_DIR"
        echo "  ✓ Grid index cleaned up"
    fi
    
    echo ""
    echo "✓ You can now start PAIKKA in server mode:"
    echo "  java -Xmx8g -jar \"$JAR_FILE\" --paikka.data-dir=\"$DATA_DIR\""
    echo ""
    echo "💡 To save more disk space, you can also delete:"
    echo "  - The PBF file: $PBF_FILE"
else
    echo ""
    echo "✗ Import failed"
    exit 1
fi
