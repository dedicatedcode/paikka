#!/bin/bash
#
#  This file is part of paikka.
#
#  Paikka is free software: you can redistribute it and/or
#  modify it under the terms of the GNU Affero General Public License
#  as published by the Free Software Foundation, either version 3 of
#  the License, or (at your option) any later version.
#
#  Paikka is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Affero General Public License for more details.
#
#  You should have received a copy of the GNU Affero General Public License
#  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
#
# Project Paikka - Historical OSM PBF Filter
#
# Produces a history file containing every version of the POIs, buildings,
# addresses and administrative boundaries relevant to PAIKKA, plus all
# referenced nodes/ways (including visible="false" deletion versions).
#
# Why two steps?
#   `osmium tags-filter` only works correctly on history files with -R, but -R
#   omits the referenced geometry objects. `osmium getid -H -r` then recovers
#   all versions of the selected IDs and their references from the original
#   history file.
#
# Usage:
#   ./scripts/filter_history.sh <history-latest.osm.pbf> <output.osh.pbf>
#
set -euo pipefail

usage() {
    echo "Usage: $0 <input-history.osm.pbf> <output.osh.pbf>"
    echo ""
    echo "Filters an OSM history file for PAIKKA and preserves:"
    echo "  - significant POI/building/address/boundary versions"
    echo "  - all referenced nodes and ways"
    echo "  - visible=false deletion versions"
    echo ""
    echo "Examples:"
    echo "  $0 history-latest.osm.pbf planet-history-filtered.osh.pbf"
    echo "  $0 berlin-history.osh.pbf berlin-paikka-history.osh.pbf"
    echo ""
    echo "Requirements:"
    echo "  - osmium-tool must be installed"
    echo "  - Enough disk space for the selected history plus a temporary file"
    exit 1
}

if [ $# -ne 2 ]; then
    usage
fi

INPUT_FILE="$1"
OUTPUT_FILE="$2"

if [ ! -f "$INPUT_FILE" ]; then
    echo "Error: Input file '$INPUT_FILE' does not exist" >&2
    exit 1
fi

if ! command -v osmium &> /dev/null; then
    echo "Error: osmium-tool is not installed" >&2
    echo "Install with: sudo apt-get install osmium-tool (Ubuntu/Debian)" >&2
    echo "Or: brew install osmium-tool (macOS)" >&2
    exit 1
fi

if ! osmium fileinfo "$INPUT_FILE" 2>/dev/null | grep -q "With history: yes"; then
    echo "Error: '$INPUT_FILE' is not an OSM history file (no history metadata)." >&2
    echo "       Use scripts/filter_osm.sh for modern planet-latest files, or download" >&2
    echo "       https://planet.openstreetmap.org/pbf/full-history/history-latest.osm.pbf instead." >&2
    exit 1
fi

TMP_FILE="$(mktemp "${TMPDIR:-/tmp}/paikka-history-ids.XXXXXX.osm.pbf")"
cleanup() {
    rm -f "$TMP_FILE"
}
trap cleanup EXIT

echo "Starting historical OSM PBF filtering for PAIKKA..."
echo "Input file:  $INPUT_FILE"
echo "Output file: $OUTPUT_FILE"
echo ""

# Step 1: select relevant entity IDs. -R is required for history files.
osmium tags-filter "$INPUT_FILE" \
  -R \
  nwr/amenity!=bench,drinking_water,waste_basket,bicycle_parking,vending_machine,parking_entrance,fire_hydrant,recycling,post_box,atm,loading_ramp,parcel_locker,trolley_bay,charging_station \
  nwr/emergency!=fire_hydrant,defibrillator,fire_service_inlet \
  nw/shop \
  nw/tourism \
  nw/leisure \
  nw/office \
  nw/craft \
  nw/place \
  nw/historic \
  nw/healthcare \
  nw/public_transport \
  nw/railway=station \
  nw/aeroway \
  w/building=yes,commercial,retail,industrial,office,apartments,residential \
  r/boundary=administrative \
  r/type=multipolygon \
  n/addr:* \
  -o "$TMP_FILE" --overwrite

# Step 2: recover all versions of selected objects and all referenced
# nodes/ways. -t drops tags from objects that were only added as references.
osmium getid -H -r -t -I "$TMP_FILE" "$INPUT_FILE" -o "$OUTPUT_FILE" --overwrite

echo ""
echo "✓ Historical filter complete: $OUTPUT_FILE created"
echo "✓ Input file size:  $(du -h "$INPUT_FILE" | cut -f1)"
echo "✓ Output file size: $(du -h "$OUTPUT_FILE" | cut -f1)"
if osmium fileinfo "$OUTPUT_FILE" 2>/dev/null | grep -q "With history: yes"; then
    echo "✓ Output contains history metadata (version/timestamp/visibility)"
else
    echo "Warning: output does not report history metadata; verify the input file." >&2
fi
