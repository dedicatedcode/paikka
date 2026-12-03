#!/bin/bash
#
#  This file is part of paikka.
#
#  Paikka is free software: you can redistribute it and/or
#  modify it under the terms of the GNU Affero General Public License
#  as published by the Free Software Foundation, either version 3 or
#  any later version.
#
#  Paikka is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied
#  warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#  See the GNU Affero General Public License for more details.
#
#  You should have received a copy of the GNU Affero General Public License
#  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
#
# Regenerates the checked-in FlatBuffers Java sources.
#
set -euo pipefail

if ! command -v flatc >/dev/null 2>&1; then
    echo "Error: flatc is not installed" >&2
    exit 1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/src/main/java"

flatc --java -o "$OUT" "$ROOT/schema/poi.fbs"
flatc --java -o "$OUT" "$ROOT/schema/building.fbs"
flatc --java -o "$OUT" "$ROOT/schema/boundary.fbs"

# flatc 23.x generates a version constant that is not present in the
# flatbuffers-java 25.x runtime. Normalise it after generation.
find "$OUT/com/dedicatedcode/paikka/flatbuffers" -name '*.java' -print0 \
    | xargs -0 sed -i 's/FLATBUFFERS_23_5_26/FLATBUFFERS_25_2_10/g'

echo "FlatBuffers Java sources regenerated in $OUT"
