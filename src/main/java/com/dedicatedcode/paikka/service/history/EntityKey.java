/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 or
 *  any later version.
 *
 *  Paikka is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied
 *  warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *  See the GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.history;

/**
 * OSM entity type discriminator. A node and a way can share the same numeric ID,
 * so history and shard lookups must use both values.
 */
public record EntityKey(int osmType, long id) {

    public static final int UNKNOWN = 0;
    public static final int NODE = 1;
    public static final int WAY = 2;
    public static final int RELATION = 3;

    public static int fromKind(char kind) {
        return switch (kind) {
            case 'N' -> NODE;
            case 'W' -> WAY;
            case 'R' -> RELATION;
            default -> UNKNOWN;
        };
    }

    public static char toKind(int osmType) {
        return switch (osmType) {
            case NODE -> 'N';
            case WAY -> 'W';
            case RELATION -> 'R';
            default -> '?';
        };
    }

    public static String typeName(int osmType) {
        return switch (osmType) {
            case NODE -> "node";
            case WAY -> "way";
            case RELATION -> "relation";
            default -> "unknown";
        };
    }
}
