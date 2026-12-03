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
 * You should have received a copy of the GNU Affero General Public License
 * along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;

public class POIResponse {
    
    @JsonProperty("id")
    private long id;

    @JsonProperty("osm_type")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String osmType;
    
    @JsonProperty("lat")
    private float lat;
    
    @JsonProperty("lon")
    private float lon;
    
    @JsonProperty("type")
    private String type;
    
    @JsonProperty("subtype")
    private String subtype;
    
    @JsonProperty("distance_km")
    private double distanceKm;
    
    @JsonProperty("names")
    private Map<String, String> names;
    
    @JsonProperty("display_name")
    private String displayName;
    
    @JsonProperty("address")
    private Map<String, String> address;
    
    @JsonProperty("hierarchy")
    private List<HierarchyItem> hierarchy;
    
    @JsonProperty("boundary")
    private GeoJsonGeometry boundary;

    @JsonProperty("valid_from")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String validFrom;

    @JsonProperty("valid_to")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String validTo;

    @JsonProperty("active")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean active;

    @JsonProperty("history")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private List<HistoryEntryResponse> history;

    @JsonProperty("history_truncated")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean historyTruncated;
    
    // Constructors
    public POIResponse() {}
    
    // Getters and setters
    public long getId() { return id; }
    public void setId(long id) { this.id = id; }
    
    public float getLat() { return lat; }
    public void setLat(float lat) { this.lat = lat; }
    
    public float getLon() { return lon; }
    public void setLon(float lon) { this.lon = lon; }
    
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getSubtype() { return subtype; }
    public void setSubtype(String subtype) { this.subtype = subtype; }
    
    public double getDistanceKm() { return distanceKm; }
    public void setDistanceKm(double distanceKm) { this.distanceKm = distanceKm; }
    
    public Map<String, String> getNames() { return names; }
    public void setNames(Map<String, String> names) { this.names = names; }
    
    public String getDisplayName() { return displayName; }
    public void setDisplayName(String displayName) { this.displayName = displayName; }
    
    public Map<String, String> getAddress() { return address; }
    public void setAddress(Map<String, String> address) { this.address = address; }
    
    public List<HierarchyItem> getHierarchy() { return hierarchy; }
    public void setHierarchy(List<HierarchyItem> hierarchy) { this.hierarchy = hierarchy; }
    
    public GeoJsonGeometry getBoundary() { return boundary; }
    public void setBoundary(GeoJsonGeometry boundary) { this.boundary = boundary; }

    public String getOsmType() { return osmType; }
    public void setOsmType(String osmType) { this.osmType = osmType; }

    public String getValidFrom() { return validFrom; }
    public void setValidFrom(String validFrom) { this.validFrom = validFrom; }

    public String getValidTo() { return validTo; }
    public void setValidTo(String validTo) { this.validTo = validTo; }

    public Boolean getActive() { return active; }
    public void setActive(Boolean active) { this.active = active; }

    public List<HistoryEntryResponse> getHistory() { return history; }
    public void setHistory(List<HistoryEntryResponse> history) { this.history = history; }

    public Boolean getHistoryTruncated() { return historyTruncated; }
    public void setHistoryTruncated(Boolean historyTruncated) { this.historyTruncated = historyTruncated; }

    public static class HistoryEntryResponse {
        @JsonProperty("valid_from")
        private String validFrom;

        @JsonProperty("valid_to")
        private String validTo;

        @JsonProperty("version")
        private int version;

        @JsonProperty("type")
        private String type;

        @JsonProperty("subtype")
        private String subtype;

        @JsonProperty("lat")
        private float lat;

        @JsonProperty("lon")
        private float lon;

        @JsonProperty("names")
        private Map<String, String> names;

        @JsonProperty("address")
        @JsonInclude(JsonInclude.Include.NON_NULL)
        private Map<String, String> address;

        public String getValidFrom() { return validFrom; }
        public void setValidFrom(String validFrom) { this.validFrom = validFrom; }
        public String getValidTo() { return validTo; }
        public void setValidTo(String validTo) { this.validTo = validTo; }
        public int getVersion() { return version; }
        public void setVersion(int version) { this.version = version; }
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getSubtype() { return subtype; }
        public void setSubtype(String subtype) { this.subtype = subtype; }
        public float getLat() { return lat; }
        public void setLat(float lat) { this.lat = lat; }
        public float getLon() { return lon; }
        public void setLon(float lon) { this.lon = lon; }
        public Map<String, String> getNames() { return names; }
        public void setNames(Map<String, String> names) { this.names = names; }
        public Map<String, String> getAddress() { return address; }
        public void setAddress(Map<String, String> address) { this.address = address; }
    }
    
    public static class HierarchyItem {
        @JsonProperty("level")
        private int level;
        
        @JsonProperty("type")
        private String type;
        
        @JsonProperty("name")
        private String name;
        
        @JsonProperty("osm_id")
        private long osmId;

        @JsonProperty("country_code")
        private String code;

        @JsonProperty("geometry_url")
        private String geometryUrl;
        
        public HierarchyItem() {}
        
        public HierarchyItem(int level, String type, String name, String code, long osmId) {
            this.level = level;
            this.type = type;
            this.name = name;
            this.code = code;
            this.osmId = osmId;
        }
        
        public HierarchyItem(int level, String type, String name, String code, long osmId, String geometryUrl) {
            this.level = level;
            this.type = type;
            this.name = name;
            this.code = code;
            this.osmId = osmId;
            this.geometryUrl = geometryUrl;
        }
        
        public int getLevel() { return level; }
        public void setLevel(int level) { this.level = level; }
        
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        
        public long getOsmId() { return osmId; }
        public void setOsmId(long osmId) { this.osmId = osmId; }
        
        public String getGeometryUrl() { return geometryUrl; }
        public void setGeometryUrl(String geometryUrl) { this.geometryUrl = geometryUrl; }

        public String getCode() {  return code; }
        public void setCode(String code) { this.code = code; }
    }

}
