/*
 *  This file is part of paikka.
 *
 *  Paikka is free software: you can redistribute it and/or
 *  modify it under the terms of the GNU Affero General Public License
 *  as published by the Free Software Foundation, either version 3 or
 *  any later version.
 *
 *  Paikka is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *  See the GNU Affero General Public License for more details.
 *  You should have received a copy of the GNU Affero General Public License
 *  along with Paikka. If not, see <https://www.gnu.org/licenses/>.
 */

package com.dedicatedcode.paikka.service.extract;

import com.dedicatedcode.paikka.config.PaikkaConfiguration;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractManifest;
import com.dedicatedcode.paikka.service.extract.ExtractModels.ExtractPart;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ExtractCacheManagerTest {

    @Test
    void purgesStaleVersionsAndPreservesActiveVersion(@TempDir Path cacheDir) throws Exception {
        PaikkaConfiguration config = new PaikkaConfiguration();
        config.getExtractsConfiguration().setCacheDir(cacheDir.toString());
        config.getExtractsConfiguration().setMaxCacheSizeGb(1);

        ExtractCacheManager manager = new ExtractCacheManager(config, new ObjectMapper());
        manager.init();

        commitDummy(manager, "v1", 62422L, "Bayern", 1024);
        commitDummy(manager, "v2", 62761L, "Hessen", 1024);

        assertThat(manager.getManifest("v1", 62422L)).isPresent();
        assertThat(manager.getManifest("v2", 62761L)).isPresent();
        assertThat(manager.listCachedManifests("v1")).extracting(ExtractManifest::osmId).containsExactly(62422L);
        assertThat(manager.listCachedManifests("v2")).extracting(ExtractManifest::osmId).containsExactly(62761L);

        manager.purgeExceptVersion("v2");

        assertThat(manager.getManifest("v1", 62422L)).isEmpty();
        assertThat(manager.listCachedManifests("v1")).isEmpty();
        assertThat(manager.getManifest("v2", 62761L)).isPresent();
        assertThat(manager.listCachedManifests("v2")).extracting(ExtractManifest::osmId).containsExactly(62761L);

        // Fresh manager instance picks up existing cached entries on startup scan
        ExtractCacheManager reloaded = new ExtractCacheManager(config, new ObjectMapper());
        reloaded.init();
        assertThat(reloaded.listCachedManifests("v2")).extracting(ExtractManifest::osmId).containsExactly(62761L);
    }

    @Test
    void evictsLeastRecentlyUsedExtractsWhenExceedingBudget(@TempDir Path cacheDir) throws Exception {
        // Budget holds 2 entries of 1000 bytes each (2000 bytes max)
        ExtractCacheManager manager = new ExtractCacheManager(cacheDir, 2000L, new ObjectMapper());
        manager.init();

        commitDummy(manager, "v1", 1001L, "Region A", 1000);
        commitDummy(manager, "v1", 1002L, "Region B", 1000);

        // Touch 1001 so 1002 becomes the least recently used entry
        assertThat(manager.getManifest("v1", 1001L)).isPresent();

        // Committing 1003 (1000 bytes) pushes total to 3000 > 2000 -> 1002 should be evicted, 1001 & 1003 kept
        commitDummy(manager, "v1", 1003L, "Region C", 1000);

        assertThat(manager.getManifest("v1", 1002L)).isEmpty();
        assertThat(manager.getManifest("v1", 1001L)).isPresent();
        assertThat(manager.getManifest("v1", 1003L)).isPresent();
        assertThat(manager.listCachedManifests("v1"))
                .extracting(ExtractManifest::osmId)
                .containsExactly(1001L, 1003L);
        assertThat(manager.getCurrentCacheBytes()).isEqualTo(2000L);

        // Single delete & purgeAll
        assertThat(manager.deleteExtract("v1", 1001L)).isTrue();
        assertThat(manager.deleteExtract("v1", 1001L)).isFalse();
        assertThat(manager.listAllCachedEntries()).hasSize(1);
        assertThat(manager.purgeAll()).isEqualTo(1);
        assertThat(manager.listAllCachedEntries()).isEmpty();
        assertThat(manager.getCurrentCacheBytes()).isEqualTo(0L);
    }

    private void commitDummy(ExtractCacheManager manager, String version, long osmId, String name, int bytes) throws Exception {
        Path staging = manager.createStagingDir(osmId);
        Path tmpTar = staging.resolve(osmId + ".tar.tmp");
        Files.write(tmpTar, new byte[bytes]);
        ExtractManifest manifest = new ExtractManifest(
                version, osmId, name, 4, "DE", false, (long) bytes, "deadbeef", bytes, false,
                Instant.now().toString(), List.of(),
                List.of(new ExtractPart(0, 0, bytes, "deadbeef", "/api/v1/extracts/" + version + "/" + osmId + "/parts/0.bin")),
                null
        );
        manager.commitExtract(version, osmId, tmpTar, manifest);
        ExtractCacheManager.deleteRecursively(staging);
    }
}
