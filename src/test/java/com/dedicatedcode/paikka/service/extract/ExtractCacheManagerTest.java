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

        commitDummy(manager, "v1", "DE", 1024);
        commitDummy(manager, "v2", "FR", 1024);

        assertThat(manager.getManifest("v1", "DE")).isPresent();
        assertThat(manager.getManifest("v2", "FR")).isPresent();

        manager.purgeExceptVersion("v2");

        assertThat(manager.getManifest("v1", "DE")).isEmpty();
        assertThat(manager.getManifest("v2", "FR")).isPresent();
    }

    @Test
    void evictsLeastRecentlyUsedExtractsWhenExceedingBudget(@TempDir Path cacheDir) throws Exception {
        // Budget holds 2 entries of 1000 bytes each (2000 bytes max)
        ExtractCacheManager manager = new ExtractCacheManager(cacheDir, 2000L, new ObjectMapper());
        manager.init();

        commitDummy(manager, "v1", "DE", 1000);
        commitDummy(manager, "v1", "FR", 1000);

        // Touch DE so FR becomes the least recently used entry
        assertThat(manager.getManifest("v1", "DE")).isPresent();

        // Committing NL (1000 bytes) pushes total to 3000 > 2000 -> FR should be evicted, DE & NL kept
        commitDummy(manager, "v1", "NL", 1000);

        assertThat(manager.getManifest("v1", "FR")).isEmpty();
        assertThat(manager.getManifest("v1", "DE")).isPresent();
        assertThat(manager.getManifest("v1", "NL")).isPresent();
        assertThat(manager.getCurrentCacheBytes()).isEqualTo(2000L);
    }

    private void commitDummy(ExtractCacheManager manager, String version, String code, int bytes) throws Exception {
        Path staging = manager.createStagingDir(code);
        Path tmpTar = staging.resolve(code + ".tar.tmp");
        Files.write(tmpTar, new byte[bytes]);
        ExtractManifest manifest = new ExtractManifest(
                version, code, code, bytes, "deadbeef", bytes, false,
                Instant.now().toString(), List.of(),
                List.of(new ExtractPart(0, 0, bytes, "deadbeef", "/api/v1/extracts/" + version + "/" + code + "/parts/0.bin"))
        );
        manager.commitExtract(version, code, tmpTar, manifest);
        ExtractCacheManager.deleteRecursively(staging);
    }
}
