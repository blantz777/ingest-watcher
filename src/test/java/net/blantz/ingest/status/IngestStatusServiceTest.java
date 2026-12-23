/*
 * Copyright (C) 2026 Brian Lantz
 *
 * This program is free software: you can redistribute it and/or modify it under
 * the terms of the GNU General Public License as published by the Free Software
 * Foundation, either version 3 of the License, or (at your option) any later
 * version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY
 * WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR A
 * PARTICULAR PURPOSE. See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with
 * this program. If not, see <https://www.gnu.org/licenses/>.
 */
package net.blantz.ingest.status;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IngestStatusServiceTest {

  @TempDir Path tmp;

  @Test
  void initCreatesTheStatusDirectory() throws Exception {
    Path dir = tmp.resolve("a/b/status");
    new IngestStatusService(dir.toString()).init();
    assertThat(dir).isDirectory();
  }

  @Test
  void recordRunWritesAndReplacesTheTimestamp() throws Exception {
    IngestStatusService service = new IngestStatusService(tmp.toString());
    Instant before = Instant.now();

    service.recordRun("npr");
    Instant first = Instant.parse(Files.readString(tmp.resolve("npr.last_run")));
    service.recordRun("npr");
    Instant second = Instant.parse(Files.readString(tmp.resolve("npr.last_run")));

    assertThat(first).isAfterOrEqualTo(before);
    assertThat(second).isAfterOrEqualTo(first);
    assertThat(tmp.resolve("npr.last_run.tmp")).doesNotExist();
  }

  @Test
  void writeFailureIsLoggedNotThrown() {
    IngestStatusService service = new IngestStatusService(tmp.resolve("missing").toString());

    service.recordRun("npr");

    assertThat(tmp.resolve("missing")).doesNotExist();
  }
}
