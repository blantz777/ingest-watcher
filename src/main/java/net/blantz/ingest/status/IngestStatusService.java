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

import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Writes {@code {source}.last_run} timestamp files that record when each source was last
 * successfully processed, for display on the status dashboard.
 */
@Service
public class IngestStatusService {

  private static final Logger log = LoggerFactory.getLogger(IngestStatusService.class);

  private final Path statusDir;
  private final Object writeLock = new Object();

  /**
   * Creates the service.
   *
   * @param statusDir directory where {@code {source}.last_run} files are written, bound from {@code
   *     ingest.status-dir}
   */
  public IngestStatusService(@Value("${ingest.status-dir}") String statusDir) {
    this.statusDir = Path.of(statusDir);
  }

  /**
   * Ensures the status directory exists, creating it (and any missing parents) if necessary.
   *
   * @throws IOException if the directory cannot be created
   */
  @PostConstruct
  public void init() throws IOException {
    Files.createDirectories(statusDir);
    log.info("IngestStatusService: status dir = {}", statusDir.toAbsolutePath());
  }

  /**
   * Call after successfully ingesting a file to record the source's last-run timestamp. Ingests now
   * overlap (watcher, sweep, post-fetch, manual), so the write is serialized and replaced
   * atomically; the dashboard never reads a truncated or half-written timestamp.
   *
   * @param source the source name whose {@code .last_run} file should be updated to now
   */
  public void recordRun(String source) {
    synchronized (writeLock) {
      writeStatus(source);
    }
  }

  private void writeStatus(String source) {
    Path file = statusDir.resolve(source + ".last_run");
    Path tmp = statusDir.resolve(source + ".last_run.tmp");
    try {
      Files.writeString(tmp, Instant.now().toString());
      try {
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
      }
    } catch (IOException e) {
      log.warn(
          "IngestStatusService: failed to write status for '{}' -- {}", source, e.getMessage());
    }
  }
}
