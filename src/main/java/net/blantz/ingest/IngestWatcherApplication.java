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
package net.blantz.ingest;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot entry point for the ingest-watcher application, which watches staging directories for
 * new files, parses and embeds them, and upserts the resulting vectors into Qdrant.
 */
@SpringBootApplication
@SuppressWarnings("PMD.UseUtilityClass")
public class IngestWatcherApplication {

  /** Creates the application instance. Spring Boot invokes this via {@link #main}. */
  public IngestWatcherApplication() {}

  /**
   * Boots the Spring application context.
   *
   * @param args command-line arguments, passed through to Spring Boot
   */
  public static void main(String[] args) {
    SpringApplication.run(IngestWatcherApplication.class, args);
  }
}
