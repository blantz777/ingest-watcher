package com.lantz.ingest;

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
