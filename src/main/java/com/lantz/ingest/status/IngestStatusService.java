package com.lantz.ingest.status;

import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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

    /**
     * Creates the service.
     *
     * @param statusDir directory where {@code {source}.last_run} files are written, bound from
     *     {@code ingest.status-dir}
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
     * Call after successfully ingesting a file to record the source's last-run timestamp.
     *
     * @param source the source name whose {@code .last_run} file should be updated to now
     */
    public void recordRun(String source) {
        try {
            Path file = statusDir.resolve(source + ".last_run");
            Files.writeString(file, Instant.now().toString(),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            log.warn("IngestStatusService: failed to write status for '{}' -- {}", source, e.getMessage());
        }
    }
}
