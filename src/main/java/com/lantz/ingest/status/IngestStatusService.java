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

@Service
public class IngestStatusService {

    private static final Logger log = LoggerFactory.getLogger(IngestStatusService.class);

    private final Path statusDir;

    public IngestStatusService(@Value("${ingest.status-dir}") String statusDir) {
        this.statusDir = Path.of(statusDir);
    }

    @PostConstruct
    public void init() throws IOException {
        Files.createDirectories(statusDir);
        log.info("IngestStatusService: status dir = {}", statusDir.toAbsolutePath());
    }

    /** Call after successfully ingesting a file to record the source's last-run timestamp. */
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
