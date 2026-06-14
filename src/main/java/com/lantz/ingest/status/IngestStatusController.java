package com.lantz.ingest.status;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class IngestStatusController {

    private final Path statusDir;

    public IngestStatusController(@Value("${ingest.status-dir}") String statusDir) {
        this.statusDir = Path.of(statusDir);
    }

    @GetMapping(value = "/ingest/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, String> status() {
        Map<String, String> result = new TreeMap<>();
        if (!Files.isDirectory(statusDir)) {
            return result;
        }
        try (Stream<Path> files = Files.list(statusDir)) {
            files.filter(p -> p.getFileName().toString().endsWith(".last_run"))
                 .forEach(p -> {
                     String source = p.getFileName().toString().replace(".last_run", "");
                     try {
                         result.put(source, Files.readString(p).strip());
                     } catch (IOException e) {
                         result.put(source, "unknown");
                     }
                 });
        } catch (IOException e) {
            // return whatever we collected
        }
        return result;
    }
}
