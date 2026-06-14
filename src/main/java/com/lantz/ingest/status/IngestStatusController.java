package com.lantz.ingest.status;

import com.lantz.ingest.service.FetchService;
import com.lantz.ingest.watcher.StagingDirectoryWatcher;
import java.util.LinkedHashMap;
import java.util.List;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class IngestStatusController {

    private final Path statusDir;
    private final StagingDirectoryWatcher watcher;
    private final IngestActivityTracker activityTracker;
    private final FetchService fetchService;

    public IngestStatusController(@Value("${ingest.status-dir}") String statusDir,
                                   StagingDirectoryWatcher watcher,
                                   IngestActivityTracker activityTracker,
                                   FetchService fetchService) {
        this.statusDir = Path.of(statusDir);
        this.watcher = watcher;
        this.activityTracker = activityTracker;
        this.fetchService = fetchService;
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

    @GetMapping(value = "/ingest/activity", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> activity() {
        Map<String, Object> result = new LinkedHashMap<>();

        IngestActivityTracker.ActiveFile active = activityTracker.getActive();
        if (active != null) {
            Map<String, Object> a = new LinkedHashMap<>();
            a.put("file", active.path());
            a.put("source", active.source());
            a.put("trigger", active.trigger());
            a.put("startedAt", active.startedAt().toString());
            result.put("active", a);
        } else {
            result.put("active", null);
        }

        IngestActivityTracker.ActiveFetch activeFetch = activityTracker.getActiveFetch();
        if (activeFetch != null) {
            Map<String, Object> f = new LinkedHashMap<>();
            f.put("source", activeFetch.source());
            f.put("startedAt", activeFetch.startedAt().toString());
            result.put("activeFetch", f);
        } else {
            result.put("activeFetch", null);
        }

        result.put("log", activityTracker.getLog().stream().map(e -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("file", e.path());
            m.put("source", e.source());
            m.put("trigger", e.trigger());
            m.put("startedAt", e.startedAt().toString());
            m.put("finishedAt", e.finishedAt().toString());
            m.put("status", e.status());
            m.put("segments", e.segments());
            return m;
        }).toList());

        result.put("fetchLog", activityTracker.getFetchLog().stream().map(e -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("source", e.source());
            m.put("startedAt", e.startedAt().toString());
            m.put("finishedAt", e.finishedAt().toString());
            m.put("status", e.status());
            return m;
        }).toList());

        return result;
    }

    @GetMapping(value = "/ingest/fetch-scripts", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<String> fetchScripts() {
        return fetchService.availableSources();
    }

    @PostMapping("/ingest/fetch/{source}")
    public ResponseEntity<Map<String, Object>> fetch(@PathVariable String source) {
        if (!fetchService.scriptExists(source)) {
            return ResponseEntity.badRequest()
                    .body(Map.of("source", source, "error", "no fetch script found for this source"));
        }
        fetchService.fetchAsync(source);
        return ResponseEntity.accepted().body(Map.of("source", source, "status", "fetch started"));
    }

    @PostMapping("/ingest/run/{source}")
    public ResponseEntity<Map<String, Object>> run(@PathVariable String source) {
        try {
            int count = watcher.runSource(source);
            return ResponseEntity.ok(Map.of("source", source, "filesProcessed", count));
        } catch (IOException e) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("source", source, "error", e.getMessage()));
        }
    }
}
