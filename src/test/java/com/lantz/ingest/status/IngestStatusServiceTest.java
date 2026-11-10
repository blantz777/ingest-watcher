package com.lantz.ingest.status;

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
