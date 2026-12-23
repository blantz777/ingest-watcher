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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Checks at startup that a child process can write to the staging folders, the way every fetch
 * script does, and reports the result on {@code GET /ingest/access}, in the log and on the
 * dashboard.
 *
 * <p>Why: macOS asks permission (Full Disk Access / Removable Volumes) per program before a process
 * may touch files on an external disk, and the request is tied to the {@code java} binary. After
 * the JDK changed on 2026-11-12, every fetch script blocked on that unanswered prompt and was
 * killed at the fetch timeout, for two days, with nothing but timeouts in the log. A child process
 * that can't write within {@code ingest.access-check.timeout-seconds} now says so at once, naming
 * the binary to grant.
 */
@RestController
public class StagingAccessCheck {

  private static final Logger log = LoggerFactory.getLogger(StagingAccessCheck.class);

  /** One folder's result: {@code ok}, {@code blocked} (no answer in time) or {@code failed}. */
  public record Result(String dir, String state, String detail) {}

  private final List<Path> dirs;
  private final long timeoutSeconds;
  private final String javaPath;
  private volatile List<Result> results = List.of();
  private volatile @Nullable Instant checkedAt;
  private final Object lock = new Object();

  /**
   * Creates the check.
   *
   * @param dirs comma-separated folders to check, bound from {@code ingest.access-check.dirs}
   * @param timeoutSeconds how long a write may take before it counts as blocked, bound from {@code
   *     ingest.access-check.timeout-seconds}
   */
  public StagingAccessCheck(
      @Value("${ingest.access-check.dirs:${ingest.staging-dir:${user.home}/ingest/staging}}")
          String dirs,
      @Value("${ingest.access-check.timeout-seconds:15}") long timeoutSeconds) {
    this.dirs =
        Arrays.stream(dirs.split(","))
            .map(String::strip)
            .filter(s -> !s.isEmpty())
            .map(Path::of)
            .toList();
    this.timeoutSeconds = timeoutSeconds;
    this.javaPath = ProcessHandle.current().info().command().orElse("java");
  }

  /**
   * Runs the check on its own thread once the app is up, so a blocked write can't delay startup.
   */
  @EventListener(ApplicationReadyEvent.class)
  public void onReady() {
    Thread t = new Thread(this::run, "access-check");
    t.setDaemon(true);
    t.start();
  }

  /** Checks every folder and logs the outcome. */
  public void run() {
    synchronized (lock) {
      List<Result> out = new ArrayList<>();
      for (Path dir : dirs) {
        out.add(check(dir));
      }
      results = List.copyOf(out);
      checkedAt = Instant.now();
      for (Result r : out) {
        if ("ok".equals(r.state())) {
          log.info("StagingAccessCheck: {} is writable", r.dir());
        } else {
          log.error("StagingAccessCheck: {} {} -- {}", r.dir(), r.state(), r.detail());
        }
      }
    }
  }

  /**
   * The latest result.
   *
   * @return {@code {checkedAt, ok, java, dirs[{dir, state, detail}]}}; {@code checkedAt} is null
   *     and {@code ok} false until the first check has finished
   */
  @GetMapping(value = "/ingest/access", produces = MediaType.APPLICATION_JSON_VALUE)
  public Map<String, Object> access() {
    List<Result> current = results;
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("checkedAt", checkedAt == null ? null : checkedAt.toString());
    out.put("ok", checkedAt != null && current.stream().allMatch(r -> "ok".equals(r.state())));
    out.put("java", javaPath);
    out.put("dirs", current);
    return out;
  }

  /** Writes and removes a file in {@code dir} from a child process, within the timeout. */
  Result check(Path dir) {
    String name = dir.toString();
    Process process;
    try {
      process = new ProcessBuilder(command(dir)).redirectErrorStream(true).start();
    } catch (IOException e) {
      return new Result(name, "failed", "could not start the check: " + e.getMessage());
    }
    try {
      if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        process.destroyForcibly();
        return new Result(
            name,
            "blocked",
            "no answer in "
                + timeoutSeconds
                + "s: macOS is probably waiting for permission. Grant Full Disk Access to "
                + javaPath
                + " (System Settings > Privacy & Security > Full Disk Access), then restart"
                + " ingest-watcher.");
      }
      if (process.exitValue() == 0) {
        return new Result(name, "ok", "");
      }
      return new Result(name, "failed", output(process.getInputStream()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      process.destroyForcibly();
      return new Result(name, "failed", "interrupted");
    }
  }

  /** The check command: a test seam. */
  List<String> command(Path dir) {
    return List.of(
        "/bin/bash",
        "-c",
        "cd \"$1\" && f=\".access-check.$$\" && : > \"$f\" && rm -f \"$f\"",
        "access-check",
        dir.toString());
  }

  private static String output(InputStream in) {
    try {
      String text = new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
      return text.isEmpty() ? "not writable" : text;
    } catch (IOException e) {
      return "not writable";
    }
  }
}
