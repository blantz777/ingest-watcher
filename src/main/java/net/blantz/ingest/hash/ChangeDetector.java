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
package net.blantz.ingest.hash;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Detects whether a staged file has changed since it was last ingested, using a SHA-256 sidecar
 * file written alongside each staged document.
 *
 * <p>Detection is a two-step protocol so a failed ingest is never recorded as done: {@link #check}
 * hashes the file and compares it to the sidecar without touching it, and {@link #commit} records
 * the hash only after the caller has successfully ingested the content that hash was computed from.
 * Callers must serialize check/ingest/commit per file (see {@code IngestionService}).
 *
 * <p>The sidecar records the target collection alongside the hash ({@code <collection> <sha256>}),
 * so pointing the app at a new collection makes every file look changed and the whole staging tree
 * is re-ingested into it. Old bare-hash sidecars never match a tagged one. A collection whose
 * points were copied into the new one ({@code ingest.carried-over-collections}, cluster-build#18:
 * re-embedded rather than re-ingested) still counts: its sidecars match too.
 *
 * <p>A failed ingest is recorded in a second sidecar, {@code <file>.failed}, holding the same tag
 * and hash plus the number of failed attempts at that content ({@code <collection> <sha256> <n>}).
 * {@link #check} reports that count while the content is unchanged, so callers can stop retrying a
 * file that keeps failing; a successful {@link #commit} removes it.
 */
@Component
public class ChangeDetector {

  private static final Logger log = LoggerFactory.getLogger(ChangeDetector.class);

  /**
   * Result of {@link #check}.
   *
   * @param changed {@code true} if the file should be (re-)ingested
   * @param hash SHA-256 of the content that was examined, to be passed to {@link #commit} once that
   *     content has been ingested; {@code null} if hashing failed, in which case there is nothing
   *     to commit
   * @param failedAttempts how many ingests of exactly this content have failed (see {@link
   *     #recordFailure}); 0 if none, or if the content is unchanged
   */
  public record Check(boolean changed, @Nullable String hash, int failedAttempts) {

    /**
     * A check with no recorded failures.
     *
     * @param changed {@code true} if the file should be (re-)ingested
     * @param hash SHA-256 of the examined content, or {@code null} if hashing failed
     */
    public Check(boolean changed, @Nullable String hash) {
      this(changed, hash, 0);
    }
  }

  private static final String SIDECAR = ".sha256";
  private static final String FAILED = ".failed";

  private final String collection;
  private final List<String> carriedOver;

  /** Creates a detector that records bare hashes (no collection tag). Used by tests. */
  public ChangeDetector() {
    this("", List.of());
  }

  /**
   * Creates the detector. No state is held beyond the sidecar files on disk.
   *
   * @param collection target Qdrant collection, bound from {@code qdrant.collection}; recorded in
   *     each sidecar so a different collection triggers re-ingestion
   * @param carriedOver collections whose points were copied into {@code collection}, bound from
   *     {@code ingest.carried-over-collections}; their sidecars still mean "ingested"
   */
  @Autowired
  public ChangeDetector(
      @Value("${qdrant.collection}") String collection,
      @Value("${ingest.carried-over-collections:}") List<String> carriedOver) {
    this.collection = collection;
    // A blank entry needs no filtering: it would match only a line starting with a space, and the
    // sidecar's line is stripped.
    this.carriedOver = carriedOver.stream().map(String::strip).toList();
  }

  /** Whether a sidecar's line records {@code hash} under this collection or a carried-over one. */
  private boolean matches(String line, String hash) {
    if (line.equals(recorded(hash))) return true;
    for (String old : carriedOver) {
      if (line.equals(old + " " + hash)) return true;
    }
    return false;
  }

  private String recorded(String hash) {
    return collection.isEmpty() ? hash : collection + " " + hash;
  }

  /**
   * Computes the current SHA-256 hash of {@code file} and compares it to the hash recorded in its
   * {@code .sha256} sidecar file. Has no side effects: the sidecar is only updated by {@link
   * #commit}.
   *
   * @param file the staged file to check
   * @return a {@link Check} whose {@code changed} flag is {@code true} if the content differs from
   *     the recorded hash, no sidecar exists yet, or hashing failed (treated as changed to be
   *     safe); {@code false} if the content matches the recorded hash
   */
  public Check check(Path file) {
    Path sidecar = sidecarFor(file);
    try {
      String current = sha256(file);
      if (Files.exists(sidecar) && matches(Files.readString(sidecar).strip(), current)) {
        return new Check(false, current);
      }
      return new Check(true, current, failedAttempts(file, current));
    } catch (IOException | NoSuchAlgorithmException e) {
      log.warn("ChangeDetector: could not hash {} -- {}", file, e.getMessage());
      return new Check(true, null);
    }
  }

  /**
   * Records {@code hash} as the ingested state of {@code file} by (atomically) replacing its
   * sidecar. Call only after the content the hash was computed from has been ingested.
   *
   * @param file the staged file that was ingested
   * @param hash the hash returned by {@link #check} before ingestion began; ignored if {@code null}
   */
  public void commit(Path file, @Nullable String hash) {
    if (hash == null) return;
    deleteQuietly(failedFor(file));
    Path sidecar = sidecarFor(file);
    Path tmp = file.resolveSibling(file.getFileName() + ".sha256.tmp");
    try {
      Files.writeString(tmp, recorded(hash));
      try {
        Files.move(
            tmp, sidecar, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(tmp, sidecar, StandardCopyOption.REPLACE_EXISTING);
      }
    } catch (IOException e) {
      log.warn("ChangeDetector: could not record hash for {} -- {}", file, e.getMessage());
      try {
        Files.deleteIfExists(tmp);
      } catch (IOException ignored) {
        // best effort cleanup
      }
    }
  }

  /**
   * Records one more failed ingest of the content {@code check} examined, in the {@code .failed}
   * sidecar. Does nothing if hashing failed ({@code check.hash()} is {@code null}).
   *
   * @param file the staged file whose ingest failed
   * @param check the result of {@link #check} taken before that ingest
   * @return the number of failed attempts at this content now recorded
   */
  public int recordFailure(Path file, Check check) {
    int attempts = check.failedAttempts() + 1;
    if (check.hash() == null) return attempts;
    try {
      Files.writeString(failedFor(file), recorded(check.hash()) + " " + attempts);
    } catch (IOException e) {
      log.warn("ChangeDetector: could not record failure for {} -- {}", file, e.getMessage());
    }
    return attempts;
  }

  /**
   * Deletes both sidecars of {@code file}, once the file itself is gone.
   *
   * @param file the staged file (which no longer exists)
   */
  public void forget(Path file) {
    deleteQuietly(sidecarFor(file));
    deleteQuietly(failedFor(file));
  }

  /**
   * The staged file a sidecar belongs to.
   *
   * @param path any path
   * @return the staged file if {@code path} is a {@code .sha256} or {@code .failed} sidecar, else
   *     {@code null}
   */
  public static @Nullable Path stagedFileOf(Path path) {
    String name = path.getFileName().toString();
    for (String suffix : new String[] {SIDECAR, FAILED}) {
      if (name.endsWith(suffix) && name.length() > suffix.length()) {
        return path.resolveSibling(name.substring(0, name.length() - suffix.length()));
      }
    }
    return null;
  }

  /**
   * Whether {@code path} is a {@code .failed} sidecar (a file whose last ingest failed).
   *
   * @param path any path
   * @return {@code true} for a {@code .failed} sidecar
   */
  public static boolean isFailureRecord(Path path) {
    return path.getFileName().toString().endsWith(FAILED) && stagedFileOf(path) != null;
  }

  /** Failed attempts recorded for exactly this content under this collection; 0 if none. */
  private int failedAttempts(Path file, String hash) {
    try {
      // No record (NoSuchFileException) is an IOException too: no failures counted.
      String line = Files.readString(failedFor(file)).strip();
      int space = line.lastIndexOf(' ');
      if (space > 0 && line.substring(0, space).equals(recorded(hash))) {
        return Integer.parseInt(line.substring(space + 1));
      }
    } catch (IOException | NumberFormatException e) {
      // no (readable) record: no failures counted
    }
    return 0;
  }

  private static void deleteQuietly(Path path) {
    try {
      Files.deleteIfExists(path);
    } catch (IOException e) {
      log.warn("ChangeDetector: could not delete {} -- {}", path, e.getMessage());
    }
  }

  private static Path sidecarFor(Path file) {
    return file.resolveSibling(file.getFileName() + SIDECAR);
  }

  private static Path failedFor(Path file) {
    return file.resolveSibling(file.getFileName() + FAILED);
  }

  private String sha256(Path file) throws IOException, NoSuchAlgorithmException {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    byte[] buf = new byte[65536];
    try (InputStream in = Files.newInputStream(file)) {
      int n;
      while ((n = in.read(buf)) != -1) digest.update(buf, 0, n);
    }
    return HexFormat.of().formatHex(digest.digest());
  }
}
