package com.lantz.ingest.hash;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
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
 * is re-ingested into it. Old bare-hash sidecars never match a tagged one.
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
   */
  public record Check(boolean changed, String hash) {}

  private final String collection;

  /** Creates a detector that records bare hashes (no collection tag). Used by tests. */
  public ChangeDetector() {
    this("");
  }

  /**
   * Creates the detector. No state is held beyond the sidecar files on disk.
   *
   * @param collection target Qdrant collection, bound from {@code qdrant.collection}; recorded in
   *     each sidecar so a different collection triggers re-ingestion
   */
  @Autowired
  public ChangeDetector(@Value("${qdrant.collection}") String collection) {
    this.collection = collection;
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
      if (Files.exists(sidecar) && Files.readString(sidecar).strip().equals(recorded(current))) {
        return new Check(false, current);
      }
      return new Check(true, current);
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
  public void commit(Path file, String hash) {
    if (hash == null) return;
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

  private static Path sidecarFor(Path file) {
    return file.resolveSibling(file.getFileName() + ".sha256");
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
