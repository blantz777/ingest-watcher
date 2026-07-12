package com.lantz.ingest.hash;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Detects whether a staged file has changed since it was last ingested, using a SHA-256 sidecar
 * file written alongside each staged document.
 */
@Component
public class ChangeDetector {

    /** Creates the detector. No state is held beyond the sidecar files on disk. */
    public ChangeDetector() {}

    private static final Logger log = LoggerFactory.getLogger(ChangeDetector.class);

    /**
     * Computes the current SHA-256 hash of {@code file} and compares it to the hash recorded in
     * its {@code .sha256} sidecar file. Writes (or overwrites) the sidecar with the current hash
     * as a side effect, so a subsequent call for the same unmodified file returns {@code false}.
     *
     * @param file the staged file to check
     * @return {@code true} if the file's content differs from the recorded hash (or no sidecar
     *     exists yet, or hashing failed and the file should be treated as changed to be safe);
     *     {@code false} if the content matches the recorded hash
     */
    public boolean hasChanged(Path file) {
        Path sidecar = file.resolveSibling(file.getFileName() + ".sha256");
        try {
            String current = sha256(file);
            if (Files.exists(sidecar) && Files.readString(sidecar).strip().equals(current)) {
                return false;
            }
            Files.writeString(sidecar, current);
            return true;
        } catch (IOException | NoSuchAlgorithmException e) {
            log.warn("ChangeDetector: could not hash {} -- {}", file, e.getMessage());
            return true;
        }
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
