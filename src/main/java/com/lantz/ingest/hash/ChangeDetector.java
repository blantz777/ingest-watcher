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

@Component
public class ChangeDetector {

    private static final Logger log = LoggerFactory.getLogger(ChangeDetector.class);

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
