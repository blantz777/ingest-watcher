package com.lantz.ingest.parser;

import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.ParsingReader;
import org.springframework.stereotype.Component;

/**
 * Extracts plain text from staged documents using Apache Tika's {@link AutoDetectParser}, which
 * auto-detects file type (HTML, PDF, RSS/XML, plain text, etc.) from content rather than
 * extension.
 */
@Component
public class DocumentParser {

    /** Creates the parser. Tika's {@link AutoDetectParser} is instantiated per call, not held as state. */
    public DocumentParser() {}

    /**
     * Opens a streaming {@link Reader} over the extracted plain-text content of {@code file}.
     * Parsing happens incrementally as the reader is consumed, so large files are not loaded into
     * memory all at once.
     *
     * @param file the staged file to parse
     * @return a reader over the extracted text; the caller is responsible for closing it
     * @throws Exception if Tika fails to open the file or set up the parsing pipeline
     */
    public Reader streamingReader(Path file) throws Exception {
        AutoDetectParser parser = new AutoDetectParser();
        Metadata metadata = new Metadata();
        metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, file.getFileName().toString());
        return new ParsingReader(parser, Files.newInputStream(file), metadata, new ParseContext());
    }
}
