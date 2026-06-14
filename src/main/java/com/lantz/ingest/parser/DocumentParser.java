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

@Component
public class DocumentParser {

    public Reader streamingReader(Path file) throws Exception {
        AutoDetectParser parser = new AutoDetectParser();
        Metadata metadata = new Metadata();
        metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, file.getFileName().toString());
        return new ParsingReader(parser, Files.newInputStream(file), metadata, new ParseContext());
    }
}
