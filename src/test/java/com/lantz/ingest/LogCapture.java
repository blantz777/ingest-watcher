package com.lantz.ingest;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.slf4j.LoggerFactory;

/**
 * Collects what one class logs, at DEBUG and above, for tests that check a log line is (or is not)
 * written. Close it to detach and restore the logger's level.
 */
public final class LogCapture implements AutoCloseable {

  private final Logger logger;
  private final Level previous;
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private LogCapture(Class<?> type) {
    logger = (Logger) LoggerFactory.getLogger(type);
    previous = logger.getLevel();
    logger.setLevel(Level.DEBUG);
    appender.start();
    logger.addAppender(appender);
  }

  /**
   * Starts collecting what {@code type}'s logger writes.
   *
   * @param type the class whose logger to watch
   * @return the capture; close it when done
   */
  public static LogCapture of(Class<?> type) {
    return new LogCapture(type);
  }

  /**
   * The formatted messages logged so far, at {@code level} or above.
   *
   * @param level the least level
   * @return the messages, oldest first
   */
  public List<String> messages(Level level) {
    return appender.list.stream()
        .filter(e -> e.getLevel().isGreaterOrEqual(level))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  /**
   * Every formatted message logged so far.
   *
   * @return the messages, oldest first
   */
  public List<String> messages() {
    return messages(Level.TRACE);
  }

  /**
   * Whether any message so far contains {@code text}.
   *
   * @param text the text to look for
   * @return {@code true} if one does
   */
  public boolean contains(String text) {
    return messages().stream().anyMatch(m -> m.contains(text));
  }

  @Override
  public void close() {
    logger.detachAppender(appender);
    logger.setLevel(previous);
  }
}
