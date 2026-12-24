package org.embulk.output.bigquery_java.config;

import java.util.Optional;

// What a column option and a nested field option have for a time: a timestamp_format and a
// timezone of their own, which an embulk timestamp is written out with
// (RubyCompatibleTimeParserFactory#writerFor()). The config interfaces re-declare these with their
// @Config.
public interface TimeFormatOption {
  Optional<String> getTimestampFormat();

  Optional<String> getTimezone();
}
