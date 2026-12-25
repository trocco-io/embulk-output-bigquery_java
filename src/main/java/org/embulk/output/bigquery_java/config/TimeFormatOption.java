package org.embulk.output.bigquery_java.config;

import java.util.Optional;

// What a column option and a nested field option have for reading a string as a time: a
// timestamp_format and a timezone of their own. Lets one reading serve both
// (RubyCompatibleTimeParserFactory#parserFor()). The config interfaces re-declare these with their
// @Config.
public interface TimeFormatOption {
  Optional<String> getTimestampFormat();

  Optional<String> getTimezone();
}
