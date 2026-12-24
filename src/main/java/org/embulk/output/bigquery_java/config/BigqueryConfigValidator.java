package org.embulk.output.bigquery_java.config;

import static org.embulk.output.bigquery_java.BigqueryUtil.findColumnOption;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import org.embulk.config.ConfigException;
import org.embulk.output.bigquery_java.converter.time.TimeOptionException;
import org.embulk.output.bigquery_java.converter.time.Timezones;
import org.embulk.spi.Column;
import org.embulk.spi.Schema;
import org.embulk.spi.type.Types;

public class BigqueryConfigValidator {
  // Every *_sec value ends up as int milliseconds in the Google client or RetryExecutor.
  public static final long MAX_TIMEOUT_SEC = Integer.MAX_VALUE / 1000;

  // Ruby lower-cases `mode` in configure, so `mode: Replace` is accepted there. Fold it once,
  // before validate(), so every later comparison (the validators, setTempTable, autoCreate) sees
  // the canonical spelling instead of each lower-casing on its own. The only step that writes
  // to the task; validate() below only reads it.
  public static void normalize(PluginTask task) {
    task.setMode(task.getMode().toLowerCase(Locale.ROOT));
  }

  public static void validate(PluginTask task, Schema schema) {
    validateMode(task);
    validateModeAndAutoCreteTable(task);
    validateClustering(task);
    validateRetrySettings(task);
    validateTimeouts(task);
    validateTimeOptions(task, schema);
  }

  // The time options of the columns of the schema, checked before anything is read or made in
  // BigQuery:
  // - a timezone has to be one Timezones takes (an offset, a region name or UTC): the default
  //   where it is read, a column option's of any type, as ruby checks it there too (its
  //   converters' initialize).
  // - a `timestamp_format` on a string read as a TIMESTAMP or a DATETIME, or on such a field
  //   nested in a RECORD, is refused: ruby reads the value with it (Time.strptime), which this
  //   plugin does not do. Leaving the value as it is would load something else than was asked
  //   for.
  // A pattern that is written with (a timestamp column as STRING, default_timestamp_format) is
  // not checked: one embulk can't build fails on the first value.
  public static void validateTimeOptions(PluginTask task, Schema schema) throws ConfigException {
    String defaultTimezone = task.getDefaultTimezone();
    List<BigqueryColumnOption> options = task.getColumnOptions().orElse(Collections.emptyList());
    // default_timezone is read by a column of the schema with no option, or with an option that
    // has no timezone of its own. With a timezone on every column it is never looked at, and
    // isn't checked.
    boolean defaultTimezoneChecked = false;
    // Ruby makes a converter for a column of the schema only, so an option of any other column is
    // never looked at; nor is a second option of the same column, which the conversion does not
    // use (findColumnOption takes the first).
    for (Column column : schema.getColumns()) {
      Optional<BigqueryColumnOption> found = findColumnOption(column.getName(), options);
      String where = "column_options: " + column.getName();
      if (found.isPresent() && found.get().getTimezone().isPresent()) {
        validateTimezone(found.get().getTimezone().get(), where);
      } else if (!defaultTimezoneChecked) {
        validateTimezone(defaultTimezone, "default_timezone");
        defaultTimezoneChecked = true;
      }
      if (!found.isPresent()) {
        continue;
      }
      BigqueryColumnOption option = found.get();
      // A column option's type exactly, as the visitors take it.
      String type = option.getType().orElse(null);
      if (Types.STRING.equals(column.getType())
          && ("TIMESTAMP".equals(type) || "DATETIME".equals(type))
          && option.getTimestampFormat().isPresent()) {
        throw unsupportedFormat(type, where);
      }
      if ("RECORD".equals(type)) {
        option.getFields().ifPresent(fields -> validateFields(fields, where));
      }
    }
  }

  // The fields nested under a RECORD, however deep. Ruby makes the field converters for a RECORD
  // only: `fields` of any other type are never looked at. A nested field's type in any case, as
  // its converter takes it.
  private static void validateFields(List<BigqueryFieldOption> fields, String parent) {
    for (BigqueryFieldOption field : fields) {
      String where = parent + "." + field.getName();
      String type = field.getType() == null ? "" : field.getType().toUpperCase(Locale.ROOT);
      if ((type.equals("TIMESTAMP") || type.equals("DATETIME"))
          && field.getTimestampFormat().isPresent()) {
        throw unsupportedFormat(type, where);
      }
      if (type.equals("RECORD")) {
        field.getFields().ifPresent(nested -> validateFields(nested, where));
      }
    }
  }

  private static ConfigException unsupportedFormat(String type, String where) {
    return new ConfigException(
        String.format(
            "timestamp_format is not supported for a string converted to %s: remove it and give"
                + " the value as BigQuery reads a %s (%s)",
            type, type, where));
  }

  // The timezone as the converters take it; what they refuse is a ConfigException naming `where`
  // it was set.
  private static void validateTimezone(String timezone, String where) throws ConfigException {
    try {
      Timezones.zoneId(timezone);
    } catch (TimeOptionException e) {
      throw new ConfigException(String.format("%s (%s)", e.getMessage(), where), e);
    }
  }

  public static void validateRetrySettings(PluginTask task) throws ConfigException {
    // gax takes maxAttempts = retries + 1, so Integer.MAX_VALUE would overflow, and a negative
    // value would mean "unlimited" to gax but "give up at once" to RetryExecutor.
    if (task.getRetries() < 0 || task.getRetries() == Integer.MAX_VALUE) {
      throw new ConfigException(
          String.format("`retries` must be between 0 and %d", Integer.MAX_VALUE - 1));
    }
    requireSecondsFitInIntMillis("retry_initial_delay_sec", task.getRetryInitialDelaySec());
    requireSecondsFitInIntMillis("retry_max_delay_sec", task.getRetryMaxDelaySec());
    requireSecondsFitInIntMillis("retry_total_timeout_sec", task.getRetryTotalTimeoutSec());
    if (task.getRetryMaxDelaySec() < task.getRetryInitialDelaySec()) {
      throw new ConfigException(
          "`retry_max_delay_sec` must not be shorter than `retry_initial_delay_sec`");
    }
    // NaN compares false against everything, so it has to be rejected explicitly.
    double multiplier = task.getRetryDelayMultiplier();
    if (Double.isNaN(multiplier) || multiplier < 1.0) {
      throw new ConfigException("`retry_delay_multiplier` must be a number of at least 1.0");
    }
    requireSecondsFitInIntMillis("job_retry_initial_wait_sec", task.getJobRetryInitialWaitSec());
    requireSecondsFitInIntMillis("job_retry_max_wait_sec", task.getJobRetryMaxWaitSec());
  }

  public static void validateTimeouts(PluginTask task) throws ConfigException {
    // 0 is accepted: the transport treats it as "no timeout", which is what ruby's httpclient does
    // with 0 too (Timeout.timeout(0) never fires).
    requireSecondsFitInIntMillis("open_timeout_sec", task.getOpenTimeoutSec());
    requireSecondsFitInIntMillis("send_timeout_sec", task.getSendTimeoutSec());
    task.getReadTimeoutSec().ifPresent(v -> requireSecondsFitInIntMillis("read_timeout_sec", v));
    task.getTimeoutSec().ifPresent(v -> requireSecondsFitInIntMillis("timeout_sec", v));
    // The folded value is what the transport actually receives, so it has to fit too.
    requireSecondsFitInIntMillis(
        "read_timeout_sec + send_timeout_sec",
        BigqueryConfigResolver.effectiveReadTimeoutSec(task));
  }

  // HttpTransportOptions silently treats a negative timeout as "unset" (library default 20s) and
  // RetryExecutor sleeps on its waits unchecked, so negative or int-overflowing values are
  // rejected here instead.
  private static void requireSecondsFitInIntMillis(String name, long seconds)
      throws ConfigException {
    if (seconds < 0 || seconds > MAX_TIMEOUT_SEC) {
      throw new ConfigException(
          String.format(
              "`%s` must be between 0 and %d seconds, got %d", name, MAX_TIMEOUT_SEC, seconds));
    }
  }

  public static void validateMode(PluginTask task) throws ConfigException {
    // An unknown mode and a known-but-unimplemented one (replace_backup) are rejected alike.
    if (!Mode.isSupported(task.getMode())) {
      throw new ConfigException(
          String.join(", ", Mode.supportedConfigNames()) + " are supported. Stay tuned!");
    }
  }

  public static void validateModeAndAutoCreteTable(PluginTask task) throws ConfigException {
    if (Mode.requiresAutoCreateTable(task.getMode()) && !task.getAutoCreateTable()) {
      throw new ConfigException(
          String.format("`mode: %s` requires `auto_create_table: true`", task.getMode()));
    }
  }

  public static void validateTimePartitioning(PluginTask task) throws ConfigException {
    if (task.getTimePartitioning().isPresent()) {
      String[] types = {"HOUR", "DAY", "MONTH", "YEAR"};
      if (!Arrays.asList(types)
          .contains(task.getTimePartitioning().get().getType().toUpperCase())) {
        throw new ConfigException(
            "time_partitioning.type: HOUR, DAY, MONTH and YEAR are supported.");
      }
    }
  }

  public static void validateClustering(PluginTask task) throws ConfigException {
    if (task.getClustering().isPresent()) {
      if (!task.getClustering().get().getFields().isPresent()) {
        throw new ConfigException("`clustering` must have `fields` key");
      }
    }
  }
}
