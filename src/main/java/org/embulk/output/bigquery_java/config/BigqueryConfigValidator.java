package org.embulk.output.bigquery_java.config;

import java.util.Arrays;
import java.util.Locale;
import org.embulk.config.ConfigException;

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

  public static void validate(PluginTask task) {
    validateMode(task);
    validateModeAndAutoCreteTable(task);
    validateTimePartitioning(task);
    validateClustering(task);
    validateRetrySettings(task);
    validateTimeouts(task);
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
