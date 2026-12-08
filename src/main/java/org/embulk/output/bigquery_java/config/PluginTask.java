package org.embulk.output.bigquery_java.config;

import java.util.List;
import java.util.Optional;
import org.embulk.util.config.Config;
import org.embulk.util.config.ConfigDefault;
import org.embulk.util.config.Task;
import org.embulk.util.config.units.LocalFile;

public interface PluginTask extends Task {

  @Config("mode")
  @ConfigDefault("\"append\"")
  String getMode();

  void setMode(String mode);

  // TODO: default should be application default
  @Config("auth_method")
  @ConfigDefault("\"service_account\"")
  String getAuthMethod();

  @Config("json_keyfile")
  @ConfigDefault("null")
  Optional<LocalFile> getJsonKeyfile();

  @Config("workload_identity_federation")
  @ConfigDefault("null")
  Optional<WorkloadIdentityFederationConfig> getWorkloadIdentityFederation();

  @Config("project")
  @ConfigDefault("null")
  Optional<String> getProject();

  @Config("destination_project")
  @ConfigDefault("null")
  Optional<String> getDestinationProject();

  @Config("dataset")
  String getDataset();

  @Config("table")
  String getTable();

  void setTable(String table);

  @Config("old_dataset")
  @ConfigDefault("null")
  Optional<String> getOldDataset();

  @Config("old_table")
  @ConfigDefault("null")
  Optional<String> getOldTable();

  void setOldTable(Optional<String> oldTable);

  @Config("location")
  @ConfigDefault("null")
  Optional<String> getLocation();

  @Config("column_options")
  @ConfigDefault("null")
  Optional<List<BigqueryColumnOption>> getColumnOptions();

  @Config("compression")
  @ConfigDefault("\"NONE\"")
  String getCompression();

  @Config("source_format")
  String getSourceFormat();

  @Config("path_prefix")
  @ConfigDefault("null")
  Optional<String> getPathPrefix();

  void setPathPrefix(Optional<String> pathPrefix);

  @Config("default_timezone")
  @ConfigDefault("\"UTC\"")
  String getDefaultTimezone();

  @Config("default_timestamp_format")
  @ConfigDefault("\"%Y-%m-%d %H:%M:%S.%6N\"")
  String getDefaultTimestampFormat();

  // TODO: make this optional
  @Config("file_ext")
  @ConfigDefault("null")
  Optional<String> getFileExt();

  void setFileExt(Optional<String> fileExt);

  @Config("encoding")
  @ConfigDefault("\"UTF-8\"")
  String getEncoding();

  @Config("auto_create_dataset")
  @ConfigDefault("false")
  boolean getAutoCreateDataset();

  @Config("auto_create_table")
  @ConfigDefault("true")
  boolean getAutoCreateTable();

  void setAutoCreateTable(boolean autoCreateTable);

  @Config("max_bad_records")
  @ConfigDefault("0")
  int getMaxBadRecords();

  @Config("ignore_unknown_values")
  @ConfigDefault("false")
  boolean getIgnoreUnknownValues();

  @Config("allow_quoted_newlines")
  @ConfigDefault("false")
  boolean getAllowQuotedNewlines();

  @Config("template_table")
  @ConfigDefault("null")
  Optional<String> getTemplateTable();

  @Config("job_status_polling_interval")
  @ConfigDefault("10")
  long getJobStatusPollingInterval();

  @Config("job_status_max_polling_time")
  @ConfigDefault("3600")
  long getJobStatusMaxPollingTime();

  @Config("temp_table")
  @ConfigDefault("null")
  Optional<String> getTempTable();

  void setTempTable(Optional<String> tempTable);

  // When the run started, in epoch milliseconds. Not a configuration key (no @Config: a
  // config.yml cannot set it), but a task field set once in the transaction (BigqueryTaskBuilder)
  // and carried to every task, as ruby makes its converters there and reads a named timezone's
  // offset at that moment (TimeWithZone.zone_offset), once for the run, so that no task takes a
  // moment of its own.
  long getStartedAt();

  void setStartedAt(long startedAt);

  @Config("delete_from_local_when_job_end")
  @ConfigDefault("true")
  boolean getDeleteFromLocalWhenJobEnd();

  @Config("is_skip_job_result_check")
  @ConfigDefault("false")
  boolean getIsSkipJobResultCheck();

  @Config("abort_on_error")
  @ConfigDefault("null")
  Optional<Boolean> getAbortOnError();

  void setAbortOnError(Optional<Boolean> abortOnError);

  // TODO: this is not corresponding to before_load SQL syntax
  @Config("enable_standard_sql")
  @ConfigDefault("false")
  boolean getEnableStandardSQL();

  @Config("retries")
  @ConfigDefault("5")
  int getRetries();

  // Backoff for retrying individual BigQuery API calls (gax RetrySettings). The delay defaults
  // mirror gax's own (ServiceOptions.getDefaultRetrySettings()).
  @Config("retry_initial_delay_sec")
  @ConfigDefault("1")
  int getRetryInitialDelaySec();

  @Config("retry_max_delay_sec")
  @ConfigDefault("32")
  int getRetryMaxDelaySec();

  @Config("retry_delay_multiplier")
  @ConfigDefault("2.0")
  double getRetryDelayMultiplier();

  // One day rather than gax's default 50s: gax stops retrying once the elapsed time plus the next
  // delay would exceed the total timeout, which would cap `retries` at ~6 attempts (or 0 after a
  // single long read timeout). Ruby's HTTP client library applies a fixed 15-minute cap of its
  // own; here `retries` is kept as the effective limit instead.
  @Config("retry_total_timeout_sec")
  @ConfigDefault("86400")
  int getRetryTotalTimeoutSec();

  // Wait between job-level retries (resubmitting a completed-but-errored load/copy/query job).
  @Config("job_retry_initial_wait_sec")
  @ConfigDefault("2")
  int getJobRetryInitialWaitSec();

  @Config("job_retry_max_wait_sec")
  @ConfigDefault("10")
  int getJobRetryMaxWaitSec();

  @Config("open_timeout_sec")
  @ConfigDefault("300")
  int getOpenTimeoutSec();

  @Config("read_timeout_sec")
  @ConfigDefault("null")
  Optional<Integer> getReadTimeoutSec();

  // Deprecated alias of read_timeout_sec, kept for config compatibility with the ruby plugin.
  @Config("timeout_sec")
  @ConfigDefault("null")
  Optional<Integer> getTimeoutSec();

  // Kept only for config compatibility with the ruby plugin; see README.md for details.
  @Config("send_timeout_sec")
  @ConfigDefault("300")
  int getSendTimeoutSec();

  @Config("before_load")
  @ConfigDefault("null")
  Optional<String> getBeforeLoad();

  @Config("time_partitioning")
  @ConfigDefault("null")
  Optional<BigqueryTimePartitioning> getTimePartitioning();

  void setTimePartitioning(Optional<BigqueryTimePartitioning> bigqueryTimePartitioning);

  @Config("clustering")
  @ConfigDefault("null")
  Optional<BigqueryClustering> getClustering();

  @Config("merge_keys")
  @ConfigDefault("null")
  Optional<List<String>> getMergeKeys();

  @Config("merge_rule")
  @ConfigDefault("null")
  Optional<List<String>> getMergeRule();

  @Config("retain_column_descriptions")
  @ConfigDefault("false")
  Boolean getRetainColumnDescriptions();

  @Config("retain_column_policy_tags")
  @ConfigDefault("false")
  Boolean getRetainColumnPolicyTags();

  // Test-only seam: when set, redirects the BigQuery client at this host (e.g. a local
  // MockWebServer) instead of the real BigQuery API, bypassing credential setup entirely. Also
  // requires the TEST_HOST_ENABLED environment variable (set by the `test` Gradle task).
  @Config("test_host")
  @ConfigDefault("null")
  Optional<String> getTestHost();
}
