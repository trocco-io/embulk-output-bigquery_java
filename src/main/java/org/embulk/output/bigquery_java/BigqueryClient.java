package org.embulk.output.bigquery_java;

import com.google.api.gax.retrying.RetrySettings;
import com.google.api.services.bigquery.BigqueryScopes;
import com.google.cloud.ServiceOptions;
import com.google.cloud.TransportOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.CopyJobConfiguration;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.PolicyTags;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDataWriteChannel;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.WriteChannelConfiguration;
import com.google.cloud.http.HttpTransportOptions;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.embulk.config.ConfigException;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryConfigResolver;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.config.BigqueryTimePartitioning;
import org.embulk.output.bigquery_java.config.DescribedOption;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.exception.BigqueryBackendException;
import org.embulk.output.bigquery_java.exception.BigqueryException;
import org.embulk.output.bigquery_java.exception.BigqueryInternalException;
import org.embulk.output.bigquery_java.exception.BigqueryRateLimitExceededException;
import org.embulk.output.bigquery_java.exception.BigqueryUploadException;
import org.embulk.output.bigquery_java.testhost.TestHostBigQueryOptions;
import org.embulk.spi.Column;
import org.embulk.spi.Schema;
import org.embulk.spi.type.BooleanType;
import org.embulk.spi.type.DoubleType;
import org.embulk.spi.type.JsonType;
import org.embulk.spi.type.LongType;
import org.embulk.spi.type.StringType;
import org.embulk.spi.type.TimestampType;
import org.embulk.spi.type.Type;
import org.embulk.util.retryhelper.RetryExecutor;
import org.embulk.util.retryhelper.RetryGiveupException;
import org.embulk.util.retryhelper.Retryable;
import org.json.JSONObject;
import org.json.JSONTokener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

public class BigqueryClient {
  private final Logger logger = LoggerFactory.getLogger(BigqueryClient.class);
  private final BigQuery bigquery;
  private final String project;
  public final String destinationProject; // FIXME: should be private
  public final String destinationDataset; // FIXME: should be private
  private final String location;
  private final String locationForLog;
  private String jobLocation; // resolved by jobLocation(), null being an answer of its own
  private boolean jobLocationResolved;
  private final PluginTask task;
  private final Schema schema;
  private final List<BigqueryColumnOption> columnOptions;
  private FieldList cachedSrcFields = null;

  public BigqueryClient(PluginTask task, Schema schema) {
    this.task = task;
    this.schema = schema;
    project = task.getProject().orElseGet(this::getProjectIdFromJsonKeyfile);
    destinationProject = task.getDestinationProject().orElse(project);
    destinationDataset = task.getDataset();
    if (task.getLocation().isPresent()) {
      location = task.getLocation().get();
      locationForLog = task.getLocation().get();
    } else {
      location = null;
      locationForLog = "us/eu";
    }
    columnOptions = task.getColumnOptions().orElse(Collections.emptyList());
    try {
      bigquery = getBigQueryService();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  public static boolean isNeedUpdateTable(PluginTask task) {
    return needRetainColumnAttributes(task) || hasDescription(task.getColumnOptions());
  }

  private static boolean needRetainColumnAttributes(PluginTask task) {
    return task.getMode().equals("replace")
        && (task.getRetainColumnDescriptions() || task.getRetainColumnPolicyTags());
  }

  // Whether any of `options` (column options, or the field options nested under one), or any
  // field nested under those at any depth, has a description.
  private static boolean hasDescription(
      Optional<? extends List<? extends DescribedOption>> options) {
    return options
        .map(
            list ->
                list.stream()
                    .anyMatch(o -> o.getDescription().isPresent() || hasDescription(o.getFields())))
        .orElse(false);
  }

  public FieldList storeCachedSrcFieldsIfNeed() {
    if (!isNeedUpdateTable(task)) {
      return null;
    }
    Table srcTable = getTable(task.getTable());
    if (srcTable == null) {
      return null;
    }
    com.google.cloud.bigquery.Schema srcSchema = srcTable.getDefinition().getSchema();
    if (srcSchema == null) {
      return null;
    }
    cachedSrcFields = srcSchema.getFields();
    return cachedSrcFields;
  }

  private String getProjectIdFromJsonKeyfile() {
    if (!task.getJsonKeyfile().isPresent()) {
      throw new ConfigException("Either project or project_id in json_keyfile is required");
    }
    String projectId =
        new JSONObject(
                new JSONTokener(new ByteArrayInputStream(task.getJsonKeyfile().get().getContent())))
            .getString("project_id");
    if (projectId == null) {
      throw new ConfigException("Either project or project_id in json_keyfile is required");
    }
    return projectId;
  }

  private BigQuery getBigQueryService() throws IOException {
    return (TestHostBigQueryOptions.isEnabled(task)
            ? TestHostBigQueryOptions.builder(task)
            : BigQueryOptions.newBuilder()
                .setCredentials(new Auth(task).getCredentials(BigqueryScopes.BIGQUERY)))
        .setRetrySettings(buildRetrySettings(task))
        .setTransportOptions(buildTransportOptions(task))
        .setProjectId(project)
        // For jobs.get / jobs.cancel / getQueryResults only; see jobIdWithLocation().
        .setLocation(location)
        .build()
        .getService();
  }

  static RetrySettings buildRetrySettings(PluginTask task) {
    return ServiceOptions.getDefaultRetrySettings()
        .toBuilder()
        // +1: task.getRetries() means "number of retries", matching
        // RetryExecutor#withRetryLimit usage elsewhere in this class, while
        // RetrySettings#setMaxAttempts counts total attempts.
        .setMaxAttempts(task.getRetries() + 1)
        .setInitialRetryDelay(Duration.ofSeconds(task.getRetryInitialDelaySec()))
        .setMaxRetryDelay(Duration.ofSeconds(task.getRetryMaxDelaySec()))
        .setRetryDelayMultiplier(task.getRetryDelayMultiplier())
        // gax would otherwise draw each delay from [0, delay], halving the expected wait. Ruby's
        // client library randomizes around the nominal value (0.5x to 1.5x) instead, so applying
        // the delays as configured keeps java inside ruby's range.
        .setJittered(false)
        .setTotalTimeout(Duration.ofSeconds(task.getRetryTotalTimeoutSec()))
        .build();
  }

  // Ranges are checked up front by BigqueryConfigValidator#validateTimeouts, so the int
  // millisecond conversions here can't overflow.
  static TransportOptions buildTransportOptions(PluginTask task) {
    return HttpTransportOptions.newBuilder()
        .setConnectTimeout(task.getOpenTimeoutSec() * 1000)
        .setReadTimeout((int) (BigqueryConfigResolver.effectiveReadTimeoutSec(task) * 1000))
        .build();
  }

  // Backs load()/copy()/runQuery()/executeQuery()'s job-level retry (a fresh job resubmission
  // after a completed-but-errored job), separate from the gax RetrySettings above.
  private RetryExecutor buildJobRetryExecutor() {
    return RetryExecutor.builder()
        .withRetryLimit(task.getRetries())
        .withInitialRetryWaitMillis(task.getJobRetryInitialWaitSec() * 1000)
        .withMaxRetryWaitMillis(task.getJobRetryMaxWaitSec() * 1000)
        .build();
  }

  // For upload(), whose retries are immediate like ruby's; see there and shouldResendUpload().
  private RetryExecutor buildUploadRetryExecutor() {
    return RetryExecutor.builder()
        .withRetryLimit(task.getRetries())
        .withInitialRetryWaitMillis(0)
        .withMaxRetryWaitMillis(0)
        .build();
  }

  public Dataset createDataset() {
    return createDataset(destinationDataset);
  }

  public Dataset createDataset(String dataset) {
    return createDataset(destinationProject, dataset);
  }

  private Dataset createDataset(String project, String dataset) {
    DatasetInfo.Builder builder = DatasetInfo.newBuilder(DatasetId.of(project, dataset));
    if (location != null) {
      builder.setLocation(location);
    }
    return bigquery.create(builder.build());
  }

  public Dataset getDataset() {
    return getDataset(destinationDataset);
  }

  public Dataset getDataset(String dataset) {
    return getDataset(destinationProject, dataset);
  }

  private Dataset getDataset(String project, String dataset) {
    return bigquery.getDataset(DatasetId.of(project, dataset));
  }

  public Job getJob(JobId jobId) {
    return bigquery.getJob(jobId);
  }

  // The id of a job this client creates, carrying the configured location as ruby puts
  // `location` into the job_reference of every job it inserts. BigQueryOptions.setLocation()
  // does not cover this: google-cloud-bigquery 2.14.0 applies the options-level location in
  // jobs.get, jobs.cancel and getQueryResults only, never in create(JobInfo) (which is also what
  // query() and the resumable upload insert through).
  private JobId jobIdWithLocation(String jobId) {
    JobId.Builder builder = JobId.newBuilder().setJob(jobId);
    if (location != null) {
      builder.setLocation(location);
    }
    return builder.build();
  }

  // Where this client's jobs run: `location` if configured, else the destination dataset's,
  // asked for once (so this can throw). jobs.get on a job id this plugin made up needs it outside
  // the US and EU multi-regions, or answers 404 for a job that exists; ruby's wait_load likewise
  // falls back to the job reference's location.
  private String jobLocation() {
    if (!jobLocationResolved) {
      if (location != null) {
        jobLocation = location;
      } else {
        Dataset dataset = getDataset();
        jobLocation = dataset == null ? null : dataset.getLocation();
      }
      jobLocationResolved = true;
    }
    return jobLocation;
  }

  // The table itself: a partition decorator on the name is removed first, as ruby's get_table
  // does. Null when there is no such table.
  public Table getTable(String table) {
    return getTable(table, destinationDataset);
  }

  private Table getTable(String table, String dataset) {
    return getTable(table, dataset, destinationProject);
  }

  private Table getTable(String table, String dataset, String project) {
    return getTableOrPartition(BigqueryUtil.chompPartitionDecorator(table), dataset, project);
  }

  // The name as it is given, as ruby's get_table_or_partition: with a partition decorator, the
  // answer is about that partition (its rows, not the table's). See deleteTableOrPartition().
  public Table getTableOrPartition(String table) {
    return getTableOrPartition(table, destinationDataset);
  }

  private Table getTableOrPartition(String table, String dataset) {
    return getTableOrPartition(table, dataset, destinationProject);
  }

  private Table getTableOrPartition(String table, String dataset, String project) {
    return bigquery.getTable(TableId.of(project, dataset, table));
  }

  public void createTableIfNotExist(String table) {
    createTableIfNotExist(table, destinationDataset);
  }

  public void createTableIfNotExist(String table, String dataset) {
    createTableIfNotExist(table, dataset, destinationProject);
  }

  private void createTableIfNotExist(String srcTable, String dataset, String project) {
    String table = srcTable;

    StandardTableDefinition.Builder tableDefinitionBuilder = StandardTableDefinition.newBuilder();
    tableDefinitionBuilder.setSchema(buildSchema(schema, columnOptions));
    if (BigqueryUtil.hasPartitionDecorator(table)) {
      table = BigqueryUtil.chompPartitionDecorator(table);
      tableDefinitionBuilder.setTimePartitioning(TimePartitioning.of(TimePartitioning.Type.DAY));
    }
    if (task.getTimePartitioning().isPresent()) {
      tableDefinitionBuilder.setTimePartitioning(
          buildTimePartitioning(task.getTimePartitioning().get()));
    }
    if (task.getClustering().isPresent()) {
      tableDefinitionBuilder.setClustering(
          Clustering.newBuilder().setFields(task.getClustering().get().getFields().get()).build());
    }
    TableDefinition tableDefinition = tableDefinitionBuilder.build();

    try {
      bigquery.create(
          TableInfo.newBuilder(TableId.of(project, dataset, table), tableDefinition).build());
    } catch (BigQueryException e) {
      if (e.getCode() == 409 && e.getMessage().contains("Already Exists:")) {
        return;
      }
      logger.error(
          String.format("embulk-out_bigquery: insert_table(%s:%s.%s)", project, dataset, table));
      throw new BigqueryException(
          String.format(
              "failed to create table %s:%s.%s, response: %s", project, dataset, table, e));
    }
  }

  public void updateTableIfNeed() {
    updateTableIfNeed(task.getTable());
  }

  // targetTable lets callers patch a table other than task.getTable(), e.g. to trial-apply
  // policy tags to the temp table before copying into the destination table (see
  // BigqueryJavaOutputPlugin's policy tag permission check for mode:replace).
  public void updateTableIfNeed(String targetTable) {
    Table table = this.getTable(targetTable);
    if (table == null) {
      // getTable() maps a 404 to null. The table was there to load into, so this is reported
      // rather than dereferenced.
      throw new BigqueryException(
          String.format(
              "failed to update table %s:%s.%s: it does not exist",
              destinationProject, destinationDataset, targetTable));
    }
    com.google.cloud.bigquery.Schema schema = table.getDefinition().getSchema();
    if (schema == null) {
      return;
    }
    com.google.cloud.bigquery.Schema patchSchema =
        buildPatchSchema(task, schema.getFields(), cachedSrcFields);
    if (patchSchema == null) {
      return;
    }
    try {
      bigquery.update(
          TableInfo.newBuilder(
                  TableId.of(
                      destinationProject,
                      destinationDataset,
                      BigqueryUtil.chompPartitionDecorator(targetTable)),
                  StandardTableDefinition.newBuilder().setSchema(patchSchema).build())
              .build());
    } catch (BigQueryException e) {
      logger.error(
          String.format(
              "embulk-output-bigquery: update_table(%s:%s.%s)",
              destinationProject, destinationDataset, targetTable));
      throw new BigqueryException(
          String.format(
              "failed to update table %s:%s.%s, response: %s",
              destinationProject, destinationDataset, targetTable, e),
          e);
    }
  }

  // Removes policy tags from a table's schema. Used to let a copy from the temp table succeed
  // for users who can apply policy tags (Policy Tag Admin) but cannot read policy-tagged data:
  // after the permission check in updateTableIfNeed() confirms tags can be applied, the tags are
  // cleared again here so the temp table can be read during copy(), then re-applied to the
  // destination table by the final updateTableIfNeed() call.
  public void clearPolicyTags(String targetTable) {
    Table table = this.getTable(targetTable);
    if (table == null) {
      // getTable() maps a 404 to null, as in updateTableIfNeed(String).
      throw new BigqueryException(
          String.format(
              "failed to clear policy tags on table %s:%s.%s: it does not exist",
              destinationProject, destinationDataset, targetTable));
    }
    com.google.cloud.bigquery.Schema schema = table.getDefinition().getSchema();
    // No tag to clear: no patch, rather than one that changes nothing.
    if (schema == null || !hasPolicyTags(schema.getFields())) {
      return;
    }
    com.google.cloud.bigquery.Schema clearedSchema =
        com.google.cloud.bigquery.Schema.of(clearPolicyTagsFromFields(schema.getFields()));
    try {
      bigquery.update(
          TableInfo.newBuilder(
                  TableId.of(
                      destinationProject,
                      destinationDataset,
                      BigqueryUtil.chompPartitionDecorator(targetTable)),
                  StandardTableDefinition.newBuilder().setSchema(clearedSchema).build())
              .build());
    } catch (BigQueryException e) {
      logger.error(
          String.format(
              "embulk-output-bigquery: clear_policy_tags(%s:%s.%s)",
              destinationProject, destinationDataset, targetTable));
      throw new BigqueryException(
          String.format(
              "failed to clear policy tags on table %s:%s.%s, response: %s",
              destinationProject, destinationDataset, targetTable, e),
          e);
    }
  }

  // Whether any field, at any nesting depth, carries a policy tag.
  static boolean hasPolicyTags(FieldList fields) {
    for (Field field : fields) {
      PolicyTags policyTags = field.getPolicyTags();
      if (policyTags != null && policyTags.getNames() != null && !policyTags.getNames().isEmpty()) {
        return true;
      }
      if (field.getSubFields() != null && hasPolicyTags(field.getSubFields())) {
        return true;
      }
    }
    return false;
  }

  // For creating a table: sets the policy tags of every field to null, at any nesting depth, so
  // that the request carries no policy tag setting and the table is created without any.
  static List<Field> omitPolicyTagsFromFields(FieldList fields) {
    return replacePolicyTags(fields, null);
  }

  // For updating a table: sets the policy tags of every tagged field to an empty list of names,
  // at any nesting depth, so that the PATCH overwrites the tags with nothing. Null would not do
  // here: an update skips a field whose policy tags are null and leaves its tags in place.
  public static List<Field> clearPolicyTagsFromFields(FieldList fields) {
    return replacePolicyTags(
        fields, PolicyTags.newBuilder().setNames(Collections.emptyList()).build());
  }

  // Puts `replacement` in place of the policy tags of every field that has them, at any nesting
  // depth. A field without policy tags is left as it is.
  private static List<Field> replacePolicyTags(FieldList fields, PolicyTags replacement) {
    List<Field> replaced = new ArrayList<>();
    for (Field field : fields) {
      Field.Builder fieldBuilder = field.toBuilder();
      if (field.getPolicyTags() != null) {
        fieldBuilder.setPolicyTags(replacement);
      }
      if (field.getSubFields() != null) {
        fieldBuilder.setType(
            field.getType(), FieldList.of(replacePolicyTags(field.getSubFields(), replacement)));
      }
      replaced.add(fieldBuilder.build());
    }
    return replaced;
  }

  public static com.google.cloud.bigquery.Schema buildPatchSchema(
      PluginTask task, FieldList currentFields, FieldList dstFields) {
    if (!isNeedUpdateTable(task)) {
      return null;
    }
    // Nothing to apply and nothing to copy from: no patch, rather than one that changes nothing.
    if (dstFields == null && !hasDescription(task.getColumnOptions())) {
      return null;
    }

    // dstFields (the previous table's schema) is only needed for the retain-from-previous-table
    // copy, which only ever applies in mode:replace. It can be null here (e.g. the destination
    // table didn't exist yet when storeCachedSrcFieldsIfNeed() ran), in which case
    // column_options[].description can still be applied below.
    List<Field> updatedFields = new ArrayList<>();
    for (Field field : currentFields) {
      Field srcField =
          dstFields == null
              ? null
              : dstFields.stream()
                  .filter(x -> x.getName().equals(field.getName()))
                  .findFirst()
                  .orElse(null);
      Optional<BigqueryColumnOption> columnOption =
          task.getColumnOptions()
              .flatMap(
                  columnOptions -> BigqueryUtil.findColumnOption(field.getName(), columnOptions));
      updatedFields.add(patchField(field, srcField, task, columnOption.orElse(null)));
    }
    return com.google.cloud.bigquery.Schema.of(updatedFields);
  }

  // Patches a single field, recursing into RECORD sub-fields so that both the
  // retain-from-previous-table copy and column_options[].fields[].description apply at any
  // nesting depth, matching hasDescription()'s recursion (used by
  // isNeedUpdateTable() above). `option` is the field's column_options[] entry (or fields[]
  // entry, below the top level), null when it has none.
  private static Field patchField(
      Field field, Field srcField, PluginTask task, DescribedOption option) {
    Field.Builder fieldBuilder = field.toBuilder();
    // Only what the previous table had is carried over, as ruby does (`if src_field.description`):
    // where it had none, whatever the loaded table carries (from a template table, say) stays.
    if (needRetainColumnAttributes(task) && srcField != null) {
      if (task.getRetainColumnDescriptions() && srcField.getDescription() != null) {
        fieldBuilder.setDescription(srcField.getDescription());
      }
      if (task.getRetainColumnPolicyTags() && srcField.getPolicyTags() != null) {
        fieldBuilder.setPolicyTags(srcField.getPolicyTags());
      }
    }
    // column_options[].description is applied regardless of mode or the retain_column_*
    // flags, unlike the retain-from-previous-table copy above which only makes sense for
    // mode:replace.
    if (option != null && option.getDescription().isPresent()) {
      fieldBuilder.setDescription(option.getDescription().get());
    }

    // A RECORD always has at least one sub-field: the library refuses to build one without
    // (Field.Builder#setType, which fromPb() goes through as well), so an empty list needs no
    // guard here.
    if (field.getSubFields() != null) {
      FieldList srcSubFields = srcField == null ? null : srcField.getSubFields();
      List<BigqueryFieldOption> nestedFieldOptions =
          option == null ? null : option.getFields().orElse(null);
      List<Field> patchedSubFields = new ArrayList<>();
      for (Field subField : field.getSubFields()) {
        Field matchingSrcSubField =
            srcSubFields == null
                ? null
                : srcSubFields.stream()
                    .filter(x -> x.getName().equals(subField.getName()))
                    .findFirst()
                    .orElse(null);
        BigqueryFieldOption subFieldOption =
            nestedFieldOptions == null
                ? null
                : findFieldOption(subField.getName(), nestedFieldOptions).orElse(null);
        patchedSubFields.add(patchField(subField, matchingSrcSubField, task, subFieldOption));
      }
      fieldBuilder.setType(field.getType(), FieldList.of(patchedSubFields));
    }

    return fieldBuilder.build();
  }

  private static Optional<BigqueryFieldOption> findFieldOption(
      String fieldName, List<BigqueryFieldOption> fieldOptions) {
    return fieldOptions.stream().filter(f -> f.getName().equals(fieldName)).findFirst();
  }

  public TimePartitioning buildTimePartitioning(BigqueryTimePartitioning bigqueryTimePartitioning) {
    TimePartitioning.Builder timePartitioningBuilder;

    switch (bigqueryTimePartitioning.getType().toUpperCase()) {
      case "HOUR":
        timePartitioningBuilder = TimePartitioning.newBuilder(TimePartitioning.Type.HOUR);
        break;
      case "DAY":
        timePartitioningBuilder = TimePartitioning.newBuilder(TimePartitioning.Type.DAY);
        break;
      case "MONTH":
        timePartitioningBuilder = TimePartitioning.newBuilder(TimePartitioning.Type.MONTH);
        break;
      case "YEAR":
        timePartitioningBuilder = TimePartitioning.newBuilder(TimePartitioning.Type.YEAR);
        break;
      default:
        throw new RuntimeException("time_partitioning.type is not HOUR, DAY, MONTH, or YEAR");
    }

    if (bigqueryTimePartitioning.getExpirationMs().isPresent()) {
      timePartitioningBuilder.setExpirationMs(bigqueryTimePartitioning.getExpirationMs().get());
    }

    if (bigqueryTimePartitioning.getField().isPresent()) {
      timePartitioningBuilder.setField(bigqueryTimePartitioning.getField().get());
    }
    return timePartitioningBuilder.build();
  }

  public JobStatistics.LoadStatistics load(
      Path loadFile, String table, JobInfo.WriteDisposition writeDisposition)
      throws BigqueryException {
    try {
      // https://cloud.google.com/bigquery/quotas#standard_tables
      // Maximum rate of table metadata update operations — 5 operations every 10 seconds per table
      return buildJobRetryExecutor()
          .runInterruptible(
              new Retryable<JobStatistics.LoadStatistics>() {
                @Override
                public JobStatistics.LoadStatistics call() {
                  UUID uuid = UUID.randomUUID();
                  String jobId = String.format("embulk_load_job_%s", uuid);

                  if (Files.exists(loadFile)) {
                    logger.info(
                        "embulk-output-bigquery: Load job starting... job_id:[{}] {} => {}:{}.{} in {}",
                        jobId,
                        loadFile,
                        destinationProject,
                        destinationDataset,
                        table,
                        locationForLog);
                  } else {
                    logger.info(
                        "embulk-output-bigquery: Load job starting... {} does not exist, skipped",
                        loadFile);
                    // As ruby, whose load returns nil here: the transaction report counts this
                    // as 0 rows, so the rows the file held show up in num_rejected_rows, and
                    // abort_on_error (unless set, on when max_bad_records is 0) fails the run
                    // on the mismatch. Without it the run goes on without those rows, as in
                    // ruby.
                    return null;
                  }

                  TableId tableId = TableId.of(destinationProject, destinationDataset, table);
                  WriteChannelConfiguration writeChannelConfiguration =
                      WriteChannelConfiguration.newBuilder(tableId)
                          .setFormatOptions(FormatOptions.json())
                          .setWriteDisposition(writeDisposition)
                          .setMaxBadRecords(task.getMaxBadRecords())
                          .setIgnoreUnknownValues(task.getIgnoreUnknownValues())
                          .setSchema(buildSchema(schema, columnOptions))
                          .build();
                  Job job = upload(loadFile, table, jobId, writeChannelConfiguration);
                  return (JobStatistics.LoadStatistics) waitForLoad(job);
                }

                @Override
                public boolean isRetryableException(Exception exception) {
                  return exception instanceof BigqueryBackendException
                      || exception instanceof BigqueryRateLimitExceededException
                      || exception instanceof BigqueryInternalException;
                }

                @Override
                public void onRetry(
                    Exception exception, int retryCount, int retryLimit, int retryWait)
                    throws RetryGiveupException {
                  String message =
                      String.format(
                          "embulk-output-bigquery: Load job failed. Retrying %d/%d after %d seconds. Message: %s",
                          retryCount, retryLimit, retryWait / 1000, exception.getMessage());
                  if (retryCount % task.getRetries() == 0) {
                    logger.warn(message, exception);
                  } else {
                    logger.warn(message);
                  }
                }

                @Override
                public void onGiveup(Exception firstException, Exception lastException)
                    throws RetryGiveupException {
                  logger.error("embulk-output-bigquery: Give up retrying for Load job");
                }
              });

    } catch (RetryGiveupException ex) {
      if (ex.getCause() instanceof BigqueryException) {
        throw (BigqueryException) ex.getCause();
      }
      // TODO:
      throw new RuntimeException(ex);
    } catch (InterruptedException ex) {
      throw new BigqueryException("interrupted");
    }
  }

  // Mirrors ruby's with_network_retry, which sits inside with_job_retry: the job id is fixed for
  // the whole upload, so a retry re-sends the file under the same id (as a new resumable session)
  // instead of creating a second job, and retries are immediate. A job that ran and failed is
  // retried by the caller with a new job id, like ruby's with_job_retry.
  private Job upload(
      Path loadFile,
      String table,
      String jobId,
      WriteChannelConfiguration writeChannelConfiguration) {
    // Set when an attempt ends in a way that could have lost the answer that creates the job, so
    // that the last attempt failing some other way doesn't hide what an earlier one may have
    // left behind. Only ever written from this thread, inside runInterruptible().
    boolean[] anAttemptMayHaveLeftAJob = {false};
    try {
      return buildUploadRetryExecutor()
          .runInterruptible(
              new Retryable<Job>() {
                @Override
                public Job call() {
                  return uploadOnce(loadFile, table, jobId, writeChannelConfiguration);
                }

                @Override
                public boolean isRetryableException(Exception exception) {
                  return exception instanceof BigqueryUploadException;
                }

                @Override
                public void onRetry(
                    Exception exception, int retryCount, int retryLimit, int retryWait) {
                  // Reached only for a BigqueryUploadException, which is a lost answer by
                  // definition (shouldResendUpload()).
                  anAttemptMayHaveLeftAJob[0] = true;
                  logger.warn(
                      "embulk-output-bigquery: retry #{}, {}", retryCount, exception.getMessage());
                }

                // Reached both when the retries are used up and for a failure that is not
                // retryable at all; only the former gets the "exhausted" line.
                @Override
                public void onGiveup(Exception firstException, Exception lastException)
                    throws RetryGiveupException {
                  if (lastException instanceof BigqueryUploadException) {
                    logger.error(
                        "embulk-output-bigquery: retry exhausted #{}, {}",
                        task.getRetries(),
                        lastException.getMessage());
                  }
                  // RetryExecutor would wrap the first failure; the last one is the one to report
                  // (e.g. a 4xx after a 5xx).
                  throw new RetryGiveupException(lastException);
                }
              });
    } catch (RetryGiveupException ex) {
      // Whatever re-sending there was to do is done and no 409 came of it (uploadOnce() returns
      // the job when one does): ask whether the job is there rather than fail on a guess.
      if (mayHaveLeftAJob(ex.getCause(), anAttemptMayHaveLeftAJob[0])) {
        Job existing = jobLeftByAFailedUpload(jobId, loadFile, table);
        if (existing != null) {
          return existing;
        }
      }
      if (ex.getCause() instanceof BigqueryException) {
        throw (BigqueryException) ex.getCause();
      }
      throw new RuntimeException(ex);
    } catch (InterruptedException ex) {
      throw new BigqueryException("interrupted");
    }
  }

  // Whether an upload that failed this way may have left a load job behind. BigQuery makes the
  // job when the last chunk lands, so any failure that could have lost or missed the answer to
  // that request counts, whether it was the library that ran out of attempts on it or upload()
  // (shouldResendUpload()). A 4xx does not: BigQuery answered, and refused. Neither does a
  // lookup that failed, which asked this very question already.
  static boolean mayHaveLeftAJob(Throwable uploadFailure, boolean anEarlierAttemptMayHave) {
    if (uploadFailure instanceof JobLookupException) {
      return false;
    }
    if (anEarlierAttemptMayHave) {
      return true;
    }
    Throwable cause = uploadFailure == null ? null : uploadFailure.getCause();
    return cause instanceof BigQueryException && isTransientFailure((BigQueryException) cause);
  }

  // An upload refused as a duplicate whose job could not be looked up.
  private static class JobLookupException extends BigqueryException {
    JobLookupException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  // The chunk size the upload goes up in, the channel's own default (60 x 256 KiB);
  // uploadChunkSizeFor() nudges it for a file that is a multiple of it. Public for the
  // mock-server tests, which size their files by it.
  public static final int DEFAULT_UPLOAD_CHUNK_SIZE = 60 * 256 * 1024;

  // The channel's unit: it rounds a chunk size up to a multiple of this, and cuts what it sends
  // down to one. Both constants copy the library's own (BaseWriteChannel's MIN_CHUNK_SIZE and
  // DEFAULT_CHUNK_SIZE, private there); a library bump that changes the unit shows in the
  // mock-server tests' Content-Range checks.
  static final int UPLOAD_CHUNK_SIZE_STEP = 256 * 1024;

  // The chunk size to upload a file of `fileSize` bytes with: the library's default, unless the
  // file is an exact multiple of it. BaseWriteChannel sends a chunk whenever its buffer reaches
  // the chunk size, and close() sends whatever is left as the final request, the one that
  // completes the session and creates the load job. With nothing left, the library skips that
  // request (HttpBigQueryRpc#write returns null for length 0, on upstream main as well): the
  // session is never completed, no job exists, getJob() is null, and the waiter failed on it
  // with a NullPointerException. That is a gap in the library: its channel expects the job back
  // from that zero-length write (TableDataWriteChannelTest#testCloseWithoutFlush), and
  // google-cloud-storage's RPC does send it, as "Content-Range: bytes */<size>", which BigQuery
  // accepts too (verified). Sending it from here, which was tried first, means building and
  // reading that request ourselves, and grew well beyond this; a chunk size the file isn't a
  // multiple of always leaves a final chunk instead, and keeps every request the library's own.
  // The next candidate is 256 KiB larger, as the library rounds a chunk size up to a multiple
  // of that.
  //
  // This relies on no write to the channel exceeding 256 KiB (uploadOnce() writes by that
  // much, the channel's unit, at most): the buffer
  // is below the chunk size before each write, so it can't end more than 256 KiB past it, and
  // the channel, which cuts what it sends down to a multiple of 256 KiB, then sends exactly
  // the chunk size; a larger write could leave a remainder this arithmetic doesn't expect. An
  // empty file is left as it was (nothing to send at all, so no job); a writer only creates
  // its file on the first row, so the plugin never loads one.
  static int uploadChunkSizeFor(long fileSize) {
    int chunkSize = DEFAULT_UPLOAD_CHUNK_SIZE;
    while (fileSize > 0 && fileSize % chunkSize == 0) {
      chunkSize += UPLOAD_CHUNK_SIZE_STEP;
    }
    return chunkSize;
  }

  // Package-private so the MockWebServer tests can lose an attempt the way a reset under TLS
  // does, which a plain-HTTP server can't stage: the library retries whatever it shows it.
  Job uploadOnce(
      Path loadFile,
      String table,
      String jobId,
      WriteChannelConfiguration writeChannelConfiguration) {
    TableDataWriteChannel writer;
    // The channel reports network failures as BigQueryException (a RuntimeException), not
    // IOException: BigQueryRpc#write translates the IOException and flushBuffer() rethrows it.
    // IOException here comes from the local file: opening, reading or closing it.
    try {
      // Opened and sized before the session is: a file that is missing or can't be read fails
      // here, with no request made and no session left behind.
      try (InputStream in = Files.newInputStream(loadFile)) {
        int chunkSize = uploadChunkSizeFor(Files.size(loadFile));
        writer = bigquery.writer(jobIdWithLocation(jobId), writeChannelConfiguration);
        writer.setChunkSize(chunkSize);
        // Written by the channel's unit at most, which uploadChunkSizeFor() counts on.
        byte[] buffer = new byte[UPLOAD_CHUNK_SIZE_STEP];
        for (int read; (read = in.read(buffer)) != -1; ) {
          writer.write(ByteBuffer.wrap(buffer, 0, read));
        }
      }
      // Deliberately not closed by try-with-resources: closing the channel after a failed
      // upload finalizes the resumable session with the bytes sent so far, and BigQuery then
      // starts a load job for that partial file. It is only closed (and the load job started)
      // once the whole file has been written.
      writer.close();
    } catch (IOException e) {
      // A file that can't be read won't become readable by retrying; ruby's with_network_retry
      // only retries socket errors too.
      throw new BigqueryException(uploadFailureMessage(loadFile, table, e), e);
    } catch (BigQueryException e) {
      // A 409 on the request that creates the job means a previous attempt did create it (it is
      // the final chunk that creates the job) but its response was lost, so the retry under the
      // same job id is refused. The job id is a fresh UUID per load(), so nothing else can
      // conflict; and rather than trusting the error text (the library doesn't parse the error
      // body on this path, so there is no structured reason either), the job is looked up: if
      // it exists, wait for it instead of failing, or of starting a second one. If it ran and
      // failed, the caller's job-level retry resubmits under a new id as usual.
      // ruby (verified): with_network_retry re-sends insert_job under the same job_id, the retry
      // gets 409 "duplicate: Already Exists: Job", load raises Error, and since the first job did
      // run its rows are in the table, so the user's rerun appends them a second time. This goes
      // one step further on purpose.
      if (e.getCode() == 409) {
        Job existing = lookUpRefusedJob(jobId, loadFile, table, e);
        if (existing != null) {
          return existing;
        }
        // jobLocation() was resolved by the lookup above, so this costs no further request.
        logger.warn(
            "embulk-output-bigquery: the upload of {} was refused as a duplicate of job_id:[{}], but no such job was found in {}; its rows may already be in {}:{}.{}",
            loadFile,
            jobId,
            jobLocation() == null ? "the default location" : jobLocation(),
            destinationProject,
            destinationDataset,
            table);
      }
      throw uploadFailure(loadFile, table, e);
    }
    return writer.getJob();
  }

  // The job a same-id upload retry was refused for (uploadOnce), or null if there is none. A
  // lookup that fails ends the load: the job's state is unknown, and a new id could load the rows
  // twice.
  private Job lookUpRefusedJob(
      String jobId, Path loadFile, String table, BigQueryException refusal) {
    try {
      return lookUpJob(jobId);
    } catch (RetryGiveupException ex) {
      BigqueryException failure =
          new JobLookupException(
              String.format(
                  "embulk-output-bigquery: failed to look up job_id:[%s] after the upload of %s to %s:%s.%s was refused as a duplicate of it, message: %s",
                  jobId,
                  loadFile,
                  destinationProject,
                  destinationDataset,
                  table,
                  ex.getCause().getMessage()),
              ex.getCause());
      failure.addSuppressed(refusal);
      throw failure;
    } catch (InterruptedException ex) {
      throw new BigqueryException("interrupted");
    }
  }

  // The job a failed upload left behind, or null if there is none or it can't be told: the 409
  // case of uploadOnce() (see the comment there) reached without a 409, since nothing re-sent
  // the file. One request, checked once before giving up.
  private Job jobLeftByAFailedUpload(String jobId, Path loadFile, String table) {
    Job existing;
    try {
      existing = lookUpJob(jobId);
    } catch (InterruptedException ex) {
      // The run is being cancelled. Say so to whatever blocks next, since the upload failure
      // this was checking on is about to propagate in its place.
      Thread.currentThread().interrupt();
      return null;
    } catch (RuntimeException | RetryGiveupException ex) {
      logger.warn(
          "embulk-output-bigquery: could not tell whether the failed upload of {} left job_id:[{}] behind",
          loadFile,
          jobId,
          ex);
      return null;
    }
    if (existing != null) {
      logger.warn(
          "embulk-output-bigquery: the upload of {} failed but had created job_id:[{}]; waiting for it rather than failing, which would load its rows again on a rerun",
          loadFile,
          jobId);
    }
    return existing;
  }

  // The job with this id, or null if BigQuery has none. Retried with the job-retry waits.
  private Job lookUpJob(String jobId) throws RetryGiveupException, InterruptedException {
    return buildJobRetryExecutor()
        .runInterruptible(
            new Retryable<Job>() {
              @Override
              public Job call() {
                // Inside call() so that jobLocation() failing counts as the lookup failing.
                return bigquery.getJob(
                    JobId.newBuilder().setJob(jobId).setLocation(jobLocation()).build());
              }

              @Override
              public boolean isRetryableException(Exception exception) {
                return exception instanceof BigQueryException
                    && isTransientFailure((BigQueryException) exception);
              }

              @Override
              public void onRetry(
                  Exception exception, int retryCount, int retryLimit, int retryWait) {
                logger.warn(
                    "embulk-output-bigquery: looking up job_id:[{}] failed. Retrying {}/{} after {} seconds. Message: {}",
                    jobId,
                    retryCount,
                    retryLimit,
                    retryWait / 1000,
                    exception.getMessage());
              }

              @Override
              public void onGiveup(Exception firstException, Exception lastException)
                  throws RetryGiveupException {
                throw new RetryGiveupException(lastException);
              }
            });
  }

  // The exception for an upload attempt that failed with `e`: a BigqueryUploadException, which
  // upload() re-sends the file for, only when shouldResendUpload() says so.
  private BigqueryException uploadFailure(Path loadFile, String table, BigQueryException e) {
    String msg = uploadFailureMessage(loadFile, table, e);
    return shouldResendUpload(e)
        ? new BigqueryUploadException(msg, e)
        : new BigqueryException(msg, e);
  }

  // Whether upload() should re-send the whole file in a new session. The library retries each
  // request of an upload `retries` times inside the session, with the backoff from
  // buildRetrySettings(), but judges only the outer exception: on a TLS connection the JDK
  // reports a reset or a broken pipe as an SSLException with the socket error as its cause, and
  // that it won't retry. Those are re-sent here, as ruby's with_network_retry re-sends the same
  // socket errors (wrapped in SSLError by httpclient); what the library did retry is not, as that
  // would multiply both the attempts and the bytes by `retries` again. ruby retries less still:
  // its client library is set to no retries, and the Error a 5xx becomes is not one of the three
  // classes with_job_retry rescues.
  // Package-private for the unit test: a TLS-level failure can't be staged on the plain-HTTP
  // MockWebServer.
  static boolean shouldResendUpload(BigQueryException e) {
    return !e.isRetryable() && hasSocketErrorCause(e);
  }

  // A failure about the network or the service rather than the request, so it may have lost an
  // answer: used to tell whether a job may be out there (mayHaveLeftAJob) and whether to retry
  // the jobs.get that would find it. That one retries what the library retried as well: it is a
  // few hundred bytes, and giving up fails a load whose job may have run.
  private static boolean isTransientFailure(BigQueryException e) {
    return e.isRetryable() || hasSocketErrorCause(e);
  }

  // A socket error anywhere down the cause chain; see shouldResendUpload().
  private static boolean hasSocketErrorCause(BigQueryException e) {
    for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
      if (cause instanceof SocketException || cause instanceof SocketTimeoutException) {
        return true;
      }
    }
    return false;
  }

  private String uploadFailureMessage(Path loadFile, String table, Exception cause) {
    return String.format(
        "embulk-output-bigquery: failed to upload %s to %s:%s.%s, message: %s",
        loadFile, destinationProject, destinationDataset, table, cause.getMessage());
  }

  public JobStatistics.CopyStatistics copy(
      String sourceTable, String destinationTable, JobInfo.WriteDisposition writeDisposition)
      throws BigqueryException {
    return copy(sourceTable, destinationTable, destinationDataset, writeDisposition);
  }

  public JobStatistics.CopyStatistics copy(
      String sourceTable,
      String destinationTable,
      String destinationDataset,
      JobInfo.WriteDisposition writeDisposition)
      throws BigqueryException {
    return copy(
        TableId.of(destinationProject, this.destinationDataset, sourceTable),
        TableId.of(destinationProject, destinationDataset, destinationTable),
        writeDisposition);
  }

  private JobStatistics.CopyStatistics copy(
      TableId sourceTable, TableId destinationTable, JobInfo.WriteDisposition writeDisposition)
      throws BigqueryException {
    try {
      return buildJobRetryExecutor()
          .runInterruptible(
              new Retryable<JobStatistics.CopyStatistics>() {
                @Override
                public JobStatistics.CopyStatistics call() {
                  UUID uuid = UUID.randomUUID();
                  String jobId = String.format("embulk_load_job_%s", uuid);

                  CopyJobConfiguration copyJobConfiguration =
                      CopyJobConfiguration.newBuilder(destinationTable, sourceTable)
                          .setWriteDisposition(writeDisposition)
                          .build();

                  Job job =
                      bigquery.create(
                          JobInfo.newBuilder(copyJobConfiguration)
                              .setJobId(jobIdWithLocation(jobId))
                              .build());
                  return (JobStatistics.CopyStatistics) waitForCopy(job);
                }

                @Override
                public boolean isRetryableException(Exception exception) {
                  return exception instanceof BigqueryBackendException
                      || exception instanceof BigqueryRateLimitExceededException
                      || exception instanceof BigqueryInternalException;
                }

                @Override
                public void onRetry(
                    Exception exception, int retryCount, int retryLimit, int retryWait)
                    throws RetryGiveupException {
                  String message =
                      String.format(
                          "embulk-output-bigquery: Copy job failed. Retrying %d/%d after %d seconds. Message: %s",
                          retryCount, retryLimit, retryWait / 1000, exception.getMessage());
                  if (retryCount % task.getRetries() == 0) {
                    logger.warn(message, exception);
                  } else {
                    logger.warn(message);
                  }
                }

                @Override
                public void onGiveup(Exception firstException, Exception lastException)
                    throws RetryGiveupException {
                  logger.error("embulk-output-bigquery: Give up retrying for Copy job");
                }
              });

    } catch (RetryGiveupException ex) {
      if (ex.getCause() instanceof BigqueryException) {
        throw (BigqueryException) ex.getCause();
      }
      // TODO:
      throw new RuntimeException(ex);
    } catch (InterruptedException ex) {
      throw new BigqueryException("interrupted");
    }
  }

  public JobStatistics.QueryStatistics merge(
      String sourceTable, String targetTable, List<String> mergeKeys, List<String> mergeRule) {
    StringBuilder sb = new StringBuilder();
    sb.append("MERGE ");
    sb.append(quoteIdentifier(destinationProject));
    sb.append(".");
    sb.append(quoteIdentifier(destinationDataset));
    sb.append(".");
    sb.append(quoteIdentifier(targetTable));
    sb.append(" T");
    sb.append(" USING ");
    sb.append(quoteIdentifier(destinationProject));
    sb.append(".");
    sb.append(quoteIdentifier(destinationDataset));
    sb.append(".");
    sb.append(quoteIdentifier(sourceTable));
    sb.append(" S");
    sb.append(" ON ");
    appendMergeKeys(sb, mergeKeys.isEmpty() ? getMergeKeys(targetTable) : mergeKeys);
    sb.append(" WHEN MATCHED THEN");
    sb.append(" UPDATE SET ");
    appendMergeRule(sb, mergeRule, schema);
    sb.append(" WHEN NOT MATCHED THEN");
    sb.append(" INSERT (");
    appendColumns(sb, schema);
    sb.append(") VALUES (");
    appendColumns(sb, schema);
    sb.append(")");
    String query = sb.toString();
    logger.info(String.format("embulk-output-bigquery: Execute query... %s", query));
    return executeQuery(query);
  }

  private List<String> getMergeKeys(String table) {
    String query =
        "SELECT"
            + " KCU.COLUMN_NAME "
            + "FROM "
            + quoteIdentifier(destinationProject)
            + "."
            + quoteIdentifier(destinationDataset)
            + ".INFORMATION_SCHEMA.KEY_COLUMN_USAGE KCU "
            + "JOIN "
            + quoteIdentifier(destinationProject)
            + "."
            + quoteIdentifier(destinationDataset)
            + ".INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC "
            + "ON"
            + " KCU.CONSTRAINT_CATALOG = TC.CONSTRAINT_CATALOG AND"
            + " KCU.CONSTRAINT_SCHEMA = TC.CONSTRAINT_SCHEMA AND"
            + " KCU.CONSTRAINT_NAME = TC.CONSTRAINT_NAME AND"
            + " KCU.TABLE_CATALOG = TC.TABLE_CATALOG AND"
            + " KCU.TABLE_SCHEMA = TC.TABLE_SCHEMA AND"
            + " KCU.TABLE_NAME = TC.TABLE_NAME "
            + "WHERE"
            + " TC.TABLE_NAME = '"
            + table
            + "' AND"
            + " TC.CONSTRAINT_TYPE = 'PRIMARY KEY' "
            + "ORDER BY"
            + " KCU.ORDINAL_POSITION";
    return stream(runQuery(query).iterateAll())
        .flatMap(BigqueryClient::stream)
        .map(FieldValue::getStringValue)
        .collect(Collectors.toList());
  }

  public TableResult runQuery(String query) {
    try {
      return buildJobRetryExecutor()
          .runInterruptible(
              new Retryable<TableResult>() {
                @Override
                public TableResult call() throws Exception {
                  QueryJobConfiguration configuration =
                      QueryJobConfiguration.newBuilder(query).setUseLegacySql(false).build();
                  String job = String.format("embulk_query_job_%s", UUID.randomUUID());
                  return bigquery.query(configuration, jobIdWithLocation(job));
                }

                @Override
                public boolean isRetryableException(Exception exception) {
                  return exception instanceof BigqueryBackendException
                      || exception instanceof BigqueryRateLimitExceededException
                      || exception instanceof BigqueryInternalException;
                }

                @Override
                public void onRetry(
                    Exception exception, int retryCount, int retryLimit, int retryWait) {
                  String message =
                      String.format(
                          "embulk-output-bigquery: Query job failed. Retrying %d/%d after %d seconds. Message: %s",
                          retryCount, retryLimit, retryWait / 1000, exception.getMessage());
                  if (retryCount % task.getRetries() == 0) {
                    logger.warn(message, exception);
                  } else {
                    logger.warn(message);
                  }
                }

                @Override
                public void onGiveup(Exception firstException, Exception lastException) {
                  logger.error("embulk-output-bigquery: Give up retrying for Query job");
                }
              });
    } catch (RetryGiveupException e) {
      if (e.getCause() instanceof BigqueryException) {
        throw (BigqueryException) e.getCause();
      }
      throw new RuntimeException(e);
    } catch (InterruptedException e) {
      throw new BigqueryException("interrupted");
    }
  }

  private static <T> Stream<T> stream(Iterable<T> iterable) {
    return StreamSupport.stream(
        Spliterators.spliteratorUnknownSize(iterable.iterator(), Spliterator.ORDERED), false);
  }

  private static StringBuilder appendMergeKeys(StringBuilder sb, List<String> mergeKeys) {
    if (mergeKeys.isEmpty()) {
      throw new RuntimeException("merge key or primary key is required");
    }
    for (int i = 0; i < mergeKeys.size(); i++) {
      if (i != 0) {
        sb.append(" AND ");
      }
      String mergeKey = quoteIdentifier(mergeKeys.get(i));
      sb.append("T.");
      sb.append(mergeKey);
      sb.append(" = S.");
      sb.append(mergeKey);
    }
    return sb;
  }

  private static StringBuilder appendMergeRule(
      StringBuilder sb, List<String> mergeRule, Schema schema) {
    return mergeRule.isEmpty() ? appendMergeRule(sb, schema) : appendMergeRule(sb, mergeRule);
  }

  private static StringBuilder appendMergeRule(StringBuilder sb, List<String> mergeRule) {
    for (int i = 0; i < mergeRule.size(); i++) {
      if (i != 0) {
        sb.append(", ");
      }
      sb.append(mergeRule.get(i));
    }
    return sb;
  }

  private static StringBuilder appendMergeRule(StringBuilder sb, Schema schema) {
    for (int i = 0; i < schema.getColumnCount(); i++) {
      if (i != 0) {
        sb.append(", ");
      }
      String column = quoteIdentifier(schema.getColumnName(i));
      sb.append("T.");
      sb.append(column);
      sb.append(" = S.");
      sb.append(column);
    }
    return sb;
  }

  private static StringBuilder appendColumns(StringBuilder sb, Schema schema) {
    for (int i = 0; i < schema.getColumnCount(); i++) {
      if (i != 0) {
        sb.append(", ");
      }
      sb.append(quoteIdentifier(schema.getColumnName(i)));
    }
    return sb;
  }

  private static String quoteIdentifier(String identifier) {
    return "`" + identifier + "`";
  }

  public JobStatistics.QueryStatistics executeQuery(String query) {
    try {
      return buildJobRetryExecutor()
          .runInterruptible(
              new Retryable<JobStatistics.QueryStatistics>() {
                @Override
                public JobStatistics.QueryStatistics call() {
                  UUID uuid = UUID.randomUUID();
                  String jobId = String.format("embulk_query_job_%s", uuid);

                  QueryJobConfiguration queryConfig =
                      QueryJobConfiguration.newBuilder(query).setUseLegacySql(false).build();
                  Job job =
                      bigquery.create(
                          JobInfo.newBuilder(queryConfig)
                              .setJobId(jobIdWithLocation(jobId))
                              .build());
                  return (JobStatistics.QueryStatistics) waitForQuery(job);
                }

                @Override
                public boolean isRetryableException(Exception exception) {
                  return exception instanceof BigqueryBackendException
                      || exception instanceof BigqueryRateLimitExceededException
                      || exception instanceof BigqueryInternalException;
                }

                @Override
                public void onRetry(
                    Exception exception, int retryCount, int retryLimit, int retryWait)
                    throws RetryGiveupException {
                  String message =
                      String.format(
                          "embulk-output-bigquery: Query job failed. Retrying %d/%d after %d seconds. Message: %s",
                          retryCount, retryLimit, retryWait / 1000, exception.getMessage());
                  if (retryCount % task.getRetries() == 0) {
                    logger.warn(message, exception);
                  } else {
                    logger.warn(message);
                  }
                }

                @Override
                public void onGiveup(Exception firstException, Exception lastException)
                    throws RetryGiveupException {
                  logger.error("embulk-output-bigquery: Give up retrying for Query job");
                }
              });

    } catch (RetryGiveupException ex) {
      if (ex.getCause() instanceof BigqueryException) {
        throw (BigqueryException) ex.getCause();
      }
      // TODO:
      throw new RuntimeException(ex);
    } catch (InterruptedException ex) {
      throw new BigqueryException("interrupted");
    }
  }

  public boolean deleteTable(String table) {
    return deleteTable(table, destinationDataset);
  }

  private boolean deleteTable(String table, String dataset) {
    return deleteTable(table, dataset, destinationProject);
  }

  private boolean deleteTable(String table, String dataset, String project) {
    String chompedTable = BigqueryUtil.chompPartitionDecorator(table);
    return deleteTableOrPartition(chompedTable, dataset, project);
  }

  public boolean deleteTableOrPartition(String table) {
    return deleteTableOrPartition(table, destinationDataset);
  }

  private boolean deleteTableOrPartition(String table, String dataset) {
    return deleteTableOrPartition(table, dataset, destinationProject);
  }

  //  if `table` with a partition decorator is given, a partition is deleted.
  private boolean deleteTableOrPartition(String table, String dataset, String project) {
    logger.info(
        String.format("embulk-output-bigquery: Delete table... %s:%s.%s", project, dataset, table));
    return bigquery.delete(TableId.of(project, dataset, table));
  }

  private JobStatistics waitForLoad(Job job) throws BigqueryException {
    return new BigqueryJobWaiter(task, this, job).waitFor("Load");
  }

  private JobStatistics waitForCopy(Job job) throws BigqueryException {
    return new BigqueryJobWaiter(task, this, job).waitFor("Copy");
  }

  private JobStatistics waitForQuery(Job job) throws BigqueryException {
    return new BigqueryJobWaiter(task, this, job).waitFor("Query");
  }

  private com.google.cloud.bigquery.Schema buildSchema(
      Schema schema, List<BigqueryColumnOption> columnOptions) {
    // TODO: support schema file

    if (task.getTemplateTable().isPresent()) {
      Table table = getTable(task.getTemplateTable().get());
      // getTable() maps a 404 to null. Named here, not left to a NullPointerException.
      if (table == null) {
        throw new BigqueryException(
            String.format(
                "template table %s:%s.%s is not found",
                destinationProject, destinationDataset, task.getTemplateTable().get()));
      }
      // A response with a schema but no fields in it is read as an empty list, not as null.
      if (table.getDefinition().getSchema() == null
          || table.getDefinition().getSchema().getFields().isEmpty()) {
        throw new BigqueryException(
            String.format(
                "template table %s:%s.%s has no schema",
                destinationProject, destinationDataset, task.getTemplateTable().get()));
      }
      // The template lends its columns, not its access control: as in ruby, its policy tags are
      // left behind. A table gets policy tags only from retain_column_policy_tags.
      return com.google.cloud.bigquery.Schema.of(
          omitPolicyTagsFromFields(table.getDefinition().getSchema().getFields()));
    }

    List<Field> fields = new ArrayList<>();

    for (Column col : schema.getColumns()) {
      Field.Mode fieldMode = Field.Mode.NULLABLE;
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(col.getName(), columnOptions);

      Field.Builder fieldBuilder;
      if (columnOption.isPresent() && columnOption.get().getFields().isPresent()) {
        BigqueryColumnOption colOpt = columnOption.get();
        FieldList subFields = buildSubFields(colOpt.getFields().get());
        String typeName = colOpt.getType().orElse("RECORD");
        if (task.getEnableStandardSQL()) {
          fieldBuilder =
              Field.newBuilder(col.getName(), StandardSQLTypeName.valueOf(typeName), subFields);
        } else {
          fieldBuilder =
              Field.newBuilder(col.getName(), LegacySQLTypeName.valueOf(typeName), subFields);
        }
      } else {
        fieldBuilder = createFieldBuilder(task, col, columnOption);
      }

      if (columnOption.isPresent()) {
        BigqueryColumnOption colOpt = columnOption.get();
        if (!colOpt.getMode().isEmpty()) {
          fieldMode = Field.Mode.valueOf(colOpt.getMode());
        }
        fieldBuilder.setMode(fieldMode);

        // CAUTION: If isNeedUpdateTable() is true, description may be overwritten by
        // updateTableIfNeed().
        if (colOpt.getDescription().isPresent()) {
          fieldBuilder.setDescription(colOpt.getDescription().get());
        }
      }
      Field field = fieldBuilder.build();
      fields.add(field);
    }
    return com.google.cloud.bigquery.Schema.of(fields);
  }

  private Field.Builder createFieldBuilder(
      PluginTask task, Column col, Optional<BigqueryColumnOption> columnOption) {
    StandardSQLTypeName sqlTypeName = getStandardSQLTypeNameByEmbulkType(col.getType());
    LegacySQLTypeName legacySQLTypeName = getLegacySQLTypeNameByEmbulkType(col.getType());

    if (columnOption.isPresent()) {
      BigqueryColumnOption colOpt = columnOption.get();
      if (colOpt.getType().isPresent()) {
        if (task.getEnableStandardSQL()) {
          sqlTypeName = StandardSQLTypeName.valueOf(colOpt.getType().get());
        } else {
          legacySQLTypeName = LegacySQLTypeName.valueOf(colOpt.getType().get());
        }
      }
    }
    if (task.getEnableStandardSQL()) {
      return Field.newBuilder(col.getName(), sqlTypeName);
    } else {
      return Field.newBuilder(col.getName(), legacySQLTypeName);
    }
  }

  private FieldList buildSubFields(List<BigqueryFieldOption> fieldOptions) {
    List<Field> subFields = new ArrayList<>();
    for (BigqueryFieldOption fieldOption : fieldOptions) {
      Field.Builder fb;
      if (fieldOption.getFields().isPresent()) {
        FieldList nestedFields = buildSubFields(fieldOption.getFields().get());
        if (task.getEnableStandardSQL()) {
          fb =
              Field.newBuilder(
                  fieldOption.getName(),
                  StandardSQLTypeName.valueOf(fieldOption.getType()),
                  nestedFields);
        } else {
          fb =
              Field.newBuilder(
                  fieldOption.getName(),
                  LegacySQLTypeName.valueOf(fieldOption.getType()),
                  nestedFields);
        }
      } else {
        if (task.getEnableStandardSQL()) {
          fb =
              Field.newBuilder(
                  fieldOption.getName(), StandardSQLTypeName.valueOf(fieldOption.getType()));
        } else {
          fb =
              Field.newBuilder(
                  fieldOption.getName(), LegacySQLTypeName.valueOf(fieldOption.getType()));
        }
      }
      if (!fieldOption.getMode().isEmpty()) {
        fb.setMode(Field.Mode.valueOf(fieldOption.getMode()));
      }
      if (fieldOption.getDescription().isPresent()) {
        fb.setDescription(fieldOption.getDescription().get());
      }
      subFields.add(fb.build());
    }
    return FieldList.of(subFields);
  }

  private StandardSQLTypeName getStandardSQLTypeNameByEmbulkType(Type type) {
    if (type instanceof BooleanType) {
      return StandardSQLTypeName.BOOL;
    } else if (type instanceof LongType) {
      return StandardSQLTypeName.INT64;
    } else if (type instanceof DoubleType) {
      return StandardSQLTypeName.FLOAT64;
    } else if (type instanceof StringType) {
      return StandardSQLTypeName.STRING;
    } else if (type instanceof TimestampType) {
      return StandardSQLTypeName.TIMESTAMP;
    } else if (type instanceof JsonType) {
      return StandardSQLTypeName.STRING;
    } else {
      throw new RuntimeException("never reach here");
    }
  }

  private LegacySQLTypeName getLegacySQLTypeNameByEmbulkType(Type type) {
    if (type instanceof BooleanType) {
      return LegacySQLTypeName.BOOLEAN;
    } else if (type instanceof LongType) {
      return LegacySQLTypeName.INTEGER;
    } else if (type instanceof DoubleType) {
      return LegacySQLTypeName.FLOAT;
    } else if (type instanceof StringType) {
      return LegacySQLTypeName.STRING;
    } else if (type instanceof TimestampType) {
      return LegacySQLTypeName.TIMESTAMP;
    } else if (type instanceof JsonType) {
      return LegacySQLTypeName.STRING;
    } else {
      throw new RuntimeException("never reach here");
    }
  }
}
