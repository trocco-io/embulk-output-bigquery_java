package org.embulk.output.bigquery_java;

import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics;
import com.google.cloud.bigquery.Table;
import java.io.File;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.embulk.config.ConfigDiff;
import org.embulk.config.ConfigSource;
import org.embulk.config.TaskReport;
import org.embulk.config.TaskSource;
import org.embulk.output.bigquery_java.config.BigqueryConfigValidator;
import org.embulk.output.bigquery_java.config.BigqueryTaskBuilder;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.exception.BigqueryException;
import org.embulk.spi.OutputPlugin;
import org.embulk.spi.Schema;
import org.embulk.spi.TransactionalPageOutput;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.embulk.util.config.TaskMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigqueryJavaOutputPlugin implements OutputPlugin {
  private final Logger logger = LoggerFactory.getLogger(BigqueryJavaOutputPlugin.class);
  private List<Path> paths;
  private final ConcurrentHashMap<Long, BigqueryFileWriter> writers = BigqueryUtil.getFileWriters();

  private static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  @SuppressWarnings("deprecation") // The use of PluginTask.dump
  @Override
  public ConfigDiff transaction(
      ConfigSource config, Schema schema, int taskCount, OutputPlugin.Control control) {
    final ConfigMapper configMapper = CONFIG_MAPPER_FACTORY.createConfigMapper();
    final PluginTask task = configMapper.map(config, PluginTask.class);
    BigqueryConfigValidator.normalize(task);
    BigqueryConfigValidator.validate(task, schema);
    BigqueryTaskBuilder.build(task);
    BigqueryClient client = new BigqueryClient(task, schema);
    // Before autoCreate(), as ruby reads it when it makes its client: autoCreate() creates the
    // destination table when there is none, and what is wanted here is the table as it was
    // before this run. Nothing has been created yet, so a failure here leaves nothing behind.
    client.storeCachedSrcFieldsIfNeed();
    autoCreate(task, client);

    // The exception that is ending the run, if any: the cleanup below attaches its own failures
    // to it rather than replacing it. Without this, a temp table that can't be deleted is all
    // the user is told about a run that failed on, say, a row count that doesn't match.
    Throwable failure = null;
    try {
      control.run(task.dump());
      this.writers.values().forEach(BigqueryFileWriter::close);
      logger.info("embulk-output-bigquery: finish to create intermediate files");

      paths = BigqueryUtil.getIntermediateFiles(this.writers.values());
      List<JobStatistics.LoadStatistics> statistics = new ArrayList<>();
      if (paths.isEmpty()) {
        // As ruby: nothing is loaded, and the run goes on as usual with no load statistics. The
        // report then says 0 rows, the (empty) temp table is still copied or merged into the
        // destination, so replace truncates it as ruby does, and updateTableIfNeed() still runs.
        // The destination is there in every mode: autoCreate() has made sure of it, as ruby's
        // auto_create does.
        logger.info("embulk-output-bigquery: Nothing for transfer");
      } else {
        logger.debug(
            "embulk-output-bigquery: LOAD IN PARALLEL {}",
            paths.stream().map(Path::toString).collect(Collectors.joining("\n")));

        // transfer data to BQ from files
        ExecutorService executor = Executors.newFixedThreadPool(paths.size());
        List<Future<JobStatistics>> jobStatisticFutures = new ArrayList<>();

        try {
          for (Path path : paths) {
            Future<JobStatistics> jobStatisticsFuture =
                executor.submit(new BigqueryJobRunner(task, schema, path));
            jobStatisticFutures.add(jobStatisticsFuture);
          }

          for (Future<JobStatistics> jobStatisticFuture : jobStatisticFutures) {
            JobStatistics.LoadStatistics loadStatistics;
            try {
              loadStatistics = (JobStatistics.LoadStatistics) jobStatisticFuture.get();
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
            // Null is a load skipped for a missing file (see BigqueryClient#load()): no rows to
            // report, as ruby counts its nil response as 0.
            if (loadStatistics != null) {
              statistics.add(loadStatistics);
            }
          }
        } finally {
          // Every load has ended by here unless one of them failed. Left alone, the worker
          // threads would stay for the life of the JVM, and each one keeps the Exec session it
          // was started in (a thread inherits it), page buffer pool included.
          executor.shutdownNow();
        }
      }
      BigqueryTransactionReport report =
          getTransactionReport(task, client, statistics, this.writers.values());
      // As ruby: the one place the row counts are told when the run doesn't abort on them.
      logger.info("embulk-output-bigquery: transaction_report: {}", report);
      if (task.getAbortOnError().get() && !task.getIsSkipJobResultCheck()) {
        if (report.getNumInputRows().compareTo(report.getNumOutputRows()) != 0) {
          String msg =
              String.format(
                  "ABORT: `num_input_rows (%d)` and `num_output_rows (%d)` does not match",
                  report.getNumInputRows(), report.getNumOutputRows());
          throw new RuntimeException(msg);
        }
      }

      if (task.getMode().equals("append") && task.getBeforeLoad().isPresent()) {
        if (paths.isEmpty()) {
          // Not run on an empty input, as before the run went on past "Nothing for transfer":
          // a before_load that clears what the input is about to replace would otherwise leave
          // the destination cleared with nothing appended. (ruby has no before_load.)
          logger.info("embulk-output-bigquery: before_load is skipped, nothing to load");
        } else {
          logger.info("embulk-output-bigquery: before_load will be executed");
          logger.info("embulk-output-bigquery: {}", task.getBeforeLoad().get());
          client.executeQuery(task.getBeforeLoad().get());
        }
      }

      if (task.getMode().equals("replace_backup")) {
        if (task.getOldTable().isPresent()) {
          client.copy(
              task.getTable(),
              task.getOldTable().get(),
              task.getOldDataset().orElse(client.destinationDataset),
              JobInfo.WriteDisposition.WRITE_TRUNCATE);
        }
      }
      if (task.getTempTable().isPresent()
          && task.getMode().equals("replace")
          && task.getRetainColumnPolicyTags()) {
        // Policy tag permission check on temp table before copying to destination table: if
        // the caller can't actually apply these policy tags, fail here so the destination
        // table is left unchanged rather than overwritten first (see
        // BigqueryClient#updateTableIfNeed).
        try {
          logger.info("embulk-output-bigquery: checking policy tag permissions on temp table");
          client.updateTableIfNeed(task.getTempTable().get());
          // Some roles (e.g. Policy Tag Admin) can apply policy tags but not read policy-tagged
          // data, which would make the copy below fail. Clear the tags now that the permission
          // check above passed; the final updateTableIfNeed() call re-applies them to the
          // destination table.
          logger.info("embulk-output-bigquery: clearing policy tags from temp table before copy");
          client.clearPolicyTags(task.getTempTable().get());
        } catch (RuntimeException e) {
          // The underlying message names only the temp table; say which step this was and that
          // the destination table has not been replaced. The cause need not be a permission.
          throw new BigqueryException(
              String.format(
                  "failed to apply and clear the policy tags on the temp table before the copy,"
                      + " so the table %s is left as it was: %s",
                  // An exception without a message (a NullPointerException, say) by its name.
                  task.getTable(), e.getMessage() != null ? e.getMessage() : e.toString()),
              e);
        }
      }

      if (task.getTempTable().isPresent()) {
        if (task.getMode().equals("merge")) {
          client.merge(
              task.getTempTable().get(),
              task.getTable(),
              task.getMergeKeys().orElse(Collections.emptyList()),
              task.getMergeRule().orElse(Collections.emptyList()));
        } else if (task.getMode().equals("append")) {
          client.copy(
              task.getTempTable().get(), task.getTable(), JobInfo.WriteDisposition.WRITE_APPEND);
        } else {
          client.copy(
              task.getTempTable().get(), task.getTable(), JobInfo.WriteDisposition.WRITE_TRUNCATE);
        }
      }

      client.updateTableIfNeed();
    } catch (RuntimeException | Error e) {
      failure = e;
      throw e;
    } finally {
      // control.run() may have thrown before the writers were closed above (a record that can't
      // be converted, say): close them here too (a no-op the second time) and apply
      // delete_from_local_when_job_end to their files as after a normal run.
      // ruby (verified): its ensure only sees the paths of a run that got past the data phase,
      // so such a half-written file is left behind, open. It is never loaded again (see above),
      // but it stays on disk until someone removes it. This goes one step further on purpose.
      // Nested so that each of the three steps runs even if the one before it throws.
      try {
        Throwable closeFailure = closeWriters();
        if (closeFailure != null) {
          report(closeFailure, failure);
        }
      } finally {
        try {
          if (task.getTempTable().isPresent()) {
            client.deleteTable(task.getTempTable().get());
          }
        } catch (RuntimeException | Error e) {
          report(e, failure);
        } finally {
          // Still null when control.run() threw before paths was set above: pick up the files
          // the writers had opened by then, so they get the same delete-or-keep treatment.
          if (paths == null) {
            paths = BigqueryUtil.getIntermediateFiles(this.writers.values());
          }
          if (task.getDeleteFromLocalWhenJobEnd()) {
            paths.forEach(p -> p.toFile().delete());
          } else {
            paths.forEach(
                p -> {
                  File intermediateFile = new File(p.toString());
                  if (intermediateFile.exists()) {
                    logger.info("embulk-output-bigquery: keep {}", p.toString());
                  }
                });
          }
        }
      }
    }

    return CONFIG_MAPPER_FACTORY.newConfigDiff();
  }

  // What a cleanup step ran into. Never in place of the failure that is already ending the run:
  // that one is why the run failed, and for a row count that doesn't match it is also the only
  // place it is ever said. Logged either way, since whether a suppressed exception is shown at
  // all is up to the runner, and a temp table left behind is billed until someone drops it.
  private void report(Throwable cleanupFailure, Throwable failure) {
    if (failure == null) {
      if (cleanupFailure instanceof Error) {
        throw (Error) cleanupFailure;
      }
      throw (RuntimeException) cleanupFailure;
    }
    logger.warn(
        "embulk-output-bigquery: cleaning up after a failed run ran into this", cleanupFailure);
    // addSuppressed refuses an exception as its own suppressor, and the JVM hands out shared
    // instances for some implicitly thrown ones.
    if (cleanupFailure != failure) {
      failure.addSuppressed(cleanupFailure);
    }
  }

  // The cleanup's close of the writers: one that throws must not leave the writers after it
  // open, since their files are deleted right after. Returns the first failure, for report() to
  // place, or null. The data phase's own close, before this one, does let a failure end the run.
  private Throwable closeWriters() {
    Throwable first = null;
    for (BigqueryFileWriter writer : this.writers.values()) {
      try {
        writer.close();
      } catch (RuntimeException | Error e) {
        logger.warn("embulk-output-bigquery: failed to close {}", writer.getPath(), e);
        if (first == null) {
          first = e;
        }
      }
    }
    return first;
  }

  @Override
  public ConfigDiff resume(
      TaskSource taskSource, Schema schema, int taskCount, OutputPlugin.Control control) {
    throw new UnsupportedOperationException(
        "bigquery_java output plugin does not support resuming");
  }

  @Override
  public void cleanup(
      TaskSource taskSource, Schema schema, int taskCount, List<TaskReport> successTaskReports) {}

  @Override
  public TransactionalPageOutput open(TaskSource taskSource, Schema schema, int taskIndex) {
    final TaskMapper taskMapper = CONFIG_MAPPER_FACTORY.createTaskMapper();
    PluginTask task = taskMapper.map(taskSource, PluginTask.class);
    return new BigqueryPageOutput(task, schema);
  }

  protected void autoCreate(PluginTask task, BigqueryClient client) {

    if (client.getDataset() == null) {
      if (task.getAutoCreateDataset()) {
        client.createDataset();
      } else {
        throw new BigqueryException(
            String.format("dataset %s is not found", client.destinationDataset));
      }
    }

    if (task.getMode().equals("replace_backup")
        && task.getOldDataset().isPresent()
        && !task.getOldDataset().get().equals(client.destinationDataset)) {
      if (client.getDataset(task.getOldDataset().get()) == null) {
        if (task.getAutoCreateDataset()) {
          client.createDataset(task.getOldDataset().get());
        } else {
          throw new BigqueryException(
              String.format("dataset %s is not found", task.getOldDataset().get()));
        }
      }
    }

    switch (task.getMode()) {
      case "delete_in_advance":
        client.deleteTableOrPartition(task.getTable());
        client.createTableIfNotExist(task.getTable());
        break;
      case "replace":
        client.createTableIfNotExist(task.getTempTable().get());
        // needs for when task['table'] is a partition
        client.createTableIfNotExist(task.getTable());
        break;
      case "append":
        client.createTableIfNotExist(task.getTempTable().get());
        // needs for when task['table'] is a partition
        client.createTableIfNotExist(task.getTable());
        break;
      case "merge":
        client.createTableIfNotExist(task.getTempTable().get());
        // needs for when task['table'] is a partition
        client.createTableIfNotExist(task.getTable());
        break;
      case "replace_backup":
        // Unreachable until Mode marks replace_backup supported: validateMode() rejects it.
        client.createTableIfNotExist(task.getTemplateTable().get());
        client.createTableIfNotExist(task.getTable());
        // needs for when a partition
        client.createTableIfNotExist(task.getOldTable().get(), task.getOldDataset().get());
        break;
      case "append_direct":
        if (task.getAutoCreateTable()) {
          client.createTableIfNotExist(task.getTable());
        } else {
          Table table = client.getTable(task.getTable());
          if (table == null) {
            throw new BigqueryException(
                String.format(
                    "%s:%s.%s not found, create table or enable auto_create_table",
                    client.destinationProject, client.destinationDataset, task.getTable()));
          }
        }
        break;
      default:
        // never reach here
        throw new RuntimeException(String.format("mode %s is not supported", task.getMode()));
    }
  }

  protected BigqueryTransactionReport getTransactionReport(
      PluginTask task,
      BigqueryClient client,
      List<JobStatistics.LoadStatistics> statistics,
      Collection<BigqueryFileWriter> writers) {
    long inputRows = writers.stream().map(BigqueryFileWriter::getCount).reduce(0L, Long::sum);
    if (task.getIsSkipJobResultCheck()) {
      return new BigqueryTransactionReport(BigInteger.valueOf(inputRows));
    }

    // A job without an output row count counts as 0 rows (ruby: output_rows.to_i).
    long responseRows =
        statistics.stream()
            .mapToLong(s -> s.getOutputRows() == null ? 0L : s.getOutputRows())
            .sum();
    BigInteger outputRows;
    if (task.getTempTable().isPresent()) {
      Table tempTable = client.getTableOrPartition(task.getTempTable().get());
      if (tempTable == null) {
        // As ruby's get_table_or_partition, which raises NotFoundError on a 404.
        throw new BigqueryException(
            String.format(
                "Table %s:%s.%s is not found",
                client.destinationProject, client.destinationDataset, task.getTempTable().get()));
      }
      // Null when the table carries no row count (ruby: num_rows.to_i).
      BigInteger numRows = tempTable.getNumRows();
      outputRows = numRows == null ? BigInteger.ZERO : numRows;
    } else {
      outputRows = BigInteger.valueOf(responseRows);
    }
    BigInteger rejectedRows = BigInteger.valueOf(inputRows).subtract(outputRows);

    return new BigqueryTransactionReport(
        BigInteger.valueOf(inputRows), BigInteger.valueOf(responseRows), outputRows, rejectedRows);
  }
}
