package org.embulk.output.bigquery_java.config;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Optional;
import java.util.UUID;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.util.config.ConfigMapperFactory;
import org.embulk.util.timestamp.TimestampFormatter;

public class BigqueryTaskBuilder {
  private static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  private static final String uniqueName = UUID.randomUUID().toString().replace("-", "_");

  public static PluginTask build(PluginTask task) {
    // Sample the clock once so table and old_table share the same timestamp, as in ruby. It is
    // the run's start for the time converters of every task too, see PluginTask.getStartedAt().
    Instant now = Instant.now();
    task.setStartedAt(now.toEpochMilli());
    ZoneId zone = ZoneId.systemDefault();
    task.setTable(expandStrftime(task.getTable(), zone, now));
    // old_table is only consumed by replace_backup, which isn't supported yet, but expand it here
    // too to match ruby, so it's ready once replace_backup is added.
    if (task.getOldTable().isPresent()) {
      task.setOldTable(Optional.of(expandStrftime(task.getOldTable().get(), zone, now)));
    }
    setPathPrefix(task);
    setFileExt(task);
    setTimePartitioning(task);
    setTempTable(task);
    setAbortOnError(task);
    return task;
  }

  public static String expandStrftime(String pattern, ZoneId zoneId, Instant instant) {
    return TimestampFormatter.builder(pattern, true)
        .setDefaultZoneId(zoneId)
        .build()
        .format(instant);
  }

  protected static void setPathPrefix(PluginTask task) {
    if (!task.getPathPrefix().isPresent()) {
      try {
        File tmpFile = File.createTempFile("embulk_output_bigquery_java", "");
        task.setPathPrefix(Optional.of(tmpFile.getPath()));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  protected static void setFileExt(PluginTask task) {
    if (!task.getFileExt().isPresent()) {
      if (task.getSourceFormat().equals("CSV")) {
        task.setFileExt(Optional.of(".csv"));
      } else {
        task.setFileExt(Optional.of(".jsonl"));
      }
    }

    if (task.getCompression().equals("GZIP")) {
      String fileExt = task.getFileExt().get() + ".gz";
      task.setFileExt(Optional.of(fileExt));
    }
  }

  // As ruby's configure: a partition decorator on `table` makes DAY partitioning the default of
  // the whole task, so every table the run creates gets it, a `temp_table` named without the
  // decorator included.
  protected static void setTimePartitioning(PluginTask task) {
    if (!task.getTimePartitioning().isPresent()
        && BigqueryUtil.hasPartitionDecorator(task.getTable())) {
      task.setTimePartitioning(
          Optional.of(
              CONFIG_MAPPER_FACTORY
                  .createConfigMapper()
                  .map(
                      CONFIG_MAPPER_FACTORY.newConfigSource().set("type", "DAY"),
                      BigqueryTimePartitioning.class)));
    }
  }

  protected static void setTempTable(PluginTask task) {
    if (Mode.usesTempTable(task.getMode())) {
      String tempTable =
          task.getTempTable().orElse(String.format("LOAD_TEMP_%s_%s", uniqueName, task.getTable()));
      task.setTempTable(Optional.of(tempTable));
    } else {
      // append_direct and delete_in_advance load straight into the destination table. Mirror ruby,
      // which sets temp_table to nil for every other mode, so a configured temp_table can't reroute
      // the load through a temp table and a WRITE_TRUNCATE copy.
      task.setTempTable(Optional.empty());
    }
  }

  protected static void setAbortOnError(PluginTask task) {
    if (!task.getAbortOnError().isPresent()) {
      task.setAbortOnError(Optional.of(task.getMaxBadRecords() == 0));
    }
  }
}
