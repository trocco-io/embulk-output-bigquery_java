package org.embulk.output.bigquery_java;

import java.time.Instant;
import java.util.Collections;
import org.embulk.config.TaskReport;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.visitor.BigqueryColumnVisitor;
import org.embulk.output.bigquery_java.visitor.JsonColumnVisitor;
import org.embulk.spi.Page;
import org.embulk.spi.PageReader;
import org.embulk.spi.Schema;
import org.embulk.spi.TransactionalPageOutput;
import org.embulk.util.config.ConfigMapperFactory;

public class BigqueryPageOutput implements TransactionalPageOutput {
  private static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();
  private PageReader pageReader;
  private final Schema schema;
  private PluginTask task;
  // The time parsers of this task, one per timestamp_format and timezone, made as ruby makes
  // its converters: once rather than for each value (ValueConverterFactory's initialize). The
  // offset of a named time zone is read at the run's start, set in the transaction
  // (PluginTask.getStartedAt), so that every record of every task is stamped with the same one.
  private final RubyCompatibleTimeParserFactory timeParserFactory;

  @SuppressWarnings("deprecation") // The use of new PageReader(schema)
  public BigqueryPageOutput(PluginTask task, Schema schema) {
    this.task = task;
    this.schema = schema;
    this.pageReader = new PageReader(schema);
    this.timeParserFactory =
        new RubyCompatibleTimeParserFactory(
            Instant.ofEpochMilli(task.getStartedAt()),
            task.getDefaultTimezone(),
            task.getDefaultTimestampFormat());
  }

  @Override
  public void add(Page page) {
    pageReader.setPage(page);
    BigqueryThreadLocalFileWriter.setFileWriter(this.task);
    while (pageReader.nextRecord()) {
      BigqueryColumnVisitor visitor =
          new JsonColumnVisitor(
              pageReader,
              this.task.getColumnOptions().orElse(Collections.emptyList()),
              this.timeParserFactory);
      pageReader.getSchema().getColumns().forEach(col -> col.visit(visitor));
      BigqueryThreadLocalFileWriter.write(visitor.getByteArray());
    }
  }

  @Override
  public void finish() {
    close();
  }

  @Override
  public void close() {
    if (pageReader != null) {
      pageReader.close();
      pageReader = null;
    }
  }

  @Override
  public void abort() {}

  @Override
  public TaskReport commit() {
    return CONFIG_MAPPER_FACTORY.newTaskReport();
  }
}
