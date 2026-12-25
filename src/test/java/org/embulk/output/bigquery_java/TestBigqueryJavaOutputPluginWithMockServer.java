package org.embulk.output.bigquery_java;

import static org.embulk.output.bigquery_java.util.AssertUtil.assertMatches;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertDeleteTable;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertFieldDescriptionAndPolicyTag;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertGetDataset;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertGetJobStatus;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertGetTable;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertLoadAttempt;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertPatchTable;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertPostJobs;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.assertPostTables;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.createCopyJobResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.createQueryJobResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.datasetResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.deleteResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.errorResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.firstSchemaField;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.firstSourceTableId;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.jobConfig;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.loadAttemptResponses;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.loadTestHostConfig;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.requestBodyJson;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableIdOf;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableResponseWithNullableC0;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableResponseWithNumRows;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableResponseWithOldDescriptionAndPolicyTag;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.tableResponseWithSchemaFields;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.uploadedLines;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.waitForCopyJobResponse;
import static org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.waitForQueryJobResponse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.RecordedRequest;
import org.embulk.config.ConfigSource;
import org.embulk.exec.PartialExecutionException;
import org.embulk.input.file.LocalFileInputPlugin;
import org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil;
import org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.LoadAttempt;
import org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.MockResponses;
import org.embulk.output.bigquery_java.util.BigqueryMockWebServerTestUtil.RequestCursor;
import org.embulk.parser.csv.CsvParserPlugin;
import org.embulk.spi.FileInputPlugin;
import org.embulk.spi.OutputPlugin;
import org.embulk.spi.ParserPlugin;
import org.embulk.test.TestingEmbulk;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

// MockWebServer-based tests: run the plugin end-to-end against a mocked BigQuery API, one mode at
// a time.
public class TestBigqueryJavaOutputPluginWithMockServer {
  private static final List<String> SINGLE_INPUT_LINES = Arrays.asList("c0:string", "hello");

  @Rule
  public TestingEmbulk embulk =
      TestingEmbulk.builder()
          .registerPlugin(OutputPlugin.class, "bigquery_java", BigqueryJavaOutputPlugin.class)
          .registerPlugin(FileInputPlugin.class, "file", LocalFileInputPlugin.class)
          .registerPlugin(ParserPlugin.class, "csv", CsvParserPlugin.class)
          .build();

  // Test-only cleanup: BigqueryUtil.FileWriterHolder is a static, JVM-wide map keyed by thread
  // id, and BigqueryJavaOutputPlugin#transaction() never removes its entries. A real embulk run
  // is a fresh JVM per invocation, so this never accumulates in production; but JUnit reuses the
  // same JVM (and often the same threads) across test methods, so stale writers from a previous
  // test would otherwise inflate getTransactionReport()'s num_input_rows here.
  @Before
  public void clearFileWriters() {
    BigqueryUtil.getFileWriters().clear();
  }

  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  // Runs the plugin against a MockWebServer, from test_host.yml customized by `customizeConfig`,
  // and returns a cursor over the requests it recorded, in order.
  private RequestCursor runWithMockServer(
      Function<ConfigSource, ConfigSource> customizeConfig, MockResponse... responses)
      throws Exception {
    return BigqueryMockWebServerTestUtil.runWithMockServer(
        embulk,
        testFolder,
        loadTestHostConfig(embulk, customizeConfig),
        SINGLE_INPUT_LINES,
        responses);
  }

  // Like runWithMockServer() above, but for a run expected to fail.
  private RequestCursor runWithMockServerExpectingFailure(
      Function<ConfigSource, ConfigSource> customizeConfig,
      Class<? extends Exception> expectedFailureType,
      String errorMessagePattern,
      MockResponse... responses)
      throws Exception {
    return BigqueryMockWebServerTestUtil.runWithMockServerExpectingFailure(
        embulk,
        testFolder,
        loadTestHostConfig(embulk, customizeConfig),
        SINGLE_INPUT_LINES,
        expectedFailureType,
        errorMessagePattern,
        responses);
  }

  @Test
  public void testRunAppendDirectMode() throws Exception {
    assertAppendDirectRun(c -> c);
  }

  // The pool that runs the loads is shut down with the run: its worker threads would otherwise
  // stay for the life of the JVM, each keeping the run's Exec session and its page buffer pool.
  @Test
  public void testRunLeavesNoLoadThreadBehind() throws Exception {
    Set<Thread> before = Thread.getAllStackTraces().keySet();
    assertAppendDirectRun(c -> c);

    // The threads end shortly after the shutdown, not within it.
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    List<String> left;
    do {
      left =
          Thread.getAllStackTraces().keySet().stream()
              .filter(t -> !before.contains(t) && t.isAlive())
              .map(Thread::getName)
              .filter(name -> name.matches("pool-\\d+-thread-\\d+"))
              .collect(Collectors.toList());
      if (left.isEmpty()) {
        return;
      }
      Thread.sleep(50);
    } while (System.nanoTime() < deadline);
    fail("load threads left behind: " + left);
  }

  @Test
  public void testRunAppendDirectModeIgnoresConfiguredTempTable() throws Exception {
    // A configured temp_table must not reroute append_direct through a temp table and a
    // WRITE_TRUNCATE copy; ruby sets temp_table to nil for this mode.
    assertAppendDirectRun(c -> c.set("temp_table", "configured_temp"));
  }

  @Test
  public void testRunNamesATemplateTableThatIsNotFound() throws Exception {
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "append_direct").set("template_table", "template"),
            RuntimeException.class,
            "(?s).*template table project:dataset\\.template is not found.*",
            datasetResponse(),
            errorResponse(404, "Not found: Table project:dataset.template", "notFound"))) {
      assertGetDataset(requests.next());
      assertGetTable(requests.next(), "template");
    }
  }

  @Test
  public void testRunNamesATemplateTableThatHasNoSchema() throws Exception {
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "append_direct").set("template_table", "template"),
            RuntimeException.class,
            "(?s).*template table project:dataset\\.template has no schema.*",
            datasetResponse(),
            tableResponse())) {
      assertGetDataset(requests.next());
      assertGetTable(requests.next(), "template");
    }
  }

  @Test
  public void testRunNamesATemplateTableWhoseSchemaHasNoFields() throws Exception {
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "append_direct").set("template_table", "template"),
            RuntimeException.class,
            "(?s).*template table project:dataset\\.template has no schema.*",
            datasetResponse(),
            tableResponseWithSchemaFields("[]"))) {
      assertGetDataset(requests.next());
      assertGetTable(requests.next(), "template");
    }
  }

  @Test
  public void testRunCreatesATableFromATemplateWithoutItsPolicyTags() throws Exception {
    // template_table lends its columns and their descriptions; like ruby, not its policy tags.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "append_direct").set("template_table", "template"),
            MockResponses.of(
                    datasetResponse(),
                    tableResponseWithOldDescriptionAndPolicyTag(), // the template, to create from
                    tableResponse(),
                    tableResponseWithOldDescriptionAndPolicyTag()) // the template, for the load
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      assertGetTable(requests.next(), "template");

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      JSONObject createdField = firstSchemaField(requestBodyJson(createTable));
      assertEquals("old-description", createdField.getString("description"));
      assertFalse(createdField.has("policyTags"));

      assertGetTable(requests.next(), "template");

      LoadAttempt load = assertLoadAttempt(requests, "testjob");
      JSONObject loadField =
          jobConfig(load.openUpload, "load")
              .getJSONObject("schema")
              .getJSONArray("fields")
              .getJSONObject(0);
      assertEquals("old-description", loadField.getString("description"));
      assertFalse(loadField.has("policyTags"));

      assertGetTable(requests.next(), "table");
    }
  }

  // append_direct has no temp table: autoCreate() creates the destination table directly, load
  // uploads straight into it, and there is no copy/merge step or temp table to delete afterward.
  private void assertAppendDirectRun(Function<ConfigSource, ConfigSource> customizeConfig)
      throws Exception {
    try (RequestCursor requests =
        runWithMockServer(
            c -> customizeConfig.apply(c.set("mode", "append_direct")),
            MockResponses.of(datasetResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      LoadAttempt load = assertLoadAttempt(requests, "testjob");
      JSONObject loadConfig = jobConfig(load.openUpload, "load");
      assertEquals("table", tableIdOf(loadConfig, "destinationTable"));
      assertEquals("WRITE_APPEND", loadConfig.getString("writeDisposition"));
      // The uploaded bytes are the intermediate file itself: the input row as JSONL.
      assertEquals(
          Collections.singletonList("{\"c0\":\"hello\"}"), uploadedLines(load.uploadFile, true));

      assertGetTable(requests.next(), "table");
    }
  }

  // An intermediate file that is gone by the time it is loaded (another process cleaning up
  // under path_prefix, say) used to end in a NullPointerException from getTransactionReport().
  // Now, as in ruby (see BigqueryClient#load()), its rows are missing from num_output_rows and
  // abort_on_error fails the run on the mismatch. Only the file that is still there is uploaded;
  // the gone one makes no request.
  @Test
  public void testRunReportsAnIntermediateFileThatIsGoneAsRejectedRows() throws Exception {
    try (RequestCursor requests =
        runWithAnIntermediateFileGone(
            () ->
                runWithMockServerExpectingFailure(
                    c -> c.set("mode", "append_direct"),
                    RuntimeException.class,
                    "(?s).*ABORT: `num_input_rows \\(2\\)` and `num_output_rows \\(1\\)` does not match.*",
                    MockResponses.of(datasetResponse(), tableResponse())
                        .add(loadAttemptResponses("testjob", null))
                        .toArray()))) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next());
      LoadAttempt load = assertLoadAttempt(requests, "testjob");
      assertEquals(
          Collections.singletonList("{\"c0\":\"hello\"}"), uploadedLines(load.uploadFile, true));
    }
  }

  // A temp table whose metadata carries no row count counts as 0 output rows, as in ruby
  // (num_rows.to_i), so the run aborts on the mismatch rather than on a NullPointerException.
  @Test
  public void testRunCountsATempTableWithoutARowCountAsNoOutputRows() throws Exception {
    // GET dataset, POST temp table, load into it, GET temp table (no numRows) -> abort; the temp
    // table is still deleted on the way out.
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "append"),
            RuntimeException.class,
            "(?s).*ABORT: `num_input_rows \\(1\\)` and `num_output_rows \\(0\\)` does not match.*",
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse(), deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());
      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front
      assertLoadAttempt(requests, "testjob");
      assertGetTable(requests.next(), tempTableId); // getTransactionReport()
      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  // A temp table gone by the time its row count is read (expired, or removed by another process)
  // fails the run naming the table, as ruby's NotFoundError does, rather than with a
  // NullPointerException; the temp table delete on the way out is still attempted.
  @Test
  public void testRunFailsNamingTheTempTableWhenItIsGone() throws Exception {
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "append"),
            RuntimeException.class,
            "(?s).*BigqueryException: Table project:dataset\\.\\S+ is not found.*",
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(errorResponse(404, "Not found: Table", "notFound"), deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());
      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front
      assertLoadAttempt(requests, "testjob");
      assertGetTable(requests.next(), tempTableId); // getTransactionReport()
      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  // With abort_on_error off (max_bad_records > 0 here), the run goes on without the rows of the
  // gone file, as in ruby: the file still there is uploaded, the gone one makes no request, and
  // the run completes as any append_direct run does.
  @Test
  public void testRunGoesOnWithoutAnIntermediateFileThatIsGoneWhenNotAbortingOnError()
      throws Exception {
    try (RequestCursor requests =
        runWithAnIntermediateFileGone(
            () ->
                runWithMockServer(
                    c -> c.set("mode", "append_direct").set("max_bad_records", 1),
                    MockResponses.of(datasetResponse(), tableResponse())
                        .add(loadAttemptResponses("testjob", null))
                        .add(tableResponse())
                        .toArray()))) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next());
      LoadAttempt load = assertLoadAttempt(requests, "testjob");
      assertEquals(
          Collections.singletonList("{\"c0\":\"hello\"}"), uploadedLines(load.uploadFile, true));
      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  // Runs `run` with a writer registered as if a thread of this run had written one row to a file
  // that has since been removed. The JVM-wide map is cleared before every test (see
  // clearFileWriters()), so the writer can't break a later test that calls transaction().
  private RequestCursor runWithAnIntermediateFileGone(Callable<RequestCursor> run)
      throws Exception {
    File goneFile = testFolder.newFile("gone.json");
    BigqueryFileWriter goneWriter = new BigqueryFileWriter();
    goneWriter.setCompression("NONE");
    goneWriter.open(goneFile.getPath());
    goneWriter.write("{\"c0\":\"gone\"}\n".getBytes(StandardCharsets.UTF_8));
    goneWriter.close();
    assertTrue(goneFile.delete());
    BigqueryUtil.getFileWriters().put(-1L, goneWriter);
    return run.call();
  }

  @Test
  public void testRunAppendDirectModeWithoutCompression() throws Exception {
    // Same run as above with compression: NONE: the intermediate file, and so the uploaded body,
    // is the plain JSONL.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "append_direct").set("compression", "NONE"),
            MockResponses.of(datasetResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next());

      LoadAttempt load = assertLoadAttempt(requests, "testjob");
      assertEquals(
          Collections.singletonList("{\"c0\":\"hello\"}"), uploadedLines(load.uploadFile, false));

      assertGetTable(requests.next(), "table");
    }
  }

  // Only the files this run wrote are loaded, like ruby: a file left behind by an earlier run with
  // the same path_prefix (its name matches path_prefix*file_ext) is neither loaded nor deleted.
  @Test
  public void testRunIgnoresStaleIntermediateFilesWithTheSamePrefix() throws Exception {
    File intermediateDir = testFolder.newFolder();
    File stale = new File(intermediateDir, "bq_.1.1.jsonl.gz");
    assertTrue(stale.createNewFile());

    try (RequestCursor requests =
        runWithMockServer(
            c ->
                c.set("mode", "append_direct")
                    .set("path_prefix", new File(intermediateDir, "bq_").getPath()),
            MockResponses.of(datasetResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next());
      assertLoadAttempt(requests, "testjob"); // one load: this run's file only
      assertGetTable(requests.next(), "table");
    }

    // This run's own file was deleted (delete_from_local_when_job_end); the stale one is untouched.
    assertEquals(Collections.singletonList(stale.getName()), Arrays.asList(intermediateDir.list()));
  }

  @Test
  public void testRunFailsImmediatelyOnRecordConversionError() throws Exception {
    File intermediateDir = runFailingOnRecordConversion(true);

    // The run died inside control.run(), before the intermediate files are normally closed and
    // deleted; they must not be left behind, or a later run with the same path_prefix would load
    // the half-written file.
    assertEquals(Collections.emptyList(), Arrays.asList(intermediateDir.list()));
  }

  @Test
  public void testRunFailsImmediatelyOnRecordConversionErrorKeepingTheFile() throws Exception {
    File intermediateDir = runFailingOnRecordConversion(false);

    // With delete_from_local_when_job_end off the file is kept, as after a normal run; this also
    // shows the test above had a file to delete.
    assertEquals(1, intermediateDir.list().length);
    assertMatches(intermediateDir.list()[0], "bq_\\.\\d+\\.\\d+\\.jsonl\\.gz");
  }

  // An Error while closing a writer during the cleanup must not become what the run reports
  // either: the record that could not be converted is why the run failed, and the only place it
  // is ever said. The temp table delete right after is already careful about this.
  @Test
  public void testRunReportsTheDataFailureWhenAWriterCloseThrowsAnError() throws Exception {
    BigqueryFileWriter broken =
        brokenWriter(() -> new StackOverflowError("boom: an error"), new AtomicInteger());
    broken.open(testFolder.newFile("broken-error-cleanup.jsonl").getPath());
    BigqueryUtil.getFileWriters().put(-1L, broken);

    try {
      runFailingOnRecordConversion(true);
    } finally {
      BigqueryUtil.getFileWriters().remove(-1L);
    }
  }

  // Runs append_direct over two rows with c0 typed INTEGER: the first row ("1") is written to the
  // intermediate file, the second ("hello") can't be converted and fails the run with that file
  // still open. path_prefix points into a fresh directory, which is returned.
  private File runFailingOnRecordConversion(boolean deleteFromLocalWhenJobEnd) throws Exception {
    File intermediateDir = testFolder.newFolder();
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServerExpectingFailure(
            embulk,
            testFolder,
            loadTestHostConfig(
                embulk,
                c ->
                    c.set("mode", "append_direct")
                        .set("path_prefix", new File(intermediateDir, "bq_").getPath())
                        .set("delete_from_local_when_job_end", deleteFromLocalWhenJobEnd)
                        .set(
                            "column_options",
                            Collections.singletonList(
                                embulk.newConfig().set("name", "c0").set("type", "INTEGER")))),
            Arrays.asList("c0:string", "1", "hello"),
            PartialExecutionException.class,
            "(?s).*hello cannot be converted to INTEGER.*",
            datasetResponse(),
            tableResponse())) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next());
    }
    return intermediateDir;
  }

  // A writer whose close() throws must not stop the cleanup: the temp table is still deleted and
  // the intermediate files (its own included) still removed. The writer is registered under a
  // thread id no page output uses, so it is closed only by transaction() itself; the first
  // close(), right after the data phase, fails the run, and the cleanup's close() throws again
  // before the remaining cleanup steps.
  @Test
  public void testRunStillCleansUpWhenClosingAWriterThrows() throws Exception {
    File brokenFile = testFolder.newFile("broken.jsonl");

    try (RequestCursor requests =
        runWithBrokenWriter(
            brokenFile,
            "boom: close failed",
            RuntimeException.class,
            "(?s).*boom: close failed.*",
            datasetResponse(),
            tableResponse(),
            tableResponse(), // the destination table, created up front
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front

      assertDeleteTable(requests.next(), tempTableId);
    }
    assertTrue("intermediate file not removed", !brokenFile.exists());
  }

  // What the run reports is why it failed, not what went wrong cleaning up after it: the data
  // phase fails on a writer that can't be closed, and the temp table delete fails on top of
  // that. Without this the user would be told only about the delete.
  @Test
  public void testRunReportsTheDataFailureNotTheCleanupFailure() throws Exception {
    File brokenFile = testFolder.newFile("broken-with-failing-delete.jsonl");

    try (RequestCursor requests =
        runWithBrokenWriter(
            brokenFile,
            "boom: close failed",
            RuntimeException.class,
            "(?s).*boom: close failed.*",
            datasetResponse(),
            tableResponse(),
            tableResponse(), // the destination table, created up front
            errorResponse(400, "boom-delete", "invalid"))) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      assertPostTables(requests.next()); // the destination table, created up front
      assertDeleteTable(
          requests.next(), tableIdOf(requestBodyJson(createTempTable), "tableReference"));
    }
  }

  // One writer that throws on close() must not leave the writers after it unclosed during the
  // cleanup, with their buffers unflushed and their files open. Both writers here throw, and
  // both must have been closed: the data phase's own close() stops at the first (it is allowed
  // to end the run), so only the cleanup's second pass can reach the other one.
  @Test
  public void testRunClosesEveryWriterWhenOneThrows() throws Exception {
    AtomicInteger closed = new AtomicInteger();
    BigqueryFileWriter first = countingBrokenWriter("boom: first", closed);
    first.open(testFolder.newFile("broken-first.jsonl").getPath());
    BigqueryFileWriter second = countingBrokenWriter("boom: second", closed);
    second.open(testFolder.newFile("broken-second.jsonl").getPath());
    BigqueryUtil.getFileWriters().put(-1L, first);
    BigqueryUtil.getFileWriters().put(-2L, second);

    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "replace"),
            RuntimeException.class,
            "(?s).*boom: (first|second).*",
            datasetResponse(),
            tableResponse(),
            tableResponse(), // the destination table, created up front
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      assertPostTables(requests.next()); // the destination table, created up front
      assertDeleteTable(
          requests.next(), tableIdOf(requestBodyJson(createTempTable), "tableReference"));
    } finally {
      BigqueryUtil.getFileWriters().remove(-1L);
      BigqueryUtil.getFileWriters().remove(-2L);
    }

    // Three close() calls in all: the data phase reaches one of the two, the cleanup both.
    assertEquals(3, closed.get());
  }

  // An Error from one writer must not stop the cleanup from closing the others either: their
  // files are deleted right after, so leaving them open loses whatever is still buffered. The
  // Error is not swallowed, though; it ends the run once every writer has been closed.
  @Test
  public void testRunClosesEveryWriterWhenOneThrowsAnError() throws Exception {
    AtomicInteger closed = new AtomicInteger();
    BigqueryFileWriter first = brokenWriter(() -> new StackOverflowError("boom: an error"), closed);
    first.open(testFolder.newFile("broken-error-first.jsonl").getPath());
    BigqueryFileWriter second = brokenWriter(() -> new RuntimeException("boom: second"), closed);
    second.open(testFolder.newFile("broken-error-second.jsonl").getPath());
    BigqueryUtil.getFileWriters().put(-1L, first);
    BigqueryUtil.getFileWriters().put(-2L, second);

    // An Error is not an Exception, so this one can't go through
    // runWithMockServerExpectingFailure().
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            server -> {
              ConfigSource outConfig = loadTestHostConfig(embulk, c -> c.set("mode", "replace"));
              outConfig.set("test_host", BigqueryMockWebServerTestUtil.testHostOf(server));
              File in = new File(testFolder.newFolder(), "in.csv");
              Files.write(in.toPath(), SINGLE_INPUT_LINES);
              Throwable thrown =
                  assertThrows(Throwable.class, () -> embulk.runOutput(outConfig, in.toPath()));
              assertMatches(thrown.getMessage(), "(?s).*boom: (an error|second).*");
            },
            datasetResponse(),
            tableResponse(),
            tableResponse(), // the destination table, created up front
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      assertPostTables(requests.next()); // the destination table, created up front
      assertDeleteTable(
          requests.next(), tableIdOf(requestBodyJson(createTempTable), "tableReference"));
    } finally {
      BigqueryUtil.getFileWriters().remove(-1L);
      BigqueryUtil.getFileWriters().remove(-2L);
    }

    assertEquals(3, closed.get());
  }

  private BigqueryFileWriter countingBrokenWriter(String closeFailure, AtomicInteger closed) {
    return brokenWriter(() -> new RuntimeException(closeFailure), closed);
  }

  // A writer that counts its close() calls and then throws what `closeFailure` supplies.
  private BigqueryFileWriter brokenWriter(Supplier<Throwable> closeFailure, AtomicInteger closed) {
    BigqueryFileWriter writer =
        new BigqueryFileWriter() {
          @Override
          public void close() {
            super.close();
            closed.incrementAndGet();
            Throwable failure = closeFailure.get();
            if (failure instanceof Error) {
              throw (Error) failure;
            }
            throw (RuntimeException) failure;
          }
        };
    writer.setCompression("NONE");
    return writer;
  }

  // Runs the plugin with `brokenFile` held by a writer whose close() throws `closeFailure`,
  // expecting the run to fail. The writer is removed from the JVM-wide map afterwards, so it
  // can't break a later test that calls transaction().
  private RequestCursor runWithBrokenWriter(
      File brokenFile,
      String closeFailure,
      Class<? extends Exception> expectedFailureType,
      String errorMessagePattern,
      MockResponse... responses)
      throws Exception {
    BigqueryFileWriter brokenWriter = brokenWriter(closeFailure);
    brokenWriter.open(brokenFile.getPath());
    BigqueryUtil.getFileWriters().put(-1L, brokenWriter);
    try {
      return runWithMockServerExpectingFailure(
          c -> c.set("mode", "replace"), expectedFailureType, errorMessagePattern, responses);
    } finally {
      BigqueryUtil.getFileWriters().remove(-1L);
    }
  }

  private BigqueryFileWriter brokenWriter(String closeFailure) {
    return countingBrokenWriter(closeFailure, new AtomicInteger());
  }

  @Test
  public void testRunAppendMode() throws Exception {
    // GET dataset, POST temp table, load into temp table (POST to open the upload session + PUT
    // file + GET status), GET temp table row count (getTransactionReport), copy temp to final
    // table (POST job + GET status), GET table (updateTableIfNeed), DELETE temp table.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "append"),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");

      // autoCreate() creates the destination table too, as ruby does.
      RecordedRequest createDestination = requests.next();
      assertPostTables(createDestination);
      assertEquals("table", tableIdOf(requestBodyJson(createDestination), "tableReference"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(tempTableId, tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      assertEquals("table", tableIdOf(copyConfig, "destinationTable"));
      assertEquals("WRITE_APPEND", copyConfig.getString("writeDisposition"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceMode() throws Exception {
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "replace"),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");

      // autoCreate() creates the destination table too, as ruby does.
      RecordedRequest createDestination = requests.next();
      assertPostTables(createDestination);
      assertEquals("table", tableIdOf(requestBodyJson(createDestination), "tableReference"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(tempTableId, tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      assertEquals("table", tableIdOf(copyConfig, "destinationTable"));
      assertEquals("WRITE_TRUNCATE", copyConfig.getString("writeDisposition"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeWithAPartitionDecorator() throws Exception {
    // As in ruby, the tables API gets the table names without the decorator, and a table created
    // for a decorated name is partitioned by DAY; the load and the copy keep the decorator, so
    // they write the one partition.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "replace").set("table", "table$20160929"),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      JSONObject tempTable = requestBodyJson(createTempTable);
      String tempTableId = tableIdOf(tempTable, "tableReference");
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");
      assertEquals("DAY", tempTable.getJSONObject("timePartitioning").getString("type"));

      RecordedRequest createDestination = requests.next();
      assertPostTables(createDestination);
      JSONObject destination = requestBodyJson(createDestination);
      assertEquals("table", tableIdOf(destination, "tableReference"));
      assertEquals("DAY", destination.getJSONObject("timePartitioning").getString("type"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(
          tempTableId + "$20160929", tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      // getTransactionReport() counts the rows of the partition that was loaded, as ruby does.
      assertGetTable(requests.next(), tempTableId + "$20160929");

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId + "$20160929", firstSourceTableId(copyConfig));
      assertEquals("table$20160929", tableIdOf(copyConfig, "destinationTable"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeWithAPartitionDecoratorAndAPlainTempTable() throws Exception {
    // The DAY default belongs to the task, as in ruby, not to each decorated name: a temp_table
    // configured without the decorator is partitioned by DAY too, like the table it is copied to.
    try (RequestCursor requests =
        runWithMockServer(
            c ->
                c.set("mode", "replace")
                    .set("table", "table$20160929")
                    .set("temp_table", "my_temp"),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      JSONObject tempTable = requestBodyJson(createTempTable);
      assertEquals("my_temp", tableIdOf(tempTable, "tableReference"));
      assertEquals("DAY", tempTable.getJSONObject("timePartitioning").getString("type"));

      RecordedRequest createDestination = requests.next();
      assertPostTables(createDestination);
      JSONObject destination = requestBodyJson(createDestination);
      assertEquals("table", tableIdOf(destination, "tableReference"));
      assertEquals("DAY", destination.getJSONObject("timePartitioning").getString("type"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals("my_temp", tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), "my_temp"); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals("my_temp", firstSourceTableId(copyConfig));
      assertEquals("table$20160929", tableIdOf(copyConfig, "destinationTable"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), "my_temp");
    }
  }

  @Test
  public void testRunExpandsStrftimeInTableName() throws Exception {
    // table: table_%Y%m%d is expanded to the current date before any BigQuery request is made
    // (BigqueryTaskBuilder.build()), so every reference to the destination table in the recorded
    // requests already reflects the expanded name, not the literal "table_%Y%m%d" pattern.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "replace").set("table", "table_%Y%m%d"),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front
      assertMatches(tempTableId, "LOAD_TEMP_.*_table_\\d{8}");

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(tempTableId, tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      String destinationTable = tableIdOf(copyConfig, "destinationTable");
      assertMatches(destinationTable, "table_\\d{8}");

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), destinationTable); // updateTableIfNeed()
      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeRestoresRetainedDescriptionAndPolicyTags() throws Exception {
    // With retain_column_descriptions/retain_column_policy_tags on, isNeedUpdateTable() is true:
    // storeCachedSrcFieldsIfNeed() GETs the (pre-existing) destination table before autoCreate
    // creates the temp table, and updateTableIfNeed() PATCHes the destination afterward (before the
    // temp table delete) to restore the cached description/policy tag onto its post-replace schema.
    //
    // Because retain_column_policy_tags is on, a policy tag permission check/clear also runs
    // against the temp table before the copy: updateTableIfNeed(tempTable) trial-applies the
    // retained policy tag there (GET+PATCH) so a permission error surfaces before the destination
    // table is touched, then clearPolicyTags(tempTable) removes it again (GET+PATCH) so the
    // copy's read of the temp table isn't blocked by the tag.
    try (RequestCursor requests =
        runWithMockServer(
            c ->
                c.set("mode", "replace")
                    .set("retain_column_descriptions", true)
                    .set("retain_column_policy_tags", true),
            MockResponses.of(
                    tableResponseWithOldDescriptionAndPolicyTag(), // the destination, as it was
                    datasetResponse(),
                    tableResponse(),
                    tableResponse()) // the destination table, created up front
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    tableResponseWithNullableC0(), // the permission check on the temp table
                    tableResponse(),
                    tableResponseWithOldDescriptionAndPolicyTag(), // the clear of the tag there
                    tableResponse(),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponseWithNullableC0(),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetTable(requests.next(), "table"); // storeCachedSrcFieldsIfNeed()

      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(tempTableId, tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      assertGetTable(requests.next(), tempTableId); // updateTableIfNeed(tempTable) permission check

      RecordedRequest tempTagCheck = requests.next();
      assertPatchTable(tempTagCheck, tempTableId);
      assertFieldDescriptionAndPolicyTag(
          firstSchemaField(requestBodyJson(tempTagCheck)), "old-description", "old-policy-tag");

      assertGetTable(requests.next(), tempTableId); // clearPolicyTags(tempTable)

      RecordedRequest tempTagClear = requests.next();
      assertPatchTable(tempTagClear, tempTableId);
      JSONObject clearedField = firstSchemaField(requestBodyJson(tempTagClear));
      assertEquals("old-description", clearedField.getString("description"));
      assertEquals(0, clearedField.getJSONObject("policyTags").getJSONArray("names").length());

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      assertEquals("table", tableIdOf(copyConfig, "destinationTable"));
      assertEquals("WRITE_TRUNCATE", copyConfig.getString("writeDisposition"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      RecordedRequest patchRequest = requests.next();
      assertPatchTable(patchRequest, "table");
      assertFieldDescriptionAndPolicyTag(
          firstSchemaField(requestBodyJson(patchRequest)), "old-description", "old-policy-tag");

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeLeavesDestinationUntouchedWhenPolicyTagsCannotBeApplied()
      throws Exception {
    // The trial PATCH of the retained policy tag onto the temp table is refused: the run fails
    // there, so no copy job is posted and the destination table is neither overwritten nor
    // patched. Only the temp table delete (finally) follows.
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c ->
                c.set("mode", "replace")
                    .set("retain_column_descriptions", true)
                    .set("retain_column_policy_tags", true),
            RuntimeException.class,
            "(?s).*failed to apply and clear the policy tags on the temp table before the copy,"
                + " so the table table is left as it was: failed to update table"
                + " .*LOAD_TEMP_.*_table.*Access Denied.*",
            MockResponses.of(
                    tableResponseWithOldDescriptionAndPolicyTag(), // the destination, as it was
                    datasetResponse(),
                    tableResponse(),
                    tableResponse()) // the destination table, created up front
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    tableResponseWithNullableC0(), // the permission check on the temp table
                    errorResponse(403, "Access Denied", "accessDenied"),
                    deleteResponse())
                .toArray())) {
      assertGetTable(requests.next(), "table"); // storeCachedSrcFieldsIfNeed()

      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front

      assertLoadAttempt(requests, "testjob");

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      assertGetTable(requests.next(), tempTableId); // updateTableIfNeed(tempTable) permission check

      RecordedRequest tempTagCheck = requests.next();
      assertPatchTable(tempTagCheck, tempTableId);
      assertFieldDescriptionAndPolicyTag(
          firstSchemaField(requestBodyJson(tempTagCheck)), "old-description", "old-policy-tag");

      // The cursor's close() fails on any further request, such as a copy job.
      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeGivesUpAfterMaxLoadRetries() throws Exception {
    // With retries=1, load()'s own RetryExecutor allows only 2 attempts (the initial attempt plus
    // one retry) before giving up; two consecutive internalError job failures exhaust that budget
    // and the whole plugin run fails. The temp table delete is guaranteed via finally, so it still
    // runs even though the load itself failed.
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "replace").set("retries", 1),
            RuntimeException.class,
            "(?s).*failed during waiting a Load job get_job\\(load-job-1.*",
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("load-job-1", "internalError"))
                .add(loadAttemptResponses("load-job-2", "internalError"))
                .add(deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front

      assertLoadAttempt(requests, "load-job-1");

      // The retry re-uploads the whole file as a new load job.
      assertLoadAttempt(requests, "load-job-2");

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeStillUpdatesSchemaWhenTempTableDeleteFails() throws Exception {
    // Like ruby, the schema update now runs before the temp table delete, and the delete is
    // guaranteed via finally, so a delete failure no longer blocks the schema update from being
    // attempted (it still surfaces the delete failure as the run's exception, though).
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "replace").set("retain_column_descriptions", true),
            RuntimeException.class,
            "(?s).*boom.*",
            MockResponses.of(
                    // storeCachedSrcFieldsIfNeed() (retain_column_descriptions is on)
                    tableResponse(),
                    datasetResponse(),
                    tableResponse(),
                    tableResponse()) // the destination table, created up front
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    // updateTableIfNeed(), no schema so it returns before patching
                    tableResponse(),
                    // delete temp table (finally)
                    errorResponse(400, "boom", "invalid"))
                .toArray())) {
      assertGetTable(requests.next(), "table"); // storeCachedSrcFieldsIfNeed()

      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertPostTables(requests.next()); // the destination table, created up front

      assertLoadAttempt(requests, "testjob");

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      assertPostJobs(requests.next());

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeCreatesNothingWhenStoreCachedSrcFieldsIfNeedFails()
      throws Exception {
    // storeCachedSrcFieldsIfNeed() runs before autoCreate(), as ruby reads the destination table
    // when it makes its client. When it fails outright, no table has been created yet, so there
    // is nothing to clean up: the run ends on that one request.
    try (RequestCursor requests =
        runWithMockServerExpectingFailure(
            c -> c.set("mode", "replace").set("retain_column_descriptions", true),
            RuntimeException.class,
            "(?s).*boom.*",
            errorResponse(400, "boom", "invalid"))) { // storeCachedSrcFieldsIfNeed()
      assertGetTable(requests.next(), "table"); // storeCachedSrcFieldsIfNeed(), fails with "boom"
    }
  }

  @Test
  public void testRunReplaceModeRetainsNothingWhenTheDestinationTableDidNotExist()
      throws Exception {
    // A first run: there is no destination table when storeCachedSrcFieldsIfNeed() looks, so
    // there is nothing to retain. That 404 is not a failure, as ruby rescues NotFoundError there.
    // autoCreate() then creates the destination table, and the run goes on as usual; with no
    // previous schema, updateTableIfNeed() has nothing to restore and sends no PATCH.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "replace").set("retain_column_descriptions", true),
            MockResponses.of(
                    // the destination, not there yet
                    errorResponse(404, "Not found: Table project:dataset.table", "notFound"),
                    datasetResponse(),
                    tableResponse(),
                    tableResponse()) // the destination table, created up front
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createCopyJobResponse("testjob"),
                    waitForCopyJobResponse("testjob"),
                    tableResponseWithNullableC0(),
                    deleteResponse())
                .toArray())) {
      assertGetTable(requests.next(), "table"); // storeCachedSrcFieldsIfNeed(), table not found

      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      assertLoadAttempt(requests, "testjob");

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      assertPostJobs(requests.next());

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      // No PATCH: the cursor's close() fails on a request that is not consumed.
      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunReplaceModeCopiesTheEmptyTempTableWhenInputIsEmpty() throws Exception {
    // With zero input records, BigqueryPageOutput#add() is never called, so no writer is ever
    // registered and no intermediate file gets created: paths.isEmpty() is true. transaction()
    // used to return right after creating the destination table, leaving the destination's old
    // rows in place. Now, as in ruby, the run goes on without a load: the report reads the
    // (empty) temp table's row count, the WRITE_TRUNCATE copy empties the destination, and
    // updateTableIfNeed() still runs. The temp table is still deleted on the way out.
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            embulk,
            testFolder,
            loadTestHostConfig(embulk, c -> c.set("mode", "replace")),
            Collections.singletonList("c0:string"),
            datasetResponse(),
            tableResponse(),
            tableResponse(), // the destination table, created up front
            tableResponseWithNumRows(0),
            createCopyJobResponse("testjob"),
            waitForCopyJobResponse("testjob"),
            tableResponse(),
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");

      // The destination table, created up front by autoCreate(); it is not created again.
      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      assertEquals("table", tableIdOf(copyConfig, "destinationTable"));
      assertEquals("WRITE_TRUNCATE", copyConfig.getString("writeDisposition"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  // The same empty run without a temp table: no load and no copy, but the table update still
  // runs, as ruby's patch_table does whatever the input was.
  @Test
  public void testRunAppendDirectModeUpdatesTheTableWhenInputIsEmpty() throws Exception {
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            embulk,
            testFolder,
            loadTestHostConfig(embulk, c -> c.set("mode", "append_direct")),
            Collections.singletonList("c0:string"),
            datasetResponse(),
            tableResponse(),
            tableResponse())) {
      assertGetDataset(requests.next());
      assertPostTables(requests.next()); // autoCreate()
      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  // Likewise for delete_in_advance: the destination is deleted and made again before the input
  // is read, so an empty input leaves it empty, and the table update still runs with no load.
  @Test
  public void testRunDeleteInAdvanceModeUpdatesTheTableWhenInputIsEmpty() throws Exception {
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            embulk,
            testFolder,
            loadTestHostConfig(embulk, c -> c.set("mode", "delete_in_advance")),
            Collections.singletonList("c0:string"),
            datasetResponse(),
            deleteResponse(),
            tableResponse(),
            tableResponse())) {
      assertGetDataset(requests.next());
      assertDeleteTable(requests.next(), "table"); // autoCreate()

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  // An empty append still copies the (empty) temp table, but before_load is not run: as before
  // the run went on past "Nothing for transfer", so a before_load that clears what the input is
  // about to replace can't leave the destination cleared with nothing appended.
  @Test
  public void testRunAppendModeSkipsBeforeLoadWhenInputIsEmpty() throws Exception {
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            embulk,
            testFolder,
            loadTestHostConfig(
                embulk,
                c ->
                    c.set("mode", "append")
                        .set("before_load", "DELETE FROM `dataset.table` WHERE true")),
            Collections.singletonList("c0:string"),
            datasetResponse(),
            tableResponse(),
            tableResponse(),
            tableResponseWithNumRows(0),
            createCopyJobResponse("testjob"),
            waitForCopyJobResponse("testjob"),
            tableResponse(),
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");

      assertPostTables(requests.next()); // autoCreate(), the destination

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      // No query job for before_load: the next job is the copy.
      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      JSONObject copyConfig = jobConfig(createJob, "copy");
      assertEquals(tempTableId, firstSourceTableId(copyConfig));
      assertEquals("table", tableIdOf(copyConfig, "destinationTable"));
      assertEquals("WRITE_APPEND", copyConfig.getString("writeDisposition"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  // An empty merge still runs the MERGE query against the (empty) temp table, as ruby does.
  @Test
  public void testRunMergeModeMergesTheEmptyTempTableWhenInputIsEmpty() throws Exception {
    try (RequestCursor requests =
        BigqueryMockWebServerTestUtil.runWithMockServer(
            embulk,
            testFolder,
            loadTestHostConfig(
                embulk, c -> c.set("mode", "merge").set("merge_keys", Arrays.asList("c0"))),
            Collections.singletonList("c0:string"),
            datasetResponse(),
            tableResponse(),
            tableResponse(),
            tableResponseWithNumRows(0),
            createQueryJobResponse("testjob"),
            waitForQueryJobResponse("testjob"),
            tableResponse(),
            deleteResponse())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");

      assertPostTables(requests.next()); // autoCreate(), the destination

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      String mergeQuery = jobConfig(createJob, "query").getString("query");
      assertTrue(
          mergeQuery.matches(
              "(?s).*MERGE.*`table`.*" + java.util.regex.Pattern.quote(tempTableId) + ".*"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }

  @Test
  public void testRunDeleteInAdvanceMode() throws Exception {
    assertDeleteInAdvanceRun(c -> c);
  }

  @Test
  public void testRunDeleteInAdvanceModeIgnoresConfiguredTempTable() throws Exception {
    // A configured temp_table must not reroute delete_in_advance through a temp table and a
    // WRITE_TRUNCATE copy; ruby sets temp_table to nil for this mode.
    assertDeleteInAdvanceRun(c -> c.set("temp_table", "configured_temp"));
  }

  // autoCreate() deletes the destination table (or partition), then immediately recreates the
  // same (now empty) destination table, and load uploads straight into it: no temp table, no
  // copy/merge step, matching ruby (and avoiding the destination table being left deleted if a
  // later step fails).
  private void assertDeleteInAdvanceRun(Function<ConfigSource, ConfigSource> customizeConfig)
      throws Exception {
    try (RequestCursor requests =
        runWithMockServer(
            c -> customizeConfig.apply(c.set("mode", "delete_in_advance")),
            MockResponses.of(datasetResponse(), deleteResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      assertDeleteTable(requests.next(), "table");

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      JSONObject loadConfig = jobConfig(openUpload, "load");
      assertEquals("table", tableIdOf(loadConfig, "destinationTable"));
      assertEquals("WRITE_APPEND", loadConfig.getString("writeDisposition"));

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  @Test
  public void testRunDeleteInAdvanceModeWithAPartitionDecorator() throws Exception {
    // The delete keeps the decorator, so only that partition goes; the table is then created
    // under its name without the decorator (a 409 when it is there already is ignored), and the
    // load writes the partition.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "delete_in_advance").set("table", "table$20160929"),
            MockResponses.of(datasetResponse(), deleteResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      assertDeleteTable(requests.next(), "table$20160929");

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      JSONObject created = requestBodyJson(createTable);
      assertEquals("table", tableIdOf(created, "tableReference"));
      assertEquals("DAY", created.getJSONObject("timePartitioning").getString("type"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals("table$20160929", tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  @Test
  public void testRunDeleteInAdvanceModeWhenDestinationTableDoesNotExist() throws Exception {
    // First run against a fresh dataset: the destination table doesn't exist yet, so the
    // tables.delete in autoCreate() gets a 404. The BigQuery client library maps that to
    // BigQuery#delete() returning false rather than throwing, and the plugin ignores the return
    // value, so the run proceeds exactly as when the delete succeeds: straight into the
    // destination table, matching testRunDeleteInAdvanceMode.
    try (RequestCursor requests =
        runWithMockServer(
            c -> c.set("mode", "delete_in_advance"),
            MockResponses.of(
                    datasetResponse(),
                    errorResponse(404, "Not found: Table project:dataset.table", "notFound"),
                    tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(tableResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      assertDeleteTable(requests.next(), "table");

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      JSONObject loadConfig = jobConfig(openUpload, "load");
      assertEquals("table", tableIdOf(loadConfig, "destinationTable"));
      assertEquals("WRITE_APPEND", loadConfig.getString("writeDisposition"));

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()
    }
  }

  @Test
  public void testRunMergeMode() throws Exception {
    // autoCreate() creates both the temp table and the final table (merge needs the final table
    // to exist for its MERGE statement); load into the temp table, then MERGE it into the
    // destination via a query job, then delete the temp table.
    try (RequestCursor requests =
        runWithMockServer(
            // merge_keys is set explicitly to avoid merge mode issuing an extra
            // INFORMATION_SCHEMA query job to discover merge keys when none are configured.
            c -> c.set("mode", "merge").set("merge_keys", Arrays.asList("c0")),
            MockResponses.of(datasetResponse(), tableResponse(), tableResponse())
                .add(loadAttemptResponses("testjob", null))
                .add(
                    tableResponseWithNumRows(1),
                    createQueryJobResponse("testjob"),
                    waitForQueryJobResponse("testjob"),
                    tableResponse(),
                    deleteResponse())
                .toArray())) {
      assertGetDataset(requests.next());

      RecordedRequest createTempTable = requests.next();
      assertPostTables(createTempTable);
      String tempTableId = tableIdOf(requestBodyJson(createTempTable), "tableReference");
      assertMatches(tempTableId, "LOAD_TEMP_.*_table");

      RecordedRequest createTable = requests.next();
      assertPostTables(createTable);
      assertEquals("table", tableIdOf(requestBodyJson(createTable), "tableReference"));

      RecordedRequest openUpload = assertLoadAttempt(requests, "testjob").openUpload;
      assertEquals(tempTableId, tableIdOf(jobConfig(openUpload, "load"), "destinationTable"));

      assertGetTable(requests.next(), tempTableId); // getTransactionReport()

      RecordedRequest createJob = requests.next();
      assertPostJobs(createJob);
      String mergeQuery = jobConfig(createJob, "query").getString("query");
      assertTrue(
          mergeQuery.matches(
              "(?s).*MERGE.*`table`.*" + java.util.regex.Pattern.quote(tempTableId) + ".*"));

      assertGetJobStatus(requests.next(), "testjob");

      assertGetTable(requests.next(), "table"); // updateTableIfNeed()

      assertDeleteTable(requests.next(), tempTableId);
    }
  }
}
