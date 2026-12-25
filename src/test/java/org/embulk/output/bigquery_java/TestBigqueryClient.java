package org.embulk.output.bigquery_java;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.TransportOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.PolicyTags;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.http.HttpTransportOptions;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.net.ssl.SSLException;
import org.embulk.config.ConfigSource;
import org.embulk.input.file.LocalFileInputPlugin;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.exception.BigqueryException;
import org.embulk.output.bigquery_java.exception.BigqueryUploadException;
import org.embulk.output.bigquery_java.util.PluginTaskUtil;
import org.embulk.parser.csv.CsvParserPlugin;
import org.embulk.spi.FileInputPlugin;
import org.embulk.spi.OutputPlugin;
import org.embulk.spi.ParserPlugin;
import org.embulk.test.TestingEmbulk;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.threeten.bp.Duration;

public class TestBigqueryClient {
  protected static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  protected static final ConfigMapper CONFIG_MAPPER = CONFIG_MAPPER_FACTORY.createConfigMapper();

  private static final String BASIC_RESOURCE_PATH =
      "/java/org/embulk/output/bigquery_java/bigquery_client/";

  private static ConfigSource loadYamlResource(TestingEmbulk embulk, String fileName) {
    return embulk.loadYamlResource(BASIC_RESOURCE_PATH + fileName);
  }

  @Rule
  public TestingEmbulk embulk =
      TestingEmbulk.builder()
          .registerPlugin(OutputPlugin.class, "bigquery_java", BigqueryJavaOutputPlugin.class)
          .registerPlugin(FileInputPlugin.class, "file", LocalFileInputPlugin.class)
          .registerPlugin(ParserPlugin.class, "csv", CsvParserPlugin.class)
          .build();

  @Rule public TemporaryFolder testFolder = new TemporaryFolder();

  private static StandardSQLTypeName toBQType(BigqueryColumnOption column) {
    Map<String, StandardSQLTypeName> bqTypeMap = new HashMap<>();
    bqTypeMap.put("INTEGER", StandardSQLTypeName.INT64);
    bqTypeMap.put("STRING", StandardSQLTypeName.STRING);
    return bqTypeMap.getOrDefault(column.getType().orElse("STRING"), StandardSQLTypeName.STRING);
  }

  @Test
  public void testIsNeedUpdateTableReplaceModeAllCombinations() {
    Function<String, Function<Boolean, Function<Boolean, Boolean>>> isNeedUpdate =
        columnOptionDescription ->
            retainPolicyTags ->
                retainDescriptions ->
                    BigqueryClient.isNeedUpdateTable(
                        PluginTaskUtil.buildTaskWithIntegerColumnOptionForReplaceMode(
                            embulk, columnOptionDescription, retainPolicyTags, retainDescriptions));

    assertFalse(isNeedUpdate.apply(null).apply(false).apply(false));
    assertTrue(isNeedUpdate.apply(null).apply(false).apply(true));
    assertTrue(isNeedUpdate.apply(null).apply(true).apply(false));
    assertTrue(isNeedUpdate.apply(null).apply(true).apply(true));
    assertTrue(isNeedUpdate.apply("d0").apply(false).apply(false));
    assertTrue(isNeedUpdate.apply("d0").apply(false).apply(true));
    assertTrue(isNeedUpdate.apply("d0").apply(true).apply(false));
    assertTrue(isNeedUpdate.apply("d0").apply(true).apply(true));
  }

  @Test
  public void testIsNeedUpdateTableNonReplaceModesDescriptionOnly() {
    Function<String, Function<String, Boolean>> isNeedUpdate =
        mode ->
            columnOptionDescription ->
                BigqueryClient.isNeedUpdateTable(
                    PluginTaskUtil.buildTaskWithIntegerColumnOptionForMode(
                        embulk, mode, columnOptionDescription));

    assertFalse(isNeedUpdate.apply("delete_in_advance").apply(null));
    assertFalse(isNeedUpdate.apply("append").apply(null));
    assertFalse(isNeedUpdate.apply("merge").apply(null));
    assertFalse(isNeedUpdate.apply("replace_backup").apply(null));
    assertFalse(isNeedUpdate.apply("append_direct").apply(null));

    assertTrue(isNeedUpdate.apply("delete_in_advance").apply("d0"));
    assertTrue(isNeedUpdate.apply("append").apply("d0"));
    assertTrue(isNeedUpdate.apply("merge").apply("d0"));
    assertTrue(isNeedUpdate.apply("replace_backup").apply("d0"));
    assertTrue(isNeedUpdate.apply("append_direct").apply("d0"));
  }

  @Test
  public void testColumnOptionPresent() {
    Schema schema = invokeColumnOptionBuildSchema("d0");

    assertEquals("d0", schema.getFields().get(0).getDescription());
  }

  @Test
  public void testColumnOptionAbsent() {
    Schema schema = invokeColumnOptionBuildSchema(null);

    assertNull(schema);
  }

  private Schema invokeColumnOptionBuildSchema(String columnOptionDescription) {
    PluginTask task =
        PluginTaskUtil.buildTaskWithIntegerColumnOptionForReplaceMode(
            embulk, columnOptionDescription, false, false);
    Field field = Field.newBuilder("c0", StandardSQLTypeName.INT64).build();

    return BigqueryClient.buildPatchSchema(task, FieldList.of(field), FieldList.of(field));
  }

  @Test
  public void testNestedRecordColumnOptionPresent() {
    Map<String, String> nestedColumnOptionDescription = new HashMap<>();
    nestedColumnOptionDescription.put("c000", "d000");
    nestedColumnOptionDescription.put("c00", "d00");
    nestedColumnOptionDescription.put("c01", "d01");
    Schema schema = invokeNestedRecordBuildSchema(nestedColumnOptionDescription);

    Field c0 = schema.getFields().get(0);
    Field c00 = c0.getSubFields().get(0);
    Field c000 = c00.getSubFields().get(0);
    Field c01 = c0.getSubFields().get(1);
    Field c1 = schema.getFields().get(1);

    assertNull(c0.getDescription());
    assertEquals("d00", c00.getDescription());
    assertEquals("d000", c000.getDescription());
    assertEquals("d01", c01.getDescription());
    assertNull(c1.getDescription());
  }

  @Test
  public void testNestedRecordRetainPolicyTagsTrue() {
    PolicyTags c000Tags =
        PolicyTags.newBuilder().setNames(Collections.singletonList("p000")).build();
    PolicyTags c01Tags = PolicyTags.newBuilder().setNames(Collections.singletonList("p01")).build();

    Field c000Cur = Field.newBuilder("c000", StandardSQLTypeName.STRING).build();
    Field c00Cur = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Cur).build();
    Field c01Cur = Field.newBuilder("c01", StandardSQLTypeName.STRING).build();
    Field c0Cur = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Cur, c01Cur).build();
    Field c1Cur = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    Field c000Dst =
        Field.newBuilder("c000", StandardSQLTypeName.STRING).setPolicyTags(c000Tags).build();
    Field c00Dst = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Dst).build();
    Field c01Dst =
        Field.newBuilder("c01", StandardSQLTypeName.STRING).setPolicyTags(c01Tags).build();
    Field c0Dst = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Dst, c01Dst).build();
    Field c1Dst = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    PluginTask task =
        PluginTaskUtil.buildTaskRecordNestedColumnOption(
            embulk, "replace", Collections.emptyMap(), true, false);

    Schema schema =
        BigqueryClient.buildPatchSchema(
            task, FieldList.of(c0Cur, c1Cur), FieldList.of(c0Dst, c1Dst));

    Field c0 = schema.getFields().get(0);
    Field c00 = c0.getSubFields().get(0);
    Field c000 = c00.getSubFields().get(0);
    Field c01 = c0.getSubFields().get(1);
    Field c1 = schema.getFields().get(1);

    assertNull(c0.getPolicyTags());
    assertNull(c00.getPolicyTags());
    assertEquals(c000Tags, c000.getPolicyTags());
    assertEquals(c01Tags, c01.getPolicyTags());
    assertNull(c1.getPolicyTags());
  }

  @Test
  public void testClearPolicyTagsFromFieldsAppliesRecursively() {
    PolicyTags c000Tags =
        PolicyTags.newBuilder().setNames(Collections.singletonList("p000")).build();
    PolicyTags c01Tags = PolicyTags.newBuilder().setNames(Collections.singletonList("p01")).build();

    Field c000 =
        Field.newBuilder("c000", StandardSQLTypeName.STRING)
            .setDescription("d000")
            .setPolicyTags(c000Tags)
            .build();
    Field c00 = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000).build();
    Field c01 =
        Field.newBuilder("c01", StandardSQLTypeName.STRING)
            .setDescription("d01")
            .setPolicyTags(c01Tags)
            .build();
    Field c0 = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00, c01).build();
    Field c1 = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    List<Field> cleared = BigqueryClient.clearPolicyTagsFromFields(FieldList.of(c0, c1));

    Field clearedC0 = cleared.get(0);
    Field clearedC00 = clearedC0.getSubFields().get(0);
    Field clearedC000 = clearedC00.getSubFields().get(0);
    Field clearedC01 = clearedC0.getSubFields().get(1);
    Field clearedC1 = cleared.get(1);

    // Nested fields with a policy tag get it replaced with an explicit empty names list (not
    // left null), matching BigQuery's PATCH semantics for actually clearing an existing tag.
    assertTrue(clearedC000.getPolicyTags().getNames().isEmpty());
    assertTrue(clearedC01.getPolicyTags().getNames().isEmpty());
    // Fields that never had a policy tag are left untouched.
    assertNull(clearedC0.getPolicyTags());
    assertNull(clearedC00.getPolicyTags());
    assertNull(clearedC1.getPolicyTags());
    // Other field properties (description) survive the rebuild.
    assertEquals("d000", clearedC000.getDescription());
    assertEquals("d01", clearedC01.getDescription());
  }

  @Test
  public void testOmitPolicyTagsFromFieldsDropsTheTagAtEveryDepthAndKeepsTheRest() {
    PolicyTags tags = PolicyTags.newBuilder().setNames(Collections.singletonList("p")).build();
    Field c00 =
        Field.newBuilder("c00", StandardSQLTypeName.STRING)
            .setDescription("d00")
            .setPolicyTags(tags)
            .build();
    Field c0 =
        Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00)
            .setMode(Field.Mode.REPEATED)
            .build();
    Field c1 =
        Field.newBuilder("c1", StandardSQLTypeName.STRING)
            .setMode(Field.Mode.REQUIRED)
            .setPolicyTags(tags)
            .build();

    List<Field> result = BigqueryClient.omitPolicyTagsFromFields(FieldList.of(c0, c1));

    // Not an empty list of names, which is how a PATCH removes a tag: no policy tags at all.
    assertNull(result.get(0).getSubFields().get(0).getPolicyTags());
    assertNull(result.get(1).getPolicyTags());
    assertEquals("d00", result.get(0).getSubFields().get(0).getDescription());
    assertEquals(Field.Mode.REPEATED, result.get(0).getMode());
    assertEquals(Field.Mode.REQUIRED, result.get(1).getMode());
  }

  // Builds a BigqueryClient without going through the constructor (which requires real
  // credentials), sets its private fields via reflection instead, and stubs getTable() to return
  // a table whose schema has a single policy-tagged field "c0".
  private BigqueryClient mockClientForClearPolicyTags(BigQuery bigQuery, Logger logger)
      throws NoSuchFieldException, IllegalAccessException {
    BigqueryClient client = Mockito.mock(BigqueryClient.class);
    Mockito.doCallRealMethod().when(client).clearPolicyTags(Mockito.anyString());

    PolicyTags tag = PolicyTags.newBuilder().setNames(Collections.singletonList("p0")).build();
    Field taggedField =
        Field.newBuilder("c0", StandardSQLTypeName.STRING).setPolicyTags(tag).build();
    Table mockTable = Mockito.mock(Table.class);
    TableDefinition mockTableDef = Mockito.mock(TableDefinition.class);
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(mockTable);
    Mockito.when(mockTable.getDefinition()).thenReturn(mockTableDef);
    Mockito.when(mockTableDef.getSchema()).thenReturn(Schema.of(taggedField));

    setField(client, "bigquery", bigQuery);
    setField(client, "destinationProject", "project");
    setField(client, "destinationDataset", "dataset");
    setField(client, "logger", logger);
    return client;
  }

  private static void setField(Object target, String name, Object value)
      throws NoSuchFieldException, IllegalAccessException {
    java.lang.reflect.Field field = BigqueryClient.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  @Test
  public void testClearPolicyTagsSuccessUpdatesTableAndDoesNotLog()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    Logger mockLogger = Mockito.mock(Logger.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, mockLogger);

    client.clearPolicyTags("temp_table");

    ArgumentCaptor<TableInfo> captor = ArgumentCaptor.forClass(TableInfo.class);
    Mockito.verify(mockBigQuery).update(captor.capture());
    Field patchedField = captor.getValue().getDefinition().getSchema().getFields().get(0);
    assertTrue(patchedField.getPolicyTags().getNames().isEmpty());

    // No call on the logger at all: never().error(anyString()) would miss the other overloads.
    Mockito.verifyZeroInteractions(mockLogger);
  }

  @Test
  public void testClearPolicyTagsDoesNotUpdateATableWithoutPolicyTags()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, Mockito.mock(Logger.class));
    // A nested field, and a field whose tag list is already empty: nothing to clear.
    Field c00 = Field.newBuilder("c00", StandardSQLTypeName.STRING).build();
    Field c0 = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00).build();
    Field c1 =
        Field.newBuilder("c1", StandardSQLTypeName.STRING)
            .setPolicyTags(PolicyTags.newBuilder().setNames(Collections.emptyList()).build())
            .build();
    Table mockTable = Mockito.mock(Table.class);
    TableDefinition mockTableDef = Mockito.mock(TableDefinition.class);
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(mockTable);
    Mockito.when(mockTable.getDefinition()).thenReturn(mockTableDef);
    Mockito.when(mockTableDef.getSchema()).thenReturn(Schema.of(c0, c1));

    client.clearPolicyTags("temp_table");

    Mockito.verify(mockBigQuery, Mockito.never()).update(Mockito.any(TableInfo.class));
  }

  @Test
  public void testClearPolicyTagsClearsATagThatOnlyANestedFieldCarries()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, Mockito.mock(Logger.class));
    Field c00 =
        Field.newBuilder("c00", StandardSQLTypeName.STRING)
            .setPolicyTags(
                PolicyTags.newBuilder().setNames(Collections.singletonList("p00")).build())
            .build();
    Field c0 = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00).build();
    Table mockTable = Mockito.mock(Table.class);
    TableDefinition mockTableDef = Mockito.mock(TableDefinition.class);
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(mockTable);
    Mockito.when(mockTable.getDefinition()).thenReturn(mockTableDef);
    Mockito.when(mockTableDef.getSchema()).thenReturn(Schema.of(c0));

    client.clearPolicyTags("temp_table");

    ArgumentCaptor<TableInfo> captor = ArgumentCaptor.forClass(TableInfo.class);
    Mockito.verify(mockBigQuery).update(captor.capture());
    Field patchedC0 = captor.getValue().getDefinition().getSchema().getFields().get(0);
    assertTrue(patchedC0.getSubFields().get(0).getPolicyTags().getNames().isEmpty());
  }

  @Test
  public void testClearPolicyTagsReportsAMissingTable()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, Mockito.mock(Logger.class));
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(null);

    BigqueryException thrown =
        assertThrows(BigqueryException.class, () -> client.clearPolicyTags("temp_table"));

    assertTrue(thrown.getMessage().contains("project:dataset.temp_table: it does not exist"));
    Mockito.verify(mockBigQuery, Mockito.never()).update(Mockito.any(TableInfo.class));
  }

  @Test
  public void testClearPolicyTagsFailureLogsAndThrowsMessageReflectingTheFailure()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    Logger mockLogger = Mockito.mock(Logger.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, mockLogger);
    Mockito.when(mockBigQuery.update(Mockito.any(TableInfo.class)))
        .thenThrow(new BigQueryException(403, "insufficient permission on c0"));

    BigqueryException thrown =
        assertThrows(BigqueryException.class, () -> client.clearPolicyTags("temp_table_1"));

    assertTrue(thrown.getMessage().contains("project"));
    assertTrue(thrown.getMessage().contains("dataset"));
    assertTrue(thrown.getMessage().contains("temp_table_1"));
    assertTrue(thrown.getMessage().contains("insufficient permission on c0"));
    // The library's exception stays reachable as the cause, with its code.
    assertEquals(403, ((BigQueryException) thrown.getCause()).getCode());
    Mockito.verify(mockLogger).error(Mockito.contains("temp_table_1"));

    // A second, unrelated target/failure produces a message reflecting that failure, not a
    // static hardcoded string, confirming the message is actually built from the inputs.
    Mockito.reset(mockBigQuery);
    Mockito.when(mockBigQuery.update(Mockito.any(TableInfo.class)))
        .thenThrow(new BigQueryException(403, "insufficient permission on c1"));

    BigqueryException thrown2 =
        assertThrows(BigqueryException.class, () -> client.clearPolicyTags("temp_table_2"));

    assertTrue(thrown2.getMessage().contains("temp_table_2"));
    assertTrue(thrown2.getMessage().contains("insufficient permission on c1"));
    Mockito.verify(mockLogger).error(Mockito.contains("temp_table_2"));
    assertNotEquals(thrown.getMessage(), thrown2.getMessage());
  }

  @Test
  public void testClearPolicyTagsStripsPartitionDecoratorFromPatchTableId()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    Logger mockLogger = Mockito.mock(Logger.class);
    BigqueryClient client = mockClientForClearPolicyTags(mockBigQuery, mockLogger);

    client.clearPolicyTags("table$20160929");

    ArgumentCaptor<TableInfo> captor = ArgumentCaptor.forClass(TableInfo.class);
    Mockito.verify(mockBigQuery).update(captor.capture());
    assertEquals("table", captor.getValue().getTableId().getTable());
  }

  @Test
  public void testUpdateTableIfNeedStripsPartitionDecoratorFromPatchTableId()
      throws NoSuchFieldException, IllegalAccessException {
    BigQuery mockBigQuery = Mockito.mock(BigQuery.class);
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    BigqueryClient client = Mockito.mock(BigqueryClient.class);
    Mockito.doCallRealMethod().when(client).updateTableIfNeed(Mockito.anyString());

    Field field = Field.newBuilder("c0", StandardSQLTypeName.STRING).build();
    Table mockTable = Mockito.mock(Table.class);
    TableDefinition mockTableDef = Mockito.mock(TableDefinition.class);
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(mockTable);
    Mockito.when(mockTable.getDefinition()).thenReturn(mockTableDef);
    Mockito.when(mockTableDef.getSchema()).thenReturn(Schema.of(field));

    setField(client, "task", task);
    setField(client, "bigquery", mockBigQuery);
    setField(client, "destinationProject", "project");
    setField(client, "destinationDataset", "dataset");

    client.updateTableIfNeed("table$20160929");

    ArgumentCaptor<TableInfo> captor = ArgumentCaptor.forClass(TableInfo.class);
    Mockito.verify(mockBigQuery).update(captor.capture());
    assertEquals("table", captor.getValue().getTableId().getTable());
  }

  @Test
  public void testNestedRecordRetainDescriptionTrue() {
    Field c000Cur = Field.newBuilder("c000", StandardSQLTypeName.STRING).build();
    Field c00Cur = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Cur).build();
    Field c01Cur = Field.newBuilder("c01", StandardSQLTypeName.STRING).build();
    Field c0Cur = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Cur, c01Cur).build();
    Field c1Cur = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    Field c000Dst =
        Field.newBuilder("c000", StandardSQLTypeName.STRING).setDescription("prev_c000").build();
    Field c00Dst = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Dst).build();
    Field c01Dst =
        Field.newBuilder("c01", StandardSQLTypeName.STRING).setDescription("prev_c01").build();
    Field c0Dst = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Dst, c01Dst).build();
    Field c1Dst = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    PluginTask task =
        PluginTaskUtil.buildTaskRecordNestedColumnOption(
            embulk, "replace", Collections.emptyMap(), false, true);

    Schema schema =
        BigqueryClient.buildPatchSchema(
            task, FieldList.of(c0Cur, c1Cur), FieldList.of(c0Dst, c1Dst));

    Field c0 = schema.getFields().get(0);
    Field c00 = c0.getSubFields().get(0);
    Field c000 = c00.getSubFields().get(0);
    Field c01 = c0.getSubFields().get(1);
    Field c1 = schema.getFields().get(1);

    assertNull(c0.getDescription());
    assertNull(c00.getDescription());
    assertEquals("prev_c000", c000.getDescription());
    assertEquals("prev_c01", c01.getDescription());
    assertNull(c1.getDescription());
  }

  // What the previous table lacked isn't copied over the loaded table's own (from a template
  // table, say), as ruby's `if src_field.description` / `if src_field.policy_tags`.
  @Test
  public void testNestedRecordRetainKeepsWhatThePreviousTableLacked() {
    PolicyTags c000Tags =
        PolicyTags.newBuilder().setNames(Collections.singletonList("template_tag")).build();
    Field c000Cur =
        Field.newBuilder("c000", StandardSQLTypeName.STRING)
            .setDescription("template_c000")
            .setPolicyTags(c000Tags)
            .build();
    Field c00Cur = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Cur).build();
    Field c01Cur = Field.newBuilder("c01", StandardSQLTypeName.STRING).build();
    Field c0Cur = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Cur, c01Cur).build();

    // The previous table: nothing on c000, a description on c01.
    Field c000Dst = Field.newBuilder("c000", StandardSQLTypeName.STRING).build();
    Field c00Dst = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Dst).build();
    Field c01Dst =
        Field.newBuilder("c01", StandardSQLTypeName.STRING).setDescription("prev_c01").build();
    Field c0Dst = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Dst, c01Dst).build();

    PluginTask task =
        PluginTaskUtil.buildTaskRecordNestedColumnOption(
            embulk, "replace", Collections.emptyMap(), true, true);

    Schema schema = BigqueryClient.buildPatchSchema(task, FieldList.of(c0Cur), FieldList.of(c0Dst));

    Field c0 = schema.getFields().get(0);
    Field c000 = c0.getSubFields().get(0).getSubFields().get(0);
    Field c01 = c0.getSubFields().get(1);

    assertEquals("template_c000", c000.getDescription());
    assertEquals(c000Tags, c000.getPolicyTags());
    assertEquals("prev_c01", c01.getDescription());
  }

  // A first run of mode:replace with a retain flag on: no previous table to copy from, and no
  // column_options description to apply, so no patch (one would change nothing).
  @Test
  public void testRetainWithNoPreviousTableAndNoDescriptionPatchesNothing() {
    PluginTask task =
        PluginTaskUtil.buildTaskWithIntegerColumnOptionForReplaceMode(embulk, null, true, true);
    Field c0 = Field.newBuilder("c0", StandardSQLTypeName.STRING).build();

    assertNull(BigqueryClient.buildPatchSchema(task, FieldList.of(c0), null));
  }

  @Test
  public void testNestedRecordNoUpdateNeeded() {
    Schema schema = invokeNestedRecordBuildSchema(Collections.emptyMap());

    assertNull(schema);
  }

  private Schema invokeNestedRecordBuildSchema(Map<String, String> nestedColumnOptionDescription) {
    PluginTask task =
        PluginTaskUtil.buildTaskRecordNestedColumnOption(
            embulk, "replace", nestedColumnOptionDescription, false, false);
    Field c000Field = Field.newBuilder("c000", StandardSQLTypeName.STRING).build();
    Field c00Field = Field.newBuilder("c00", StandardSQLTypeName.STRUCT, c000Field).build();
    Field c01Field = Field.newBuilder("c01", StandardSQLTypeName.STRING).build();
    Field c0Field = Field.newBuilder("c0", StandardSQLTypeName.STRUCT, c00Field, c01Field).build();
    Field c1Field = Field.newBuilder("c1", StandardSQLTypeName.STRING).build();

    FieldList fields = FieldList.of(c0Field, c1Field);
    return BigqueryClient.buildPatchSchema(task, fields, fields);
  }

  private Schema invokeTakeoverBuildSchema(
      Function<ConfigSource, ConfigSource> setupConfig,
      Function<Field.Builder, Field> setupField0,
      Function<Field.Builder, Field> setupField1) {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask baseTask = CONFIG_MAPPER.map(config, PluginTask.class);
    PluginTask task = CONFIG_MAPPER.map(setupConfig.apply(config), PluginTask.class);

    List<Field> currentFields =
        baseTask.getColumnOptions().orElse(Collections.emptyList()).stream()
            .map(column -> Field.newBuilder(column.getName(), toBQType(column)).build())
            .collect(Collectors.toList());

    HashMap<String, Function<Field.Builder, Field>> setups = new HashMap<>();
    setups.put("c0", setupField0);
    setups.put("c1", setupField1);

    List<Field> fieldList =
        baseTask.getColumnOptions().orElse(Collections.emptyList()).stream()
            .map(c -> setups.get(c.getName()).apply(Field.newBuilder(c.getName(), toBQType(c))))
            .collect(Collectors.toList());

    return BigqueryClient.buildPatchSchema(
        task, FieldList.of(currentFields), FieldList.of(fieldList));
  }

  private Schema invokeRetainDescriptionBuildSchema(
      String mode, Boolean retainColumnDescriptions, String d0, String d1) {
    return invokeRetainDescriptionBuildSchema(
        configSource -> configSource, mode, retainColumnDescriptions, d0, d1);
  }

  private Schema invokeRetainDescriptionBuildSchema(
      Function<ConfigSource, ConfigSource> setupConfig,
      String mode,
      Boolean retainColumnDescriptions,
      String d0,
      String d1) {
    return invokeTakeoverBuildSchema(
        configSource ->
            setupConfig.apply(
                configSource
                    .set("mode", mode)
                    .set("retain_column_policy_tags", true)
                    .set("retain_column_descriptions", retainColumnDescriptions)),
        builder -> builder.setDescription(d0).build(),
        builder -> builder.setDescription(d1).build());
  }

  @Test
  public void testRetainDescriptionTrue() {
    Schema schema = invokeRetainDescriptionBuildSchema("replace", true, "prev_c0", "prev_c1");
    assertEquals("d0", schema.getFields().get(0).getDescription());
    assertEquals("prev_c1", schema.getFields().get(1).getDescription());
  }

  @Test
  public void testRetainDescriptionFalse() {
    Schema schema = invokeRetainDescriptionBuildSchema("replace", false, "prev_c0", "prev_c1");
    assertEquals("d0", schema.getFields().get(0).getDescription());
    assertNull(schema.getFields().get(1).getDescription());
  }

  @Test
  public void testRetainDescriptionTrueWithColumnOptionNull() {
    Schema schema =
        invokeRetainDescriptionBuildSchema(
            c -> c.set("column_options", null), // clear takeover.yml's c0 description
            "replace",
            true,
            "prev_c0",
            "prev_c1");
    assertEquals("prev_c0", schema.getFields().get(0).getDescription());
    assertEquals("prev_c1", schema.getFields().get(1).getDescription());
  }

  @Test
  public void testRetainDescriptionFalseWithColumnOptionNull() {
    Schema schema =
        invokeRetainDescriptionBuildSchema(
            c -> c.set("column_options", null), // clear takeover.yml's c0 description
            "replace",
            false,
            "prev_c0",
            "prev_c1");
    assertNull(schema.getFields().get(0).getDescription());
    assertNull(schema.getFields().get(1).getDescription());
  }

  @Test
  public void testRetainDescriptionTrueButNotModeReplace() {
    Schema schema = invokeRetainDescriptionBuildSchema("insert", true, "prev_c0", "prev_c1");
    assertEquals("d0", schema.getFields().get(0).getDescription());
    assertNull(schema.getFields().get(1).getDescription());
  }

  private Schema invokeRetainPolicyTagsBuildSchema(
      Function<ConfigSource, ConfigSource> setupConfig,
      String mode,
      Boolean retainPolicyTags,
      String[] tags0,
      String[] tags1) {
    List<String> n0 = Arrays.stream(tags0).collect(Collectors.toList());
    List<String> n1 = Arrays.stream(tags1).collect(Collectors.toList());
    PolicyTags p0 = PolicyTags.newBuilder().setNames(n0).build();
    PolicyTags p1 = PolicyTags.newBuilder().setNames(n1).build();
    return invokeTakeoverBuildSchema(
        configSource ->
            setupConfig.apply(
                configSource
                    .set("mode", mode)
                    .set("retain_column_policy_tags", retainPolicyTags)
                    .set("retain_column_descriptions", true)),
        builder -> builder.setPolicyTags(p0).build(),
        builder -> builder.setPolicyTags(p1).build());
  }

  private Schema invokeRetainPolicyTagsBuildSchema(
      String mode, Boolean retainPolicyTags, String[] tags0, String[] tags1) {
    return invokeRetainPolicyTagsBuildSchema(c -> c, mode, retainPolicyTags, tags0, tags1);
  }

  @Test
  public void testRetainColumnPolicyTagsTrue() {
    Schema schema =
        invokeRetainPolicyTagsBuildSchema(
            "replace", true, new String[] {"c0"}, new String[] {"c10", "c11"});
    assertArrayEquals(
        new String[] {"c0"},
        schema.getFields().get(0).getPolicyTags().getNames().toArray(new String[0]));
    assertArrayEquals(
        new String[] {"c10", "c11"},
        schema.getFields().get(1).getPolicyTags().getNames().toArray(new String[0]));
  }

  @Test
  public void testRetainColumnPolicyTagsFalse() {
    Schema schema =
        invokeRetainPolicyTagsBuildSchema(
            "replace", false, new String[] {"c0"}, new String[] {"c10", "c11"});
    assertNull(schema.getFields().get(0).getPolicyTags());
    assertNull(schema.getFields().get(1).getPolicyTags());
  }

  @Test
  public void testRetainColumnPolicyTagsTrueButNotModeReplace() {
    Schema schema =
        invokeRetainPolicyTagsBuildSchema(
            "insert", true, new String[] {"c0"}, new String[] {"c10", "c11"});
    assertEquals("d0", schema.getFields().get(0).getDescription());
    assertNull(schema.getFields().get(0).getPolicyTags());
    assertNull(schema.getFields().get(1).getPolicyTags());
  }

  @Test
  public void testStoreCachedSrcFieldsIfNeed() throws NoSuchFieldException, IllegalAccessException {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");

    // Test case 1: Mode is "replace" with retainColumnDescriptions = true
    PluginTask replaceTask =
        CONFIG_MAPPER.map(
            config
                .set("mode", "replace")
                .set("retain_column_descriptions", true)
                .set("retain_column_policy_tags", false),
            PluginTask.class);

    BigqueryClient client = Mockito.mock(BigqueryClient.class);
    Table mockTable = Mockito.mock(Table.class);
    TableDefinition mockTableDef = Mockito.mock(TableDefinition.class);

    Schema mockSchema = Schema.of(Field.newBuilder("field1", StandardSQLTypeName.STRING).build());

    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(mockTable);
    Mockito.when(mockTable.getDefinition()).thenReturn(mockTableDef);
    Mockito.when(mockTableDef.getSchema()).thenReturn(mockSchema);
    Mockito.when(client.storeCachedSrcFieldsIfNeed()).thenCallRealMethod();

    java.lang.reflect.Field taskField = BigqueryClient.class.getDeclaredField("task");
    taskField.setAccessible(true);
    taskField.set(client, replaceTask);

    assertEquals(client.storeCachedSrcFieldsIfNeed(), mockSchema.getFields());

    // Test case 2: Mode is "insert" with no column_options[].description - should return null
    PluginTask insertTask =
        CONFIG_MAPPER.map(
            config
                .set("mode", "insert")
                .set("column_options", null) // clear takeover.yml's c0 description
                .set("retain_column_descriptions", true)
                .set("retain_column_policy_tags", true),
            PluginTask.class);

    taskField.set(client, insertTask);

    assertNull(client.storeCachedSrcFieldsIfNeed());

    // Test case 3: Table doesn't exist - should return null
    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(null);

    taskField.set(client, replaceTask);

    assertNull(client.storeCachedSrcFieldsIfNeed());

    // Test case 4: Schema is null - should return null
    Table nullSchemaTable = Mockito.mock(Table.class);
    TableDefinition nullSchemaTableDef = Mockito.mock(TableDefinition.class);

    Mockito.when(client.getTable(Mockito.anyString())).thenReturn(nullSchemaTable);
    Mockito.when(nullSchemaTable.getDefinition()).thenReturn(nullSchemaTableDef);
    Mockito.when(nullSchemaTableDef.getSchema()).thenReturn(null);

    taskField.set(client, replaceTask);

    assertNull(client.storeCachedSrcFieldsIfNeed());
  }

  @Test
  public void testBuildRetrySettingsReflectsConfiguredRetries() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task = CONFIG_MAPPER.map(config.set("retries", 1), PluginTask.class);

    RetrySettings retrySettings = BigqueryClient.buildRetrySettings(task);

    // +1: task.getRetries() means "number of retries", so 1 retry means 2 total attempts.
    assertEquals(2, retrySettings.getMaxAttempts());
  }

  @Test
  public void testBuildRetrySettingsDefaultsLiftTotalTimeoutSoMaxAttemptsIsTheLimit() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task = CONFIG_MAPPER.map(config.set("retries", 10), PluginTask.class);

    RetrySettings retrySettings = BigqueryClient.buildRetrySettings(task);

    assertEquals(11, retrySettings.getMaxAttempts());
    assertEquals(Duration.ofMillis(1000), retrySettings.getInitialRetryDelay());
    assertEquals(Duration.ofMillis(32000), retrySettings.getMaxRetryDelay());
    assertEquals(2.0, retrySettings.getRetryDelayMultiplier(), 0.0);
    assertFalse(retrySettings.isJittered());
    // gax's default would be 50s, under which 11 attempts with the default backoff can't fit.
    assertEquals(Duration.ofDays(1), retrySettings.getTotalTimeout());
  }

  @Test
  public void testBuildRetrySettingsReflectsConfiguredBackoff() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task =
        CONFIG_MAPPER.map(
            config
                .set("retry_initial_delay_sec", 5)
                .set("retry_max_delay_sec", 50)
                .set("retry_delay_multiplier", 1.5)
                .set("retry_total_timeout_sec", 500),
            PluginTask.class);

    RetrySettings retrySettings = BigqueryClient.buildRetrySettings(task);

    assertEquals(Duration.ofSeconds(5), retrySettings.getInitialRetryDelay());
    assertEquals(Duration.ofSeconds(50), retrySettings.getMaxRetryDelay());
    assertEquals(1.5, retrySettings.getRetryDelayMultiplier(), 0.0);
    assertEquals(Duration.ofSeconds(500), retrySettings.getTotalTimeout());
  }

  @Test
  public void testBuildTransportOptionsReflectsConfiguredTimeouts() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task =
        CONFIG_MAPPER.map(
            config
                .set("open_timeout_sec", 12)
                .set("read_timeout_sec", 34)
                .set("send_timeout_sec", 56),
            PluginTask.class);

    TransportOptions transportOptions = BigqueryClient.buildTransportOptions(task);

    assertTrue(transportOptions instanceof HttpTransportOptions);
    HttpTransportOptions httpTransportOptions = (HttpTransportOptions) transportOptions;
    assertEquals(12 * 1000, httpTransportOptions.getConnectTimeout());
    // See README.md for why send_timeout_sec folds into read_timeout_sec here.
    assertEquals((34 + 56) * 1000, httpTransportOptions.getReadTimeout());
  }

  private static int readTimeoutMillis(PluginTask task) {
    return ((HttpTransportOptions) BigqueryClient.buildTransportOptions(task)).getReadTimeout();
  }

  @Test
  public void testBuildTransportOptionsFallsBackToDeprecatedTimeoutSec() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task =
        CONFIG_MAPPER.map(
            config.set("timeout_sec", 34).set("send_timeout_sec", 56), PluginTask.class);

    assertEquals((34 + 56) * 1000, readTimeoutMillis(task));
  }

  @Test
  public void testBuildTransportOptionsPrefersReadTimeoutSecOverTimeoutSec() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task =
        CONFIG_MAPPER.map(
            config.set("read_timeout_sec", 34).set("timeout_sec", 99).set("send_timeout_sec", 56),
            PluginTask.class);

    assertEquals((34 + 56) * 1000, readTimeoutMillis(task));
  }

  @Test
  public void testBuildTransportOptionsDefaultsReadTimeoutWhenNeitherIsSet() {
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task = CONFIG_MAPPER.map(config.set("send_timeout_sec", 56), PluginTask.class);

    // 300 = BigqueryConfigResolver.DEFAULT_READ_TIMEOUT_SEC
    assertEquals((300 + 56) * 1000, readTimeoutMillis(task));
  }

  @Test
  public void testBuildTransportOptionsAcceptsMaxTimeout() {
    // 2147483 = BigqueryConfigValidator.MAX_TIMEOUT_SEC (Integer.MAX_VALUE / 1000), so
    // 2147483000 ms is the largest int timeout HttpTransportOptions accepts.
    ConfigSource config = loadYamlResource(embulk, "takeover.yml");
    PluginTask task =
        CONFIG_MAPPER.map(
            config
                .set("open_timeout_sec", 2147483)
                .set("read_timeout_sec", 2147483)
                .set("send_timeout_sec", 0),
            PluginTask.class);

    HttpTransportOptions options =
        (HttpTransportOptions) BigqueryClient.buildTransportOptions(task);
    assertEquals(2147483000, options.getConnectTimeout());
    assertEquals(2147483000, options.getReadTimeout());
  }

  // A socket error under the TLS layer reaches the client as an SSLException with the socket
  // error as its cause; the library judges only the outer type and says not retryable, so upload()
  // re-sends the file like ruby's with_network_retry. (MockWebServer speaks plain HTTP, so this
  // can't be staged there.)
  @Test
  public void testUploadResendsOnSocketErrorUnderTls() {
    BigQueryException reset =
        new BigQueryException(
            new SSLException("Connection reset", new SocketException("Connection reset")));
    assertFalse(reset.isRetryable());
    assertTrue(BigqueryClient.shouldResendUpload(reset));

    BigQueryException timeout =
        new BigQueryException(
            new SSLException("Read timed out", new SocketTimeoutException("Read timed out")));
    assertTrue(BigqueryClient.shouldResendUpload(timeout));
  }

  // A TLS failure with no socket error behind it (a handshake problem, say) is not re-sent.
  @Test
  public void testUploadDoesNotResendOnOtherTlsFailures() {
    BigQueryException handshake =
        new BigQueryException(new SSLException("Received fatal alert: handshake_failure"));
    assertFalse(BigqueryClient.shouldResendUpload(handshake));
  }

  // A failure the library retries itself is not re-sent on top of that: it already made
  // `retries` attempts within the upload session, and a new session would multiply them.
  @Test
  public void testUploadDoesNotResendWhatTheLibraryAlreadyRetried() {
    BigQueryException backendError = new BigQueryException(503, "boom");
    assertTrue(backendError.isRetryable());
    assertFalse(BigqueryClient.shouldResendUpload(backendError));

    BigQueryException reset = new BigQueryException(new SocketException("Connection reset"));
    assertTrue(reset.isRetryable());
    assertFalse(BigqueryClient.shouldResendUpload(reset));

    // A read timeout on a chunk PUT arrives as this, not wrapped in an SSLException.
    BigQueryException timeout = new BigQueryException(new SocketTimeoutException("Read timed out"));
    assertTrue(timeout.isRetryable());
    assertFalse(BigqueryClient.shouldResendUpload(timeout));
  }

  // Which upload failures are worth asking BigQuery whether the job is there after all. The
  // upload itself can't be staged on the plain-HTTP MockWebServer for the socket-error cases.
  @Test
  public void testJobLookupAfterAnUploadThatMayHaveCreatedIt() {
    // A 4xx: BigQuery answered and refused, so there is nothing to look for.
    assertFalse(
        BigqueryClient.mayHaveLeftAJob(
            new BigqueryException("failed", new BigQueryException(400, "Invalid")), false));
    // A 5xx the library ran out of attempts on: the job may be there.
    assertTrue(
        BigqueryClient.mayHaveLeftAJob(
            new BigqueryException("failed", new BigQueryException(503, "boom")), false));
    // A socket error under TLS, which upload() re-sends for rather than the library.
    BigQueryException reset =
        new BigQueryException(
            new SSLException("Connection reset", new SocketException("Connection reset")));
    assertTrue(BigqueryClient.mayHaveLeftAJob(new BigqueryUploadException("failed", reset), false));
    // The last attempt failed for good, but an earlier one had already lost its answer.
    assertTrue(
        BigqueryClient.mayHaveLeftAJob(
            new BigqueryException("failed", new BigQueryException(403, "accessDenied")), true));
  }

  // The chunk size is the library's default unless the file is a multiple of it, in which case
  // it is the next size (256 KiB steps) the file isn't a multiple of; see uploadChunkSizeFor().
  @Test
  public void testUploadChunkSizeLeavesAFinalChunk() {
    long chunk = BigqueryClient.DEFAULT_UPLOAD_CHUNK_SIZE;
    long step = BigqueryClient.UPLOAD_CHUNK_SIZE_STEP;
    assertEquals(chunk, BigqueryClient.uploadChunkSizeFor(0));
    assertEquals(chunk, BigqueryClient.uploadChunkSizeFor(1));
    assertEquals(chunk, BigqueryClient.uploadChunkSizeFor(chunk - 1));
    assertEquals(chunk, BigqueryClient.uploadChunkSizeFor(chunk + 1));
    assertEquals(chunk + step, BigqueryClient.uploadChunkSizeFor(chunk));
    assertEquals(chunk + step, BigqueryClient.uploadChunkSizeFor(2 * chunk));
    // 61 chunks is also 60 of the next candidate (61 * 60 = 60 * 61 steps), so it takes two.
    assertEquals(chunk + 2 * step, BigqueryClient.uploadChunkSizeFor(61 * chunk));
  }
}
