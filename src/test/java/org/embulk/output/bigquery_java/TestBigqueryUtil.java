package org.embulk.output.bigquery_java;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class TestBigqueryUtil {

  @Test
  public void testChompPartitionDecoratorRemovesDecorator() {
    assertEquals("table", BigqueryUtil.chompPartitionDecorator("table$20160929"));
  }

  @Test
  public void testChompPartitionDecoratorLeavesPlainTableUnchanged() {
    assertEquals("table", BigqueryUtil.chompPartitionDecorator("table"));
  }

  @Test
  public void testHasPartitionDecoratorTrueForDecoratedTable() {
    assertTrue(BigqueryUtil.hasPartitionDecorator("table$20160929"));
  }

  @Test
  public void testHasPartitionDecoratorFalseForPlainTable() {
    assertFalse(BigqueryUtil.hasPartitionDecorator("table"));
  }
}
